"""Evidence-preserving Kafka ACL relationship inference and safe graph queries."""

from collections import deque
from dataclasses import asdict
from bisect import bisect_left
from typing import Any

from .models import (
    ACL,
    Classification,
    Edge,
    Evidence,
    Graph,
    Node,
    Snapshot,
    stable_id,
)

RULE_VERSION = "1.0"


def _matches_topic(acl: ACL, topic_name: str) -> bool:
    if acl.resource_type.upper() != "TOPIC":
        return False
    pattern_type = acl.resource_pattern_type.upper()
    if pattern_type == "LITERAL":
        return acl.resource_name == topic_name or acl.resource_name == "*"
    if pattern_type == "PREFIXED":
        return topic_name.startswith(acl.resource_name)
    return False


def _matching_topics(acl: ACL, topics: dict[str, Node], sorted_names: list[str]):
    """Resolve literal and prefix rules without scanning every topic for every ACL."""
    if acl.resource_type.upper() != "TOPIC":
        return ()
    pattern_type = acl.resource_pattern_type.upper()
    if pattern_type == "LITERAL":
        if acl.resource_name == "*":
            return topics.items()
        node = topics.get(acl.resource_name)
        return ((acl.resource_name, node),) if node else ()
    if pattern_type == "PREFIXED":
        matches = []
        index = bisect_left(sorted_names, acl.resource_name)
        while index < len(sorted_names) and sorted_names[index].startswith(acl.resource_name):
            name = sorted_names[index]
            matches.append((name, topics[name]))
            index += 1
        return matches
    return ()


def _supports_operation(acl: ACL, operation: str) -> bool:
    return acl.operation.upper() in (operation, "ALL")


def _blocked_by_deny(allow: ACL, requested: str, denies: list[ACL]) -> bool:
    return any(
        deny.principal == allow.principal
        and _supports_operation(deny, requested)
        and (deny.host == "*" or deny.host == allow.host)
        for deny in denies
    )


def generate_lineage(
    snapshot: Snapshot,
    *,
    principal_applications: dict[str, str] | None = None,
    rules_version: str = RULE_VERSION,
) -> Graph:
    """Generate access evidence and optional application/topic dependency edges.

    Principal nodes are never used as lineage traversal bridges: shared credentials
    cannot create an asserted topic-to-topic transformation.
    """
    mappings = principal_applications or {}
    nodes: dict[str, Node] = {}
    edges: dict[str, Edge] = {}
    topics_by_name: dict[str, Node] = {}
    principals: dict[str, Node] = {}

    for topic in snapshot.topics:
        node = Node(
            topic.id,
            "topic",
            topic.name,
            snapshot.cluster,
            {
                "partition_count": topic.partition_count,
                "replication_factors": list(topic.replication_factors),
                "cluster_id": snapshot.cluster_id,
            },
        )
        nodes[node.id] = node
        topics_by_name[topic.name] = node

    grants = [
        acl
        for acl in snapshot.acls
        if acl.permission_type.upper() == "ALLOW"
        and acl.operation.upper() in {"READ", "WRITE", "ALL"}
    ]
    denies = [
        acl
        for acl in snapshot.acls
        if acl.permission_type.upper() == "DENY"
        and acl.operation.upper() in {"READ", "WRITE", "ALL"}
    ]
    denies_by_principal: dict[str, list[ACL]] = {}
    for deny in denies:
        denies_by_principal.setdefault(deny.principal, []).append(deny)
    sorted_topic_names = sorted(topics_by_name)

    for acl in grants:
        operation = acl.operation.upper()
        operations = ("READ", "WRITE") if operation == "ALL" else (operation,)
        for topic_name, topic_node in _matching_topics(
            acl, topics_by_name, sorted_topic_names
        ):
            principal_id = stable_id(
                "principal", snapshot.cluster_id or snapshot.cluster, acl.principal
            )
            principal_node = principals.setdefault(
                acl.principal,
                Node(principal_id, "principal", acl.principal, snapshot.cluster),
            )
            nodes[principal_node.id] = principal_node

            for requested in operations:
                matching_denies = [
                    deny
                    for deny in denies_by_principal.get(acl.principal, [])
                    if _matches_topic(deny, topic_name)
                    and _supports_operation(deny, requested)
                ]
                if _blocked_by_deny(acl, requested, matching_denies):
                    continue
                edge_type = "authorized_read" if requested == "READ" else "authorized_write"
                source, target = (
                    (topic_node.id, principal_node.id)
                    if requested == "READ"
                    else (principal_node.id, topic_node.id)
                )
                acl_id = stable_id("acl", *acl.to_dict().values())
                evidence = Evidence(
                    "kafka_acl",
                    acl_id,
                    snapshot.collection_id,
                    f"acl-{requested.lower()}-authorization",
                    rules_version,
                    Classification.AUTHORIZED,
                    {
                        "acl": acl.to_dict(),
                        "requested_operation": requested,
                        "host_scope": acl.host,
                        "matching_denies": [deny.to_dict() for deny in matching_denies],
                    },
                    (
                        "Authorization evidence does not prove message traffic.",
                        "Observed client identity, group membership, and runtime traffic were not collected.",
                    )
                    + (
                        (
                            "A host-specific DENY overlaps this grant; effective access depends on the client source host.",
                        )
                        if any(
                            deny.host != "*" and deny.host != acl.host
                            for deny in matching_denies
                        )
                        else ()
                    ),
                )
                edge_id = stable_id(
                    "edge", snapshot.collection_id, source, target, edge_type, acl_id
                )
                edges[edge_id] = Edge(
                    edge_id,
                    source,
                    target,
                    edge_type,
                    Classification.AUTHORIZED,
                    (evidence,),
                )

                application = mappings.get(acl.principal)
                if application:
                    app_id = stable_id(
                        "application", snapshot.cluster_id or snapshot.cluster, application
                    )
                    app_node = Node(
                        app_id,
                        "application",
                        application,
                        snapshot.cluster,
                        {"identity_resolution": "explicit_principal_mapping"},
                    )
                    nodes[app_id] = app_node
                    app_source, app_target = (
                        (topic_node.id, app_id)
                        if requested == "READ"
                        else (app_id, topic_node.id)
                    )
                    app_edge_id = stable_id(
                        "edge", snapshot.collection_id, app_source, app_target, edge_type, acl_id
                    )
                    edges[app_edge_id] = Edge(
                        app_edge_id,
                        app_source,
                        app_target,
                        edge_type,
                        Classification.AUTHORIZED,
                        (evidence,),
                    )

    generation_id = stable_id(
        "generation", snapshot.collection_id, rules_version, str(sorted(mappings.items()))
    )
    return Graph(
        generation_id,
        snapshot.collection_id,
        snapshot.cluster,
        tuple(sorted(nodes.values(), key=lambda node: node.id)),
        tuple(sorted(edges.values(), key=lambda edge: edge.id)),
    )


def traverse(
    graph: Graph,
    start_id: str,
    *,
    direction: str,
    max_depth: int = 2,
) -> list[dict[str, Any]]:
    """Traverse application dependency edges without crossing principals/apps."""
    if direction not in {"upstream", "downstream"}:
        raise ValueError("direction must be upstream or downstream")
    if max_depth < 1:
        raise ValueError("max_depth must be at least 1")
    nodes = {node.id: node for node in graph.nodes}
    if start_id not in nodes:
        raise KeyError(f"Unknown graph node: {start_id}")
    if nodes[start_id].type == "principal":
        raise ValueError("Principal authorization edges are not lineage traversal edges")

    adjacency: dict[str, list[tuple[str, Edge]]] = {}
    for edge in graph.edges:
        if edge.type not in {"authorized_read", "authorized_write"}:
            continue
        left, right = (edge.source, edge.target) if direction == "downstream" else (
            edge.target,
            edge.source,
        )
        adjacency.setdefault(left, []).append((right, edge))

    result: dict[str, dict[str, Any]] = {}
    queue = deque([(start_id, 0, (start_id,), ())])
    while queue:
        current, depth, path_nodes, path_edges = queue.popleft()
        if depth >= max_depth:
            continue
        for neighbor, edge in adjacency.get(current, []):
            if neighbor in path_nodes:
                continue
            node = nodes[neighbor]
            next_path_nodes = path_nodes + (neighbor,)
            next_path_edges = path_edges + (edge.id,)
            if node.type in {"application", "topic"} and neighbor != start_id:
                result.setdefault(
                    neighbor,
                    {
                        "node": node,
                        "depth": depth + 1,
                        "path": list(next_path_nodes),
                        "edges": list(next_path_edges),
                        "classification": edge.classification.value,
                    },
                )
            if node.type == "topic":
                queue.append((neighbor, depth + 1, next_path_nodes, next_path_edges))
    return [result[node_id] for node_id in sorted(result)]


def access_for_resource(graph: Graph, resource: str) -> list[dict[str, Any]]:
    """Return direct topic/principal authorization evidence without claiming traffic."""
    nodes = {node.id: node for node in graph.nodes}
    selected = next(
        (node for node in graph.nodes if node.id == resource or node.name == resource),
        None,
    )
    if selected is None or selected.type not in {"topic", "principal"}:
        raise KeyError(f"No topic or principal matches '{resource}'")

    results = []
    for edge in graph.edges:
        if edge.type not in {"authorized_read", "authorized_write"}:
            continue
        if selected.id not in {edge.source, edge.target}:
            continue
        other_id = edge.target if edge.source == selected.id else edge.source
        other = nodes[other_id]
        if other.type not in {"topic", "principal"}:
            continue
        results.append(
            {
                "resource": asdict(selected),
                "related_resource": asdict(other),
                "access": "consume" if edge.type == "authorized_read" else "produce",
                "classification": edge.classification.value,
                "evidence": [
                    {
                        **asdict(item),
                        "classification": item.classification.value,
                    }
                    for item in edge.evidence
                ],
            }
        )
    return sorted(
        results,
        key=lambda item: (
            item["related_resource"]["name"],
            item["access"],
        ),
    )

