"""Actionable Kafka metadata and lineage quality findings."""

from dataclasses import asdict, dataclass
from typing import Any

from .models import Graph, Snapshot


@dataclass(frozen=True)
class Finding:
    rule: str
    severity: str
    resource_id: str
    message: str
    limitations: tuple[str, ...] = ()


def check_metadata_quality(snapshot: Snapshot) -> list[Finding]:
    """Run checks using only the collected Kafka snapshot, before lineage generation."""
    findings: list[Finding] = []
    if snapshot.cluster_id is None:
        findings.append(
            Finding(
                "cluster-id-unavailable",
                "info",
                snapshot.collection_id,
                "The collector did not expose a Kafka cluster ID; cluster name scopes this snapshot.",
            )
        )
    for topic in snapshot.topics:
        if topic.partition_count == 0:
            findings.append(
                Finding(
                    "topic-has-no-partitions",
                    "warning",
                    topic.id,
                    f"Topic '{topic.name}' reports zero partitions.",
                )
            )
        if not topic.replication_factors:
            findings.append(
                Finding(
                    "topic-replication-data-missing",
                    "warning",
                    topic.id,
                    f"Topic '{topic.name}' has no replication factor data.",
                )
            )
    topic_names = {topic.name for topic in snapshot.topics}
    for acl in snapshot.acls:
        if acl.resource_type.upper() == "TOPIC" and acl.resource_pattern_type.upper() == "LITERAL":
            if acl.resource_name != "*" and acl.resource_name not in topic_names:
                findings.append(
                    Finding(
                        "acl-topic-not-in-snapshot",
                        "warning",
                        snapshot.collection_id,
                        f"Topic ACL references '{acl.resource_name}', which is absent from this snapshot.",
                        ("ACL and topic visibility may be incomplete or non-atomic.",),
                    )
                )
    return findings


def check_lineage_quality(snapshot: Snapshot, graph: Graph) -> list[Finding]:
    """Check lineage evidence gaps without treating missing access as inactivity."""
    findings: list[Finding] = []
    edges_by_topic: dict[str, set[str]] = {topic.id: set() for topic in snapshot.topics}
    principals_by_topic: dict[str, set[str]] = {topic.id: set() for topic in snapshot.topics}
    node_types = {node.id: node.type for node in graph.nodes}
    for edge in graph.edges:
        if edge.type == "authorized_write" and node_types.get(edge.source) == "principal":
            topic_id = edge.target if edge.target in edges_by_topic else None
            if topic_id:
                edges_by_topic[topic_id].add("producer")
                principals_by_topic[topic_id].add(edge.source)
        elif edge.type == "authorized_read" and node_types.get(edge.target) == "principal":
            topic_id = edge.source if edge.source in edges_by_topic else None
            if topic_id:
                edges_by_topic[topic_id].add("consumer")
                principals_by_topic[topic_id].add(edge.target)

    for topic in snapshot.topics:
        roles = edges_by_topic[topic.id]
        if "producer" not in roles:
            findings.append(
                Finding(
                    "topic-no-identified-producer",
                    "warning",
                    topic.id,
                    f"No producer authorization was identified for topic '{topic.name}'.",
                    ("ACL visibility may be incomplete; this does not prove the topic is inactive.",),
                )
            )
        if "consumer" not in roles:
            findings.append(
                Finding(
                    "topic-no-identified-consumer",
                    "warning",
                    topic.id,
                    f"No consumer authorization was identified for topic '{topic.name}'.",
                    ("ACL visibility may be incomplete; this does not prove the topic is inactive.",),
                )
            )
    for topic_id, principal_ids in principals_by_topic.items():
        if len(principal_ids) > 1:
            findings.append(
                Finding(
                    "multiple-authorized-principals",
                    "info",
                    topic_id,
                    f"{len(principal_ids)} principals have identified access to this topic.",
                )
            )
    return findings


def check_quality(snapshot: Snapshot, graph: Graph) -> list[Finding]:
    """Combine source-snapshot checks and graph-dependent evidence checks."""
    return check_metadata_quality(snapshot) + check_lineage_quality(snapshot, graph)


def findings_to_dict(findings: list[Finding]) -> list[dict[str, Any]]:
    return [asdict(finding) for finding in findings]

