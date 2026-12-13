"""Non-operational migration and decommissioning impact analysis."""

from dataclasses import asdict
from typing import Any

from .models import Graph


def analyze_impact(
    graph: Graph,
    *,
    topics: set[str] | None = None,
    applications: set[str] | None = None,
    principals: set[str] | None = None,
) -> dict[str, Any]:
    """Report directly connected identities and dependencies for a proposed change."""
    topic_names = topics or set()
    app_names = applications or set()
    principal_names = principals or set()
    selectors = {
        "topic": topic_names,
        "application": app_names,
        "principal": principal_names,
    }
    if not any(selectors.values()):
        raise ValueError("Impact scenario must select at least one topic, application, or principal")
    known_names = {
        node_type: {node.name for node in graph.nodes if node.type == node_type}
        for node_type in selectors
    }
    missing = {
        f"{node_type}:{name}"
        for node_type, names in selectors.items()
        for name in names - known_names[node_type]
    }
    if missing:
        raise ValueError(f"Unknown impact resources: {', '.join(sorted(missing))}")
    selected = {
        node.id
        for node in graph.nodes
        if (node.type == "topic" and node.name in topic_names)
        or (node.type == "application" and node.name in app_names)
        or (node.type == "principal" and node.name in principal_names)
    }
    node_by_id = {node.id: node for node in graph.nodes}
    affected = set(selected)
    related_edges = []
    for edge in graph.edges:
        if edge.source in selected or edge.target in selected:
            affected.update((edge.source, edge.target))
            related_edges.append(edge)
    return {
        "generation_id": graph.generation_id,
        "scope": {
            "topics": sorted(topic_names),
            "applications": sorted(app_names),
            "principals": sorted(principal_names),
        },
        "affected_nodes": [asdict(node_by_id[node_id]) for node_id in sorted(affected)],
        "relationships": [asdict(edge) for edge in related_edges],
        "confirmed_impacts": [],
        "potential_impacts": sorted(affected - selected),
        "limitations": [
            "ACL authorization is potential access, not proof of traffic.",
            "No Kafka resource or permission is modified by this analysis.",
            "Only direct evidence-backed relationships are included in this initial version.",
        ],
    }

