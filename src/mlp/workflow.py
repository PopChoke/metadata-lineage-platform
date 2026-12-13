"""Reusable offline snapshot analysis workflow."""

from .lineage import generate_lineage
from .models import Graph, Snapshot
from .quality import Finding, check_lineage_quality, check_metadata_quality


def analyze_snapshot(
    snapshot: Snapshot, *, principal_applications: dict[str, str] | None = None
) -> tuple[Graph, list[Finding]]:
    """Evaluate metadata before generating lineage and checking graph evidence."""
    metadata_findings = check_metadata_quality(snapshot)
    graph = generate_lineage(snapshot, principal_applications=principal_applications)
    return graph, metadata_findings + check_lineage_quality(snapshot, graph)
