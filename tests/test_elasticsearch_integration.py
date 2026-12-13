"""Opt-in Elasticsearch integration using only isolated synthetic resources."""

import json
import os
from dataclasses import replace
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from elasticsearch import NotFoundError

from mlp.cli import _registry
from mlp.ingest import normalize_collection
from mlp.lineage import generate_lineage


@pytest.mark.integration
def test_synthetic_registry_round_trip():
    url = os.environ.get("MLP_ELASTICSEARCH_TEST_URL")
    if not url:
        pytest.skip("Set MLP_ELASTICSEARCH_TEST_URL to opt in to live Elasticsearch tests")

    prefix = f"mlptest-{uuid4().hex[:16]}"
    print(f"\nElasticsearch integration resources use prefix: {prefix}")
    registry = _registry(url, prefix)
    raw = json.loads(
        (Path(__file__).parents[1] / "examples" / "raw-metadata.json").read_text(
            encoding="utf-8"
        )
    )
    snapshot = normalize_collection(raw)
    graph = generate_lineage(snapshot)

    registry.install_templates()
    assert registry.publish_metadata(snapshot) == {"indexed": 7, "failed": 0}
    assert registry.publish_lineage(graph) == {"indexed": 10, "failed": 0}

    deadline = monotonic() + 30
    while True:
        metadata_run = registry.latest_metadata_run(snapshot.cluster)
        lineage_run = registry.latest_lineage_generation(snapshot.cluster)
        if metadata_run and lineage_run:
            break
        if monotonic() >= deadline:
            pytest.fail(f"Complete manifests were not searchable within 30 seconds: {prefix}")
        sleep(1)

    assert metadata_run["run_id"] == snapshot.collection_id
    assert lineage_run["generation_id"] == graph.generation_id
    metadata = list(registry.metadata_documents(snapshot.cluster, snapshot.collection_id))
    lineage = list(registry.lineage_documents(snapshot.cluster, graph.generation_id))
    assert len(metadata) == 6
    assert len(lineage) == 9
    actual_acls = [item["acl"] for item in metadata if item["kind"] == "acl"]
    assert sorted(actual_acls, key=str) == sorted(raw["acls"]["items"], key=str)
    edges = [item["edge"] for item in lineage if item["kind"] == "edge"]
    assert all(edge["classification"] == "AUTHORIZED" for edge in edges)
    assert all(
        evidence["run_id"] == snapshot.collection_id
        for edge in edges
        for evidence in edge["evidence"]
    )
    index = f"{prefix}-metadata-demo"
    mappings = registry.client.indices.get_mapping(index=index)[index]["mappings"]["properties"]
    assert mappings["kind"]["type"] == "keyword"
    assert mappings["finished_at"]["type"] == "date"

    registry.publish_metadata(snapshot)
    registry.publish_lineage(graph)
    assert len(list(registry.metadata_documents(snapshot.cluster, snapshot.collection_id))) == 6
    assert len(list(registry.lineage_documents(snapshot.cluster, graph.generation_id))) == 9

    invalid_topic = replace(snapshot.topics[0], partition_count=2**40)
    failed_snapshot = replace(
        snapshot,
        collection_id=str(uuid4()),
        topics=(invalid_topic, *snapshot.topics[1:]),
    )
    with pytest.raises(RuntimeError, match="failed=1"):
        registry.publish_metadata(failed_snapshot)
    with pytest.raises(NotFoundError):
        registry.client.get(
            index=index, id=f"metadata-run-{failed_snapshot.collection_id}"
        )
    assert registry.latest_metadata_run(snapshot.cluster)["run_id"] == snapshot.collection_id
