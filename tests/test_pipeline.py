import csv
import json
from pathlib import Path
import xml.etree.ElementTree as ET

import pytest

from mlp.exporters import graph_csv, graph_graphml, graph_mermaid
from mlp.impact import analyze_impact
from mlp.ingest import IncompleteSnapshotError, normalize_collection
from mlp.lineage import access_for_resource, generate_lineage, traverse
from mlp.quality import check_metadata_quality, check_quality
from mlp.registry import ElasticsearchRegistry


def collection(acls=None, *, status="success"):
    return {
        "schema_version": "1.0",
        "collection_id": "f4e74d5d-6a50-4a2c-ae34-27b0fa71ef54",
        "cluster_name": "demo",
        "cluster_id": "same-cluster-id",
        "started_at": "2026-01-01T10:00:00+00:00",
        "finished_at": "2026-01-01T10:00:01+00:00",
        "status": status,
        "topics": {
            "status": "success",
            "started_at": "2026-01-01T10:00:00+00:00",
            "finished_at": "2026-01-01T10:00:01+00:00",
            "items": [
                {"name": "input", "partition_count": 1, "replication_factors": [3]},
                {"name": "output", "partition_count": 2, "replication_factors": [3]},
            ],
        },
        "acls": {
            "status": "success",
            "started_at": "2026-01-01T10:00:00+00:00",
            "finished_at": "2026-01-01T10:00:01+00:00",
            "items": acls or [],
        },
    }


def acl(topic, principal, operation, *, permission="ALLOW", pattern="LITERAL", host="*"):
    return {
        "resource_type": "TOPIC",
        "resource_name": topic,
        "resource_pattern_type": pattern,
        "principal": principal,
        "host": host,
        "operation": operation,
        "permission_type": permission,
    }


def test_shared_principal_does_not_assert_topic_transformation():
    raw = collection(
        [
            acl("input", "User:shared", "READ"),
            acl("output", "User:shared", "WRITE"),
        ]
    )
    snapshot = normalize_collection(raw)
    graph = generate_lineage(snapshot)

    assert {edge.type for edge in graph.edges} == {"authorized_read", "authorized_write"}
    input_node = next(node for node in graph.nodes if node.name == "input")
    assert traverse(graph, input_node.id, direction="downstream") == []
    access = access_for_resource(graph, "User:shared")
    assert {item["access"] for item in access} == {"consume", "produce"}
    assert len(access) == 2


def test_explicit_application_mappings_support_safe_dataset_dependency():
    raw = collection(
        [
            acl("input", "User:producer", "WRITE"),
            acl("input", "User:consumer", "READ"),
        ]
    )
    snapshot = normalize_collection(raw)
    graph = generate_lineage(
        snapshot,
        principal_applications={
            "User:producer": "app-producer",
            "User:consumer": "app-consumer",
        },
    )
    producer = next(node for node in graph.nodes if node.name == "app-producer")
    results = traverse(graph, producer.id, direction="downstream")

    assert [
        item["node"].name for item in results if item["node"].type == "application"
    ] == ["app-consumer"]
    assert all(item["classification"] == "AUTHORIZED" for item in results)
    assert all(item["node"].type in {"topic", "application"} for item in results)


def test_allow_all_and_matching_deny_suppress_only_denied_operation():
    raw = collection(
        [
            acl("input", "User:service", "ALL"),
            acl("input", "User:service", "READ", permission="DENY"),
        ]
    )
    graph = generate_lineage(normalize_collection(raw))
    operations = {edge.type for edge in graph.edges}

    assert operations == {"authorized_write"}


def test_prefix_acl_applies_to_matching_topics_but_not_others():
    raw = collection(
        [acl("in", "User:service", "WRITE", pattern="PREFIXED")]
    )
    graph = generate_lineage(normalize_collection(raw))
    topic_edges = [
        edge
        for edge in graph.edges
        if edge.type == "authorized_write"
    ]

    assert len(topic_edges) == 1
    assert next(node for node in graph.nodes if node.id == topic_edges[0].target).name == "input"


def test_partial_collection_is_not_processed_as_authoritative():
    raw = collection(status="partial")
    with pytest.raises(IncompleteSnapshotError, match="successful"):
        normalize_collection(raw)


def test_cluster_identity_is_part_of_deterministic_topic_id():
    raw = collection()
    first = normalize_collection(raw)
    raw["cluster_name"] = "other"
    raw["cluster_id"] = "other-id"
    second = normalize_collection(raw)

    assert first.topics[0].id != second.topics[0].id
    assert first.topics[0].id == normalize_collection(collection()).topics[0].id


def test_quality_reports_missing_authorizations_without_claiming_inactivity():
    snapshot = normalize_collection(collection())
    graph = generate_lineage(snapshot)
    findings = check_quality(snapshot, graph)

    assert len(findings) == 4
    assert all("does not prove the topic is inactive" in finding.limitations[0] for finding in findings)


def test_metadata_quality_can_run_before_lineage_generation():
    raw = collection()
    raw["cluster_id"] = None
    snapshot = normalize_collection(raw)

    findings = check_metadata_quality(snapshot)

    assert [finding.rule for finding in findings] == ["cluster-id-unavailable"]


def test_open_exports_preserve_data_and_graphml_is_parseable():
    snapshot = normalize_collection(
        collection([acl("input", "=malicious", "WRITE")])
    )
    graph = generate_lineage(snapshot)
    mermaid = graph_mermaid(graph)
    csv_nodes = next(row for row in csv.reader(graph_csv(graph)["nodes.csv"].splitlines()) if row[1] == "principal")
    xml = ET.fromstring(graph_graphml(graph))

    assert "flowchart LR" in mermaid
    assert csv_nodes[2].startswith("'=")
    assert xml.tag.endswith("graphml")


def test_excel_export_has_filters_and_escapes_formula_cells(tmp_path):
    openpyxl = pytest.importorskip("openpyxl")
    from mlp.exporters import graph_excel

    graph = generate_lineage(
        normalize_collection(collection([acl("input", "=formula", "WRITE")]))
    )
    workbook_path = tmp_path / "lineage.xlsx"
    graph_excel(graph, workbook_path)
    workbook = openpyxl.load_workbook(workbook_path, data_only=True)

    assert workbook.sheetnames == ["Nodes", "Edges", "Evidence"]
    assert workbook["Nodes"].auto_filter.ref
    principal = next(
        row for row in workbook["Nodes"].iter_rows(values_only=True) if row[1] == "principal"
    )
    assert principal[2] == "'=formula"


def test_run_cli_creates_reusable_artifacts(tmp_path, monkeypatch, capsys):
    from mlp.cli import main

    input_path = Path(__file__).parents[1] / "examples" / "raw-metadata.json"
    output_path = tmp_path / "run"

    assert main(
        ["run", "--input", str(input_path), "--output-dir", str(output_path)]
    ) == 0
    summary = json.loads((output_path / "run-summary.json").read_text(encoding="utf-8"))
    graph = json.loads((output_path / "lineage.json").read_text(encoding="utf-8"))

    assert summary["nodes"] == len(graph["nodes"])
    assert (output_path / "quality.json").is_file()
    assert capsys.readouterr().out


def test_query_and_impact_cli_emit_json(tmp_path, capsys):
    from mlp.cli import main

    raw = collection([acl("input", "User:producer", "WRITE")])
    snapshot = normalize_collection(raw)
    graph = generate_lineage(snapshot)
    graph_path = tmp_path / "graph.json"
    graph_path.write_text(json.dumps(graph.to_dict()), encoding="utf-8")
    scenario_path = tmp_path / "scenario.json"
    scenario_path.write_text(json.dumps({"topics": ["input"]}), encoding="utf-8")

    assert main(
        [
            "lineage",
            "downstream",
            "--graph",
            str(graph_path),
            "--resource",
            "input",
        ]
    ) == 0
    assert isinstance(json.loads(capsys.readouterr().out), list)
    assert main(
        [
            "impact",
            "analyze",
            "--graph",
            str(graph_path),
            "--scenario",
            str(scenario_path),
            "--output",
            str(tmp_path / "impact.json"),
        ]
    ) == 0
    assert json.loads((tmp_path / "impact.json").read_text(encoding="utf-8"))


def test_impact_rejects_empty_or_unknown_scenarios():
    graph = generate_lineage(normalize_collection(collection()))

    with pytest.raises(ValueError, match="must select at least one"):
        analyze_impact(graph)
    with pytest.raises(ValueError, match="Unknown impact resources"):
        analyze_impact(graph, topics={"not-a-topic"})


def test_registry_bulk_publication_uses_run_scoped_document_ids(monkeypatch):
    from elasticsearch import helpers

    actions = []

    def fake_streaming_bulk(client, source, **kwargs):
        batch = list(source)
        actions.extend(batch)
        for _ in batch:
            yield True, {"index": {"status": 201}}

    monkeypatch.setattr(helpers, "streaming_bulk", fake_streaming_bulk)
    registry = ElasticsearchRegistry(object(), index_prefix="mlptest")
    snapshot = normalize_collection(collection())
    stats = registry.publish_metadata(snapshot)

    assert stats == {"indexed": 3, "failed": 0}
    assert len({action["_id"] for action in actions}) == 3
    assert all(action["_index"] == "mlptest-metadata-demo" for action in actions)
    assert all(snapshot.collection_id in action["_id"] for action in actions)
    assert actions[-1]["_source"]["kind"] == "metadata_run"
    assert actions[-1]["_source"]["status"] == "complete"


def test_registry_reports_bulk_item_failure_after_processing_batch(monkeypatch):
    from elasticsearch import helpers

    batches = []

    def fake_streaming_bulk(client, source, **kwargs):
        batches.append(True)
        for index, _ in enumerate(source):
            yield index == 0, {"index": {"status": 201 if index == 0 else 403}}

    monkeypatch.setattr(helpers, "streaming_bulk", fake_streaming_bulk)
    registry = ElasticsearchRegistry(object())

    with pytest.raises(RuntimeError, match="indexed=1, failed=1"):
        registry.publish_metadata(normalize_collection(collection()))
    assert len(batches) == 1


def test_registry_latest_run_only_queries_complete_manifests():
    class StubClient:
        def search(self, **kwargs):
            self.kwargs = kwargs
            return {"hits": {"hits": [{"_source": {"status": "complete", "run_id": "run"}}]}}

    client = StubClient()
    run = ElasticsearchRegistry(client).latest_metadata_run("demo")

    assert run == {"status": "complete", "run_id": "run"}
    filters = client.kwargs["query"]["bool"]["filter"]
    assert {"term": {"kind": "metadata_run"}} in filters
    assert {"term": {"status": "complete"}} in filters


def test_registry_installs_templates_with_exact_keyword_fields():
    class StubIndices:
        def __init__(self):
            self.templates = []

        def put_index_template(self, **kwargs):
            self.templates.append(kwargs)

    class StubClient:
        def __init__(self):
            self.indices = StubIndices()

    client = StubClient()
    names = ElasticsearchRegistry(client, index_prefix="test").install_templates()

    assert names == {"metadata": "test-metadata-v1", "lineage": "test-lineage-v1"}
    assert len(client.indices.templates) == 2
    metadata_fields = client.indices.templates[0]["template"]["mappings"]["properties"]
    assert metadata_fields["kind"] == {"type": "keyword"}
    assert metadata_fields["finished_at"] == {"type": "date"}


def test_elasticsearch_credentials_are_never_sent_over_http(monkeypatch):
    from mlp.cli import _registry

    monkeypatch.setenv("ELASTICSEARCH_API_KEY", "sensitive-test-value")
    monkeypatch.delenv("ELASTICSEARCH_USERNAME", raising=False)
    monkeypatch.delenv("ELASTICSEARCH_PASSWORD", raising=False)

    with pytest.raises(ValueError, match="https"):
        _registry("http://localhost:9200", "mlp")

