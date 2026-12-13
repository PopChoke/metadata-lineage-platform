import json
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from mlp.cli import main
from mlp.explore import create_server, load_results
from mlp.graph_io import load_graph
from mlp.ingest import normalize_collection
from mlp.lineage import generate_lineage
from mlp.quality import check_quality, findings_to_dict


@pytest.fixture
def results(tmp_path):
    example = Path(__file__).parents[1] / "examples" / "raw-metadata.json"
    snapshot = normalize_collection(json.loads(example.read_text(encoding="utf-8")))
    graph = generate_lineage(snapshot)
    quality = {"run_id": snapshot.collection_id, "findings": findings_to_dict(check_quality(snapshot, graph))}
    (tmp_path / "lineage.json").write_text(json.dumps(graph.to_dict()), encoding="utf-8")
    (tmp_path / "quality.json").write_text(json.dumps(quality), encoding="utf-8")
    return tmp_path


@pytest.fixture
def local_server(results):
    server = create_server(results, port=0)
    assert server.server_address[0] == "127.0.0.1"
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_browser_serves_matching_results_without_exposing_other_files(local_server, results):
    (results / "collection.json").write_text('{"private":"not served"}', encoding="utf-8")
    for path in ("/", "/app.css", "/app.js"):
        with urlopen(f"{local_server}{path}", timeout=5) as response:
            assert response.status == 200
    with urlopen(f"{local_server}/api/results", timeout=5) as response:
        payload = json.load(response)
        assert response.headers["Cache-Control"] == "no-store"
        assert response.headers["X-Content-Type-Options"] == "nosniff"
        assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]
    assert len(payload["graph"]["nodes"]) > 0
    assert payload["quality"]["run_id"] == payload["graph"]["run_id"]

    with pytest.raises(HTTPError) as error:
        urlopen(f"{local_server}/collection.json", timeout=5)
    assert error.value.code == 404


@pytest.mark.parametrize(
    "headers", [{"Host": "attacker.example"}, {"Origin": "https://attacker.example"}]
)
def test_browser_rejects_nonlocal_host_and_origin(local_server, headers):
    request = Request(f"{local_server}/api/results", headers=headers)
    with pytest.raises(HTTPError) as error:
        urlopen(request, timeout=5)
    assert error.value.code == 403


def test_explorer_rejects_mismatched_runs_and_dangling_edges(results):
    quality_file = results / "quality.json"
    quality = json.loads(quality_file.read_text(encoding="utf-8"))
    quality["run_id"] = "other-run"
    quality_file.write_text(json.dumps(quality), encoding="utf-8")
    with pytest.raises(ValueError, match="same run"):
        load_results(results)

    graph_file = results / "lineage.json"
    graph = json.loads(graph_file.read_text(encoding="utf-8"))
    quality["run_id"] = graph["run_id"]
    quality_file.write_text(json.dumps(quality), encoding="utf-8")
    graph["edges"][0]["target"] = "unknown-node"
    graph_file.write_text(json.dumps(graph), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown endpoints"):
        load_results(results)


def test_explorer_rejects_duplicate_nodes_and_malformed_json(results):
    graph_file = results / "lineage.json"
    graph = json.loads(graph_file.read_text(encoding="utf-8"))
    graph["nodes"].append(graph["nodes"][0])
    graph_file.write_text(json.dumps(graph), encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate node"):
        load_results(results)

    graph_file.write_text("{", encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        load_results(results)


@pytest.mark.parametrize(
    "problem", ["endpoint", "duplicate", "provenance", "classification", "evidence"]
)
def test_cli_and_explorer_reject_the_same_invalid_graphs(results, capsys, problem):
    graph_file = results / "lineage.json"
    graph = json.loads(graph_file.read_text(encoding="utf-8"))
    if problem == "endpoint":
        graph["edges"][0]["target"] = "unknown-node"
    elif problem == "duplicate":
        graph["edges"].append(graph["edges"][0])
    elif problem == "provenance":
        graph["edges"][0]["evidence"][0]["run_id"] = "another-run"
    elif problem == "classification":
        graph["edges"][0]["classification"] = "invalid"
    else:
        graph["edges"][0]["evidence"][0]["limitations"] = "invalid"
    graph_file.write_text(json.dumps(graph), encoding="utf-8")

    with pytest.raises(ValueError) as error:
        load_results(results)
    output = results / "export.json"
    assert main([
        "lineage", "export", "--graph", str(graph_file), "--format", "json",
        "--output", str(output),
    ]) == 2
    assert str(error.value) in capsys.readouterr().err
    assert not output.exists()


def test_graph_loader_round_trips_existing_result(results):
    path = results / "lineage.json"
    expected = json.loads(path.read_text(encoding="utf-8"))
    actual = json.loads(json.dumps(load_graph(path).to_dict()))
    assert actual == expected


def test_explorer_reports_missing_files_before_starting(tmp_path, capsys):
    assert main(["explore", "--results", str(tmp_path), "--port", "0"]) == 2
    assert "lineage.json" in capsys.readouterr().err
