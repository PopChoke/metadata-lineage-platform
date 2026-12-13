import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from mlp.cli import main
from mlp.config import load_config


@pytest.fixture
def raw_collection():
    return json.loads(
        (Path(__file__).parents[1] / "examples" / "raw-metadata.json").read_text(
            encoding="utf-8"
        )
    )


@pytest.fixture
def unified_config(tmp_path):
    path = tmp_path / "mlp.yaml"
    path.write_text(
        "kafka:\n"
        "  cluster_name: from-file\n"
        "  bootstrap_servers: file-broker:9092\n"
        "  timeout: 20\n"
        "elasticsearch:\n"
        "  url: https://file.example:443\n"
        "  index_prefix: file-prefix\n"
        "execution:\n"
        "  output_dir: ignored-output\n",
        encoding="utf-8",
    )
    return path


def test_unified_workflow_collects_and_publishes_with_override_precedence(
    tmp_path, monkeypatch, capsys, unified_config, raw_collection
):
    import mlp.cli as cli

    calls = []

    class Registry:
        def publish_metadata(self, snapshot):
            calls.append(("metadata", snapshot.collection_id))
            return {"indexed": 7, "failed": 0}

        def publish_lineage(self, graph):
            calls.append(("lineage", graph.run_id))
            return {"indexed": 10, "failed": 0}

    def fake_registry(url, prefix, *, ca_certs=None):
        calls.append(("registry", url, prefix, ca_certs))
        return Registry()

    def fake_collect(config):
        calls.append(("collect", config))
        return "success", raw_collection

    monkeypatch.setattr(cli, "_registry", fake_registry)
    monkeypatch.setattr(cli, "_collect_kafka", fake_collect)
    monkeypatch.setenv("MLP_KAFKA_CLUSTER_NAME", "from-env")
    monkeypatch.setenv("MLP_KAFKA_BOOTSTRAP_SERVERS", "env-broker:9092")
    monkeypatch.setenv("MLP_ELASTICSEARCH_URL", "https://env.example:443")
    monkeypatch.setenv("MLP_OUTPUT_DIR", str(tmp_path / "from-env"))

    assert main(
        [
            "run", "--config", str(unified_config),
            "--cluster-name", "from-cli",
            "--elasticsearch", "https://cli.example:443",
            "--output-dir", str(tmp_path / "from-cli"),
        ]
    ) == 0

    assert calls[0] == ("registry", "https://cli.example:443", "file-prefix", None)
    assert calls[1] == (
        "collect",
        {
            "cluster_name": "from-cli",
            "bootstrap_servers": "env-broker:9092",
            "ca_location": None,
            "timeout": 20.0,
        },
    )
    assert [item[0] for item in calls[2:]] == ["metadata", "lineage"]
    output = tmp_path / "from-cli"
    assert json.loads((output / "collection.json").read_text(encoding="utf-8")) == raw_collection
    assert (output / "lineage.json").is_file()
    assert json.loads(capsys.readouterr().out)["registry"]["metadata"]["failed"] == 0


@pytest.mark.parametrize("status", ["partial", "failed"])
def test_unified_workflow_rejects_incomplete_collection(
    tmp_path, monkeypatch, capsys, unified_config, raw_collection, status
):
    import mlp.cli as cli

    def fake_collect(config):
        return status, raw_collection

    class Registry:
        def publish_metadata(self, snapshot):
            pytest.fail("Incomplete collections must never be published")

    monkeypatch.setattr(cli, "_collect_kafka", fake_collect)
    monkeypatch.setattr(cli, "_registry", lambda *args, **kwargs: Registry())
    output = tmp_path / "output"
    assert main(["run", "--config", str(unified_config), "--output-dir", str(output)]) == 2
    assert "incomplete collections cannot be published" in capsys.readouterr().err
    assert not output.exists()


def test_unified_workflow_rejects_inconsistent_success_status(
    tmp_path, monkeypatch, capsys, unified_config, raw_collection
):
    import mlp.cli as cli

    raw_collection["acls"]["status"] = "failed"
    monkeypatch.setattr(cli, "_collect_kafka", lambda config: ("success", raw_collection))
    monkeypatch.setattr(cli, "_registry", lambda *args, **kwargs: object())

    assert main(
        ["run", "--config", str(unified_config), "--output-dir", str(tmp_path / "output")]
    ) == 2
    assert "incomplete" in capsys.readouterr().err
    assert not (tmp_path / "output").exists()


@pytest.mark.parametrize(
    "content",
    [
        "kafka:\n  cluster_name: first\n  cluster_name: second\n",
        "kafka:\n  password: do-not-store\n",
        "elasticsearch:\n  url: [not, a, string]\n",
        "kafka: !!python/object/apply:os.system ['echo unsafe']\n",
    ],
)
def test_unified_configuration_rejects_invalid_or_unsafe_input(
    tmp_path, monkeypatch, capsys, content
):
    import mlp.cli as cli

    path = tmp_path / "bad.yaml"
    path.write_text(content, encoding="utf-8")
    monkeypatch.setattr(cli, "_collect_kafka", lambda *args: pytest.fail("Unexpected collection"))

    assert main(["run", "--config", str(path)]) == 2
    assert "mlp: error:" in capsys.readouterr().err


def test_load_config_rejects_duplicate_nested_keys(tmp_path):
    path = tmp_path / "duplicate.yaml"
    path.write_text("kafka:\n  timeout: 10\n  timeout: 20\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate configuration key"):
        load_config(str(path))


def test_templates_use_elasticsearch_settings_from_unified_config(
    monkeypatch, capsys, unified_config
):
    import mlp.cli as cli

    class Registry:
        def install_templates(self):
            return {"metadata": "installed"}

    def fake_registry(url, prefix, *, ca_certs=None):
        assert url == "https://file.example:443"
        assert prefix == "file-prefix"
        return Registry()

    monkeypatch.setattr(cli, "_registry", fake_registry)
    assert main(["registry", "install-templates", "--config", str(unified_config)]) == 0
    assert json.loads(capsys.readouterr().out) == {"metadata": "installed"}


@pytest.mark.parametrize(
    "url",
    ["https://user:password@example.org", "https://example.org?token=secret"],
)
def test_unified_config_rejects_elasticsearch_urls_containing_secrets(
    monkeypatch, capsys, unified_config, url
):
    import mlp.cli as cli

    monkeypatch.setattr(cli, "_registry", lambda *args, **kwargs: pytest.fail("Unexpected client"))
    assert main(
        ["registry", "install-templates", "--config", str(unified_config), "--elasticsearch", url]
    ) == 2
    error = capsys.readouterr().err
    assert "elasticsearch.url" in error
    assert "secret" not in error
    assert "password" not in error


def test_collector_adapter_reads_credentials_only_from_environment(monkeypatch, raw_collection):
    from mlp.cli import _collect_kafka
    from mlp.collectors import kafka

    class ConnectionConfig:
        def __init__(self, **kwargs):
            assert kwargs["username"] == "test-key"
            assert kwargs["password"] == "test-secret"
            self.cluster_name = kwargs["cluster_name"]

    def collect(settings):
        assert settings.cluster_name == "demo"
        return SimpleNamespace(status="success", to_dict=lambda: raw_collection)

    monkeypatch.setitem(sys.modules, "confluent_kafka.admin", SimpleNamespace())
    monkeypatch.setattr(kafka, "ConnectionConfig", ConnectionConfig)
    monkeypatch.setattr(kafka, "collect", collect)
    monkeypatch.setenv("KAFKA_USERNAME", "test-key")
    monkeypatch.setenv("KAFKA_PASSWORD", "test-secret")
    status, payload = _collect_kafka(
        {"cluster_name": "demo", "bootstrap_servers": "broker:9092"}
    )
    assert status == "success"
    assert payload == raw_collection


def test_missing_kafka_client_reports_install_instructions(monkeypatch):
    from mlp.cli import _collect_kafka

    monkeypatch.setitem(sys.modules, "confluent_kafka.admin", None)
    with pytest.raises(RuntimeError, match="kafka or full extra"):
        _collect_kafka({})


def test_unified_workflow_uses_builtin_collector(
    tmp_path, monkeypatch, capsys, unified_config
):
    admin = pytest.importorskip("confluent_kafka.admin")
    from unittest.mock import Mock

    import mlp.cli as cli
    from mlp.collectors.kafka import collection

    client = Mock()
    partition = SimpleNamespace(error=None, replicas=[1])
    client.list_topics.return_value = SimpleNamespace(
        cluster_id="demo-id",
        topics={"orders": SimpleNamespace(error=None, partitions={0: partition})},
    )
    client.describe_acls.return_value.result.return_value = [
        admin.AclBinding(
            admin.ResourceType.TOPIC, "orders", admin.ResourcePatternType.LITERAL,
            "User:producer", "*", admin.AclOperation.WRITE, admin.AclPermissionType.ALLOW,
        )
    ]

    class Registry:
        def publish_metadata(self, snapshot):
            assert len(snapshot.topics) == 1
            return {"indexed": 1}

        def publish_lineage(self, graph):
            assert len(graph.edges) == 1
            return {"indexed": 1}

    monkeypatch.setenv("KAFKA_USERNAME", "test-user")
    monkeypatch.setenv("KAFKA_PASSWORD", "test-secret")
    monkeypatch.setattr(collection, "create_client", lambda settings: client)
    monkeypatch.setattr(cli, "_registry", lambda *args, **kwargs: Registry())
    output = tmp_path / "output"
    assert main(["run", "--config", str(unified_config), "--output-dir", str(output)]) == 0
    assert json.loads(capsys.readouterr().out)["edges"] == 1
    raw = json.loads((output / "collection.json").read_text(encoding="utf-8"))
    assert raw["schema_version"] == "1.0"
    assert raw["acls"]["items"][0]["operation"] == "WRITE"


def test_collect_accepts_kafka_only_yaml_with_overrides(
    tmp_path, monkeypatch, capsys, raw_collection
):
    import mlp.cli as cli

    path = tmp_path / "kafka.yaml"
    path.write_text(
        "kafka:\n  cluster_name: file-cluster\n  bootstrap_servers: file-broker:9092\n",
        encoding="utf-8",
    )
    calls = []
    monkeypatch.setattr(cli, "_collect_kafka", lambda config: (
        calls.append(config) or ("success", raw_collection)
    ))
    monkeypatch.setattr(cli, "_registry", lambda *args, **kwargs: pytest.fail("Unexpected registry"))
    monkeypatch.setenv("MLP_KAFKA_CLUSTER_NAME", "env-cluster")
    monkeypatch.setenv("MLP_KAFKA_BOOTSTRAP_SERVERS", "env-broker:9092")
    monkeypatch.delenv("MLP_KAFKA_CA_LOCATION", raising=False)
    monkeypatch.delenv("MLP_KAFKA_TIMEOUT", raising=False)
    output = tmp_path / "collected.json"
    assert main([
        "metadata", "collect", "--config", str(path), "--cluster-name", "cli-cluster",
        "--kafka-timeout", "12", "--output", str(output),
    ]) == 0
    assert calls == [{
        "cluster_name": "cli-cluster", "bootstrap_servers": "env-broker:9092",
        "ca_location": None, "timeout": 12.0,
    }]
    assert json.loads(output.read_text(encoding="utf-8")) == raw_collection
    assert json.loads(capsys.readouterr().out) == raw_collection


def test_collect_preserves_legacy_json_and_partial_status(tmp_path, monkeypatch, capsys):
    import mlp.cli as cli

    config = {"cluster_name": "legacy", "bootstrap_servers": "broker:9092"}
    path = tmp_path / "kafka.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    result = {"status": "partial"}
    calls = []
    monkeypatch.setattr(cli, "_collect_kafka", lambda value: (
        calls.append(value) or ("partial", result)
    ))
    monkeypatch.setenv("MLP_KAFKA_CLUSTER_NAME", "must-not-override-legacy")
    output = tmp_path / "partial.json"
    assert main(["metadata", "collect", "--config", str(path), "--output", str(output)]) == 1
    assert calls == [config]
    assert json.loads(output.read_text(encoding="utf-8")) == result
    assert json.loads(capsys.readouterr().out) == result


@pytest.mark.parametrize("kind", ["metadata", "lineage"])
def test_individual_publication_uses_unified_settings_and_overrides(
    tmp_path, monkeypatch, capsys, unified_config, raw_collection, kind
):
    import mlp.cli as cli
    from mlp.ingest import normalize_collection
    from mlp.lineage import generate_lineage

    data = tmp_path / f"{kind}.json"
    if kind == "metadata":
        payload = raw_collection
        args = ["metadata", "publish", "--input", str(data)]
    else:
        payload = generate_lineage(normalize_collection(raw_collection)).to_dict()
        args = ["lineage", "publish", "--graph", str(data)]
    data.write_text(json.dumps(payload), encoding="utf-8")
    calls = []

    class Registry:
        def publish_metadata(self, snapshot):
            calls.append(("publish", snapshot.collection_id))
            return {"indexed": 1}

        def publish_lineage(self, graph):
            calls.append(("publish", graph.run_id))
            return {"indexed": 1}

    def fake_registry(url, prefix, *, ca_certs=None):
        calls.append(("registry", url, prefix, ca_certs))
        return Registry()

    monkeypatch.setattr(cli, "_registry", fake_registry)
    monkeypatch.setenv("MLP_ELASTICSEARCH_INDEX_PREFIX", "env-prefix")
    assert main(args + [
        "--config", str(unified_config), "--elasticsearch", "https://cli.example:443",
        "--elasticsearch-ca-certs", "ca.pem",
    ]) == 0
    assert calls == [
        ("registry", "https://cli.example:443", "env-prefix", "ca.pem"),
        ("publish", raw_collection["collection_id"]),
    ]
    assert json.loads(capsys.readouterr().out) == {"indexed": 1}


def test_legacy_publication_still_defaults_to_mlp_prefix(
    monkeypatch, capsys, raw_collection, tmp_path
):
    import mlp.cli as cli

    path = tmp_path / "collection.json"
    path.write_text(json.dumps(raw_collection), encoding="utf-8")
    calls = []

    class Registry:
        def publish_metadata(self, snapshot):
            return {"indexed": 1}

    def fake_registry(url, prefix, *, ca_certs=None):
        calls.append((url, prefix, ca_certs))
        return Registry()

    monkeypatch.setattr(cli, "_registry", fake_registry)
    monkeypatch.setenv("MLP_ELASTICSEARCH_INDEX_PREFIX", "ignored-without-config")
    assert main(["metadata", "publish", "--input", str(path), "--elasticsearch", "https://es"]) == 0
    assert calls == [("https://es", "mlp", None)]
    assert json.loads(capsys.readouterr().out) == {"indexed": 1}


def test_component_commands_reject_invalid_configuration(tmp_path, monkeypatch, capsys):
    import mlp.cli as cli

    path = tmp_path / "bad.yaml"
    path.write_text("kafka:\n  unexpected: value\n", encoding="utf-8")
    monkeypatch.setattr(cli, "_collect_kafka", lambda *args: pytest.fail("Unexpected collection"))
    assert main(["metadata", "collect", "--config", str(path)]) == 2
    assert "Unsupported kafka configuration keys" in capsys.readouterr().err

    path.write_text("kafka: {}\n", encoding="utf-8")
    monkeypatch.delenv("MLP_KAFKA_CLUSTER_NAME", raising=False)
    assert main(["metadata", "collect", "--config", str(path)]) == 2
    assert "kafka.cluster_name" in capsys.readouterr().err
