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

    class ConnectionConfig:
        def __init__(self, **kwargs):
            assert kwargs["username"] == "test-key"
            assert kwargs["password"] == "test-secret"
            self.cluster_name = kwargs["cluster_name"]

    def collect(settings):
        assert settings.cluster_name == "demo"
        return SimpleNamespace(status="success", to_dict=lambda: raw_collection)

    monkeypatch.setitem(
        sys.modules, "kafka_metadata_collector", SimpleNamespace(
            ConnectionConfig=ConnectionConfig, collect=collect
        )
    )
    monkeypatch.setenv("KAFKA_USERNAME", "test-key")
    monkeypatch.setenv("KAFKA_PASSWORD", "test-secret")
    status, payload = _collect_kafka(
        {"cluster_name": "demo", "bootstrap_servers": "broker:9092"}
    )
    assert status == "success"
    assert payload == raw_collection


def test_missing_collector_reports_full_install_instructions(monkeypatch):
    from mlp.cli import _collect_kafka

    monkeypatch.setitem(sys.modules, "kafka_metadata_collector", None)
    with pytest.raises(RuntimeError, match="full extra"):
        _collect_kafka({})
