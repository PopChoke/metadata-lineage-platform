import json
from importlib.resources import files
from types import SimpleNamespace
from unittest.mock import Mock

from jsonschema import Draft202012Validator, FormatChecker
import pytest

from mlp.collectors.kafka import ConnectionConfig, collect
from mlp.collectors.kafka import collection
from mlp.collectors.kafka.client import create_client
from mlp.ingest import IncompleteSnapshotError, normalize_collection
from mlp.lineage import generate_lineage


@pytest.fixture
def schema_validator():
    schema_file = files("mlp.collectors.kafka").joinpath(
        "contracts", "raw_metadata_collection.schema.json"
    )
    schema = json.loads(schema_file.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


@pytest.fixture
def settings():
    return ConnectionConfig("demo", "broker.example:9092", "test-user", "test-secret")


def test_kafka_collection_preserves_topics_acls_and_contract(settings, schema_validator):
    admin = pytest.importorskip("confluent_kafka.admin")
    client = Mock()
    partitions = {
        0: SimpleNamespace(error=None, replicas=[1, 2]),
        1: SimpleNamespace(error=None, replicas=[1, 2, 3]),
    }
    client.list_topics.return_value = SimpleNamespace(
        cluster_id="demo-id",
        topics={"orders": SimpleNamespace(error=None, partitions=partitions)},
    )
    client.describe_acls.return_value.result.return_value = [
        admin.AclBinding(
            admin.ResourceType.TOPIC, "orders", admin.ResourcePatternType.LITERAL,
            "User:producer", "*", admin.AclOperation.WRITE, admin.AclPermissionType.ALLOW,
        )
    ]

    result = collect(settings, client=client)
    payload = result.to_dict()
    schema_validator.validate(payload)
    assert payload["status"] == "success"
    assert payload["topics"]["items"] == [
        {"name": "orders", "partition_count": 2, "replication_factors": [2, 3]}
    ]
    assert payload["acls"]["items"] == [{
        "resource_type": "TOPIC", "resource_name": "orders", "resource_pattern_type": "LITERAL",
        "principal": "User:producer", "host": "*", "operation": "WRITE",
        "permission_type": "ALLOW",
    }]
    graph = generate_lineage(normalize_collection(payload))
    assert len(graph.edges) == 1
    assert graph.edges[0].evidence[0].details["acl"] == payload["acls"]["items"][0]
    client.list_topics.assert_called_once_with(timeout=30.0)
    client.describe_acls.assert_called_once()


@pytest.mark.parametrize(
    ("topics_ok", "acls_ok", "status"),
    [(True, True, "success"), (True, False, "partial"),
     (False, True, "partial"), (False, False, "failed")],
)
def test_incomplete_collection_is_explicit_and_never_authoritative(
    monkeypatch, caplog, settings, schema_validator, topics_ok, acls_ok, status
):
    pytest.importorskip("confluent_kafka")
    topics = Mock(return_value=("demo-id", []))
    acls = Mock(return_value=[])
    if not topics_ok:
        topics.side_effect = TimeoutError("test-secret")
    if not acls_ok:
        acls.side_effect = TimeoutError("test-secret")
    monkeypatch.setattr(collection, "collect_topics", topics)
    monkeypatch.setattr(collection, "collect_acls", acls)

    result = collect(settings, client=Mock())
    payload = result.to_dict()
    schema_validator.validate(payload)
    assert payload["status"] == status
    assert payload["topics"]["items"] == ([] if topics_ok else None)
    assert payload["acls"]["items"] == ([] if acls_ok else None)
    assert "test-secret" not in repr(payload)
    assert "test-secret" not in caplog.text
    if status != "success":
        with pytest.raises(IncompleteSnapshotError):
            normalize_collection(payload)


def test_client_creation_failure_is_sanitized(monkeypatch, caplog, settings, schema_validator):
    pytest.importorskip("confluent_kafka")
    monkeypatch.setattr(
        collection, "create_client", Mock(side_effect=RuntimeError("test-secret"))
    )
    result = collect(settings)
    schema_validator.validate(result.to_dict())
    assert result.status == "failed"
    assert result.topics.items is None and result.acls.items is None
    assert "test-secret" not in repr(result.to_dict())
    assert "test-secret" not in caplog.text


def test_unexpected_collector_errors_are_not_silenced(monkeypatch, settings):
    pytest.importorskip("confluent_kafka")
    monkeypatch.setattr(collection, "create_client", Mock(side_effect=TypeError("unexpected")))
    with pytest.raises(TypeError, match="unexpected"):
        collect(settings)


def test_client_disables_auto_creation_and_verifies_tls(monkeypatch, settings):
    admin = pytest.importorskip("confluent_kafka.admin")
    factory = Mock()
    monkeypatch.setattr(admin, "AdminClient", factory)
    create_client(settings)
    options = factory.call_args.args[0]
    assert options["allow.auto.create.topics"] is False
    assert options["enable.ssl.certificate.verification"] is True
    assert options["ssl.endpoint.identification.algorithm"] == "https"
    assert "test-secret" not in repr(settings)


def test_acl_collection_preserves_prefix_deny_and_host(settings):
    admin = pytest.importorskip("confluent_kafka.admin")
    from mlp.collectors.kafka.acls import collect_acls

    client = Mock()
    client.describe_acls.return_value.result.return_value = [
        admin.AclBinding(
            admin.ResourceType.TOPIC, "orders-", admin.ResourcePatternType.PREFIXED,
            "User:consumer", "192.0.2.1", admin.AclOperation.READ, admin.AclPermissionType.DENY,
        )
    ]
    acl = collect_acls(client, settings.timeout)[0]
    assert (acl.resource_pattern_type, acl.principal, acl.host, acl.operation, acl.permission_type) == (
        "PREFIXED", "User:consumer", "192.0.2.1", "READ", "DENY",
    )


@pytest.mark.parametrize("error_level", ["topic", "partition"])
def test_topic_or_partition_error_rejects_entire_section(settings, error_level):
    kafka = pytest.importorskip("confluent_kafka")
    from mlp.collectors.kafka.topics import collect_topics

    client = Mock()
    error = kafka.KafkaError(kafka.KafkaError.UNKNOWN_TOPIC_OR_PART)
    partition = SimpleNamespace(error=error if error_level == "partition" else None, replicas=[1])
    client.list_topics.return_value = SimpleNamespace(
        cluster_id="demo-id",
        topics={
            "orders": SimpleNamespace(
                error=error if error_level == "topic" else None,
                partitions={0: partition},
            )
        },
    )
    with pytest.raises(kafka.KafkaException):
        collect_topics(client, settings.timeout)
