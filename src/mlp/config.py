"""Safe, validated configuration for the unified Kafka workflow."""

from dataclasses import dataclass
import math
import os
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlsplit

import yaml


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict:
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ValueError("Configuration keys must be strings")
            if key in mapping:
                raise ValueError(f"Duplicate configuration key: {key}")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


@dataclass(frozen=True)
class ElasticsearchSettings:
    url: str
    index_prefix: str
    ca_certs: str | None


@dataclass(frozen=True)
class KafkaSettings:
    cluster_name: str
    bootstrap_servers: str
    ca_location: str | None
    timeout: float


@dataclass(frozen=True)
class WorkflowSettings:
    cluster_name: str
    bootstrap_servers: str
    kafka_ca_location: str | None
    kafka_timeout: float
    elasticsearch: ElasticsearchSettings
    output_dir: str
    rules: str | None


def load_config(path: str) -> dict[str, dict[str, Any]]:
    """Load a YAML mapping, rejecting unsupported settings and duplicate keys."""
    try:
        with Path(path).open(encoding="utf-8-sig") as file:
            data = yaml.load(file, Loader=_UniqueKeyLoader)
    except yaml.YAMLError as exc:
        raise ValueError("Invalid YAML configuration; check its syntax") from exc
    if not isinstance(data, dict):
        raise ValueError("Configuration must be a YAML object")
    allowed = {
        "kafka": {"cluster_name", "bootstrap_servers", "ca_location", "timeout"},
        "elasticsearch": {"url", "index_prefix", "ca_certs"},
        "execution": {"output_dir", "rules"},
    }
    unknown = set(data) - set(allowed)
    if unknown:
        raise ValueError(f"Unsupported configuration sections: {', '.join(sorted(unknown))}")
    result = {}
    for section, keys in allowed.items():
        value = data.get(section, {})
        if not isinstance(value, dict):
            raise ValueError(f"Configuration section '{section}' must be an object")
        unknown = set(value) - keys
        if unknown:
            raise ValueError(
                f"Unsupported {section} configuration keys: {', '.join(sorted(unknown))}; "
                "credentials must be supplied through environment variables"
            )
        result[section] = value
    return result


def _value(
    override: Any, env_names: tuple[str, ...], section: dict[str, Any], key: str, default: Any
) -> Any:
    if override is not None:
        return override
    for name in env_names:
        if name in os.environ:
            return os.environ[name]
    return section.get(key, default)


def _string(value: Any, name: str, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def elasticsearch_settings(config: dict[str, dict[str, Any]], args: Any) -> ElasticsearchSettings:
    section = config["elasticsearch"]
    url = _string(
        _value(args.elasticsearch, ("MLP_ELASTICSEARCH_URL",), section, "url", None),
        "elasticsearch.url",
    )
    assert url is not None
    try:
        parsed = urlsplit(url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError
        if parsed.username is not None or parsed.password is not None:
            raise ValueError
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(
            "elasticsearch.url must be an HTTP(S) URL without credentials, query, or fragment"
        ) from exc
    prefix = _string(
        _value(
            args.index_prefix, ("MLP_ELASTICSEARCH_INDEX_PREFIX",), section, "index_prefix", "mlp"
        ),
        "elasticsearch.index_prefix",
    )
    assert prefix is not None
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", prefix):
        raise ValueError("elasticsearch.index_prefix must use lowercase letters, digits, '_' or '-'")
    ca_certs = _string(
        _value(
            args.elasticsearch_ca_certs,
            ("MLP_ELASTICSEARCH_CA_CERTS", "ELASTICSEARCH_CA_CERTS"),
            section,
            "ca_certs",
            None,
        ),
        "elasticsearch.ca_certs",
        optional=True,
    )
    return ElasticsearchSettings(url, prefix, ca_certs)


def kafka_settings(config: dict[str, dict[str, Any]], args: Any) -> KafkaSettings:
    kafka = config["kafka"]
    cluster = _string(
        _value(args.cluster_name, ("MLP_KAFKA_CLUSTER_NAME",), kafka, "cluster_name", None),
        "kafka.cluster_name",
    )
    servers = _string(
        _value(
            args.bootstrap_servers, ("MLP_KAFKA_BOOTSTRAP_SERVERS",), kafka,
            "bootstrap_servers", None,
        ),
        "kafka.bootstrap_servers",
    )
    ca = _string(
        _value(args.kafka_ca_location, ("MLP_KAFKA_CA_LOCATION",), kafka, "ca_location", None),
        "kafka.ca_location",
        optional=True,
    )
    raw_timeout = _value(args.kafka_timeout, ("MLP_KAFKA_TIMEOUT",), kafka, "timeout", 30)
    try:
        if isinstance(raw_timeout, bool):
            raise ValueError
        timeout = float(raw_timeout)
    except (TypeError, ValueError) as exc:
        raise ValueError("kafka.timeout must be between 1 and 300 seconds") from exc
    if not math.isfinite(timeout) or not 1 <= timeout <= 300:
        raise ValueError("kafka.timeout must be between 1 and 300 seconds")
    assert cluster is not None and servers is not None
    return KafkaSettings(cluster, servers, ca, timeout)


def workflow_settings(config: dict[str, dict[str, Any]], args: Any) -> WorkflowSettings:
    kafka = kafka_settings(config, args)
    execution = config["execution"]
    output = _string(
        _value(
            args.output_dir, ("MLP_OUTPUT_DIR",), execution, "output_dir",
            str(Path("artifacts") / "run"),
        ),
        "execution.output_dir",
    )
    rules = _string(
        _value(args.rules, ("MLP_RULES",), execution, "rules", None),
        "execution.rules",
        optional=True,
    )
    assert output is not None
    return WorkflowSettings(
        kafka.cluster_name,
        kafka.bootstrap_servers,
        kafka.ca_location,
        kafka.timeout,
        elasticsearch_settings(config, args),
        output,
        rules,
    )
