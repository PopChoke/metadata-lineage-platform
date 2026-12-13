"""Strict adapter from kafka-metadata-collector contract 1.0."""

from typing import Any
from datetime import datetime
from uuid import UUID

from .models import ACL, Snapshot, Topic, stable_id


class IncompleteSnapshotError(ValueError):
    """Raised when a partial or failed collection is used as authoritative input."""


def normalize_collection(payload: dict[str, Any]) -> Snapshot:
    """Validate required raw fields and create cluster-scoped canonical objects."""
    if not isinstance(payload, dict):
        raise ValueError("Collection input must be a JSON object")
    if payload.get("schema_version") != "1.0":
        raise ValueError("Unsupported collector schema_version; expected 1.0")
    for key in ("collection_id", "cluster_name", "started_at", "finished_at"):
        if not isinstance(payload.get(key), str) or not payload[key].strip():
            raise ValueError(f"Missing or invalid collection field: {key}")
    try:
        UUID(payload["collection_id"])
    except ValueError as exc:
        raise ValueError("collection_id must be a UUID") from exc
    for key in ("started_at", "finished_at"):
        try:
            timestamp = datetime.fromisoformat(payload[key].replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{key} must be an ISO 8601 timestamp") from exc
        if timestamp.utcoffset() is None:
            raise ValueError(f"{key} must include a UTC offset")
    if payload.get("cluster_id") is not None and (
        not isinstance(payload["cluster_id"], str) or not payload["cluster_id"].strip()
    ):
        raise ValueError("cluster_id must be a non-empty string or null")
    if payload.get("status") != "success":
        raise IncompleteSnapshotError(
            "Only successful collections can be normalized for authoritative processing"
        )

    topics_section = payload.get("topics")
    acls_section = payload.get("acls")
    for name, section in (("topics", topics_section), ("acls", acls_section)):
        if not isinstance(section, dict) or section.get("status") != "success":
            raise IncompleteSnapshotError(f"Collection section '{name}' is incomplete")
        if not isinstance(section.get("items"), list):
            raise ValueError(f"Collection section '{name}' must contain an items array")
        if section.get("error") is not None:
            raise ValueError(f"Successful collection section '{name}' cannot contain an error")
        for key in ("started_at", "finished_at"):
            if not isinstance(section.get(key), str):
                raise ValueError(f"Collection section '{name}' is missing {key}")
            try:
                timestamp = datetime.fromisoformat(section[key].replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError(f"Collection section '{name}' has invalid {key}") from exc
            if timestamp.utcoffset() is None:
                raise ValueError(f"Collection section '{name}' {key} must include a UTC offset")

    cluster = payload["cluster_name"]
    cluster_id = payload.get("cluster_id")
    cluster_namespace = cluster_id or cluster
    topics: list[Topic] = []
    seen_topics: set[str] = set()
    for item in topics_section["items"]:
        if not isinstance(item, dict):
            raise ValueError("Topic entry must be an object")
        name = item.get("name")
        partitions = item.get("partition_count")
        factors = item.get("replication_factors")
        if (
            not isinstance(name, str)
            or not name
            or not isinstance(partitions, int)
            or isinstance(partitions, bool)
            or partitions < 0
            or not isinstance(factors, list)
            or any(
                not isinstance(value, int) or isinstance(value, bool) or value < 0
                for value in factors
            )
            or len(factors) != len(set(factors))
        ):
            raise ValueError("Topic entry has invalid name, partition count, or replication factors")
        if name in seen_topics:
            raise ValueError(f"Duplicate topic in collection: {name}")
        seen_topics.add(name)
        topics.append(
            Topic(
                stable_id("topic", cluster_namespace, name),
                cluster,
                name,
                partitions,
                tuple(factors),
            )
        )

    acls: list[ACL] = []
    for item in acls_section["items"]:
        if not isinstance(item, dict):
            raise ValueError("ACL entry must be an object")
        fields = (
            "resource_type",
            "resource_name",
            "resource_pattern_type",
            "principal",
            "host",
            "operation",
            "permission_type",
        )
        if any(
            not isinstance(item.get(key), str)
            or (key != "resource_name" and not item[key].strip())
            for key in fields
        ):
            raise ValueError("ACL entry is missing one or more string fields")
        acls.append(ACL(*(item[key] for key in fields)))

    return Snapshot(
        payload["collection_id"],
        cluster,
        cluster_id,
        payload["started_at"],
        payload["finished_at"],
        tuple(topics),
        tuple(acls),
    )

