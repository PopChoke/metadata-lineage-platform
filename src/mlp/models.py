"""Canonical Kafka metadata and lineage contracts."""

from dataclasses import asdict, dataclass, field
from enum import Enum
import hashlib
import json
from typing import Any


class Classification(str, Enum):
    DECLARED = "DECLARED"
    AUTHORIZED = "AUTHORIZED"
    OBSERVED = "OBSERVED"
    INFERRED = "INFERRED"
    UNRESOLVED = "UNRESOLVED"


def stable_id(namespace: str, *parts: str) -> str:
    """Create a stable, namespaced identifier without exposing source values."""
    encoded = json.dumps([namespace, *parts], ensure_ascii=True, separators=(",", ":"))
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    return f"{namespace}:{digest}"


@dataclass(frozen=True)
class Topic:
    id: str
    cluster: str
    name: str
    partition_count: int
    replication_factors: tuple[int, ...]


@dataclass(frozen=True)
class ACL:
    resource_type: str
    resource_name: str
    resource_pattern_type: str
    principal: str
    host: str
    operation: str
    permission_type: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


@dataclass(frozen=True)
class Snapshot:
    collection_id: str
    cluster: str
    cluster_id: str | None
    started_at: str
    finished_at: str
    topics: tuple[Topic, ...]
    acls: tuple[ACL, ...]


@dataclass(frozen=True)
class Node:
    id: str
    type: str
    name: str
    cluster: str
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Evidence:
    source_type: str
    source_id: str
    run_id: str
    rule: str
    rule_version: str
    classification: Classification
    details: dict[str, Any]
    limitations: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        result = asdict(self)
        result["classification"] = self.classification.value
        return result


@dataclass(frozen=True)
class Edge:
    id: str
    source: str
    target: str
    type: str
    classification: Classification
    evidence: tuple[Evidence, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "source": self.source,
            "target": self.target,
            "type": self.type,
            "classification": self.classification.value,
            "evidence": tuple(item.to_dict() for item in self.evidence),
        }


@dataclass(frozen=True)
class Graph:
    generation_id: str
    run_id: str
    cluster: str
    nodes: tuple[Node, ...]
    edges: tuple[Edge, ...]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

