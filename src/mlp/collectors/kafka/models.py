"""Kafka collector output matching raw contract 1.0."""

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Generic, TypeVar

T = TypeVar("T")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class Topic:
    name: str
    partition_count: int
    replication_factors: list[int]


@dataclass(frozen=True)
class ACL:
    resource_type: str
    resource_name: str
    resource_pattern_type: str
    principal: str
    host: str
    operation: str
    permission_type: str


@dataclass(frozen=True)
class Error:
    category: str
    code: int | None = None


@dataclass(frozen=True)
class Section(Generic[T]):
    status: str
    started_at: str
    finished_at: str
    items: list[T] | None
    error: Error | None = None


@dataclass(frozen=True)
class CollectionResult:
    schema_version: str
    collection_id: str
    cluster_name: str
    cluster_id: str | None
    started_at: str
    finished_at: str
    status: str
    topics: Section[Topic]
    acls: Section[ACL]

    def to_dict(self) -> dict:
        return asdict(self)
