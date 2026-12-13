"""Read-only Kafka metadata collection with the raw 1.0 contract."""

from .collection import collect
from .config import ConnectionConfig

__all__ = ["ConnectionConfig", "collect"]
