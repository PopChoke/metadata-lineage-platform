"""Focused Elasticsearch persistence boundaries for immutable run documents."""

from collections.abc import Iterable, Iterator
from datetime import datetime, timezone
import re
from typing import Any

from .models import Graph, Snapshot


class ElasticsearchRegistry:
    """Store individually-addressable metadata and lineage documents in Elasticsearch."""

    def __init__(self, client: Any, *, index_prefix: str = "mlp"):
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", index_prefix):
            raise ValueError("index_prefix may contain lowercase letters, digits, '_' and '-'")
        self.client = client
        self.index_prefix = index_prefix

    @classmethod
    def from_url(cls, url: str, *, index_prefix: str = "mlp", **client_options: Any):
        try:
            from elasticsearch import Elasticsearch
        except ImportError as exc:
            raise RuntimeError(
                "Elasticsearch support is unavailable; install metadata-lineage-platform"
            ) from exc
        return cls(Elasticsearch(url, **client_options), index_prefix=index_prefix)

    def install_templates(self) -> dict[str, str]:
        """Install keyword/date mappings before first publication to the target indices."""
        metadata_name = f"{self.index_prefix}-metadata-v1"
        lineage_name = f"{self.index_prefix}-lineage-v1"
        self.client.indices.put_index_template(
            name=metadata_name,
            index_patterns=[f"{self.index_prefix}-metadata-*"],
            priority=500,
            template={"mappings": _mappings()},
        )
        self.client.indices.put_index_template(
            name=lineage_name,
            index_patterns=[f"{self.index_prefix}-lineage-*"],
            priority=500,
            template={"mappings": _mappings()},
        )
        return {"metadata": metadata_name, "lineage": lineage_name}

    def publish_metadata(self, snapshot: Snapshot) -> dict[str, int]:
        documents = [
            (
                self._index("metadata", snapshot.cluster),
                f"{topic.id}-{snapshot.collection_id}",
                {
                    "kind": "topic",
                    "run_id": snapshot.collection_id,
                    "cluster": snapshot.cluster,
                    "cluster_id": snapshot.cluster_id,
                    "topic": topic.__dict__,
                },
            )
            for topic in snapshot.topics
        ]
        documents.extend(
            (
                self._index("metadata", snapshot.cluster),
                _acl_document_id(snapshot.collection_id, acl.to_dict()),
                {
                    "kind": "acl",
                    "run_id": snapshot.collection_id,
                    "cluster": snapshot.cluster,
                    "cluster_id": snapshot.cluster_id,
                    "acl": acl.to_dict(),
                },
            )
            for acl in snapshot.acls
        )
        stats = self._publish(documents)
        manifest = {
            "kind": "metadata_run",
            "status": "complete",
            "run_id": snapshot.collection_id,
            "cluster": snapshot.cluster,
            "cluster_id": snapshot.cluster_id,
            "started_at": snapshot.started_at,
            "finished_at": snapshot.finished_at,
            "topic_count": len(snapshot.topics),
            "acl_count": len(snapshot.acls),
            "schema_version": "1.0",
        }
        manifest_stats = self._publish(
            [
                (
                    self._index("metadata", snapshot.cluster),
                    f"metadata-run-{snapshot.collection_id}",
                    manifest,
                )
            ]
        )
        return {
            "indexed": stats["indexed"] + manifest_stats["indexed"],
            "failed": stats["failed"] + manifest_stats["failed"],
        }

    def publish_lineage(self, graph: Graph) -> dict[str, int]:
        documents = [
            (self._index("lineage", graph.cluster), f"{node.id}-{graph.generation_id}", {
                "kind": "node",
                "generation_id": graph.generation_id,
                "run_id": graph.run_id,
                "cluster": graph.cluster,
                "node": node.__dict__,
            })
            for node in graph.nodes
        ]
        documents.extend(
            (
                self._index("lineage", graph.cluster),
                edge.id,
                {
                    "kind": "edge",
                    "generation_id": graph.generation_id,
                    "run_id": graph.run_id,
                    "cluster": graph.cluster,
                    "edge": _edge_document(edge),
                },
            )
            for edge in graph.edges
        )
        stats = self._publish(documents)
        manifest = {
            "kind": "lineage_generation",
            "status": "complete",
            "generation_id": graph.generation_id,
            "run_id": graph.run_id,
            "cluster": graph.cluster,
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "node_count": len(graph.nodes),
            "edge_count": len(graph.edges),
        }
        manifest_stats = self._publish(
            [
                (
                    self._index("lineage", graph.cluster),
                    f"lineage-generation-{graph.generation_id}",
                    manifest,
                )
            ]
        )
        return {
            "indexed": stats["indexed"] + manifest_stats["indexed"],
            "failed": stats["failed"] + manifest_stats["failed"],
        }

    def latest_metadata_run(self, cluster: str) -> dict[str, Any] | None:
        """Find the newest complete snapshot manifest without loading object documents."""
        response = self.client.search(
            index=self._index("metadata", cluster),
            query={
                "bool": {
                    "filter": [
                        {"term": {"kind": "metadata_run"}},
                        {"term": {"status": "complete"}},
                        {"term": {"cluster": cluster}},
                    ]
                }
            },
            sort=[{"finished_at": "desc"}],
            size=1,
        )
        hits = response.get("hits", {}).get("hits", [])
        return hits[0]["_source"] if hits else None

    def metadata_documents(self, cluster: str, run_id: str) -> Iterator[dict[str, Any]]:
        """Stream one historical snapshot's objects using Elasticsearch scroll pagination."""
        try:
            from elasticsearch.helpers import scan
        except ImportError as exc:
            raise RuntimeError("Install the Elasticsearch Python client to retrieve documents") from exc
        for hit in scan(
            self.client,
            index=self._index("metadata", cluster),
            query={
                "query": {
                    "bool": {
                        "filter": [
                            {"term": {"run_id": run_id}},
                            {"terms": {"kind": ["topic", "acl"]}},
                        ]
                    }
                }
            },
            size=500,
        ):
            yield hit["_source"]

    def latest_lineage_generation(self, cluster: str) -> dict[str, Any] | None:
        """Find the newest complete lineage generation manifest."""
        response = self.client.search(
            index=self._index("lineage", cluster),
            query={
                "bool": {
                    "filter": [
                        {"term": {"kind": "lineage_generation"}},
                        {"term": {"status": "complete"}},
                        {"term": {"cluster": cluster}},
                    ]
                }
            },
            sort=[{"finished_at": "desc"}],
            size=1,
        )
        hits = response.get("hits", {}).get("hits", [])
        return hits[0]["_source"] if hits else None

    def lineage_documents(self, cluster: str, generation_id: str) -> Iterator[dict[str, Any]]:
        """Stream one generation's nodes and edges using Elasticsearch pagination."""
        try:
            from elasticsearch.helpers import scan
        except ImportError as exc:
            raise RuntimeError("Install the Elasticsearch Python client to retrieve documents") from exc
        for hit in scan(
            self.client,
            index=self._index("lineage", cluster),
            query={
                "query": {
                    "bool": {
                        "filter": [
                            {"term": {"generation_id": generation_id}},
                            {"terms": {"kind": ["node", "edge"]}},
                        ]
                    }
                }
            },
            size=500,
        ):
            yield hit["_source"]

    def _publish(self, documents: Iterable[tuple[str, str, dict[str, Any]]]) -> dict[str, int]:
        try:
            from elasticsearch.helpers import streaming_bulk
        except ImportError as exc:
            raise RuntimeError("Install the Elasticsearch Python client to publish documents") from exc
        indexed = failed = 0
        failure_statuses: dict[str, int] = {}
        actions = (
            {"_op_type": "index", "_index": index, "_id": doc_id, "_source": source}
            for index, doc_id, source in documents
        )
        for success, result in streaming_bulk(
            self.client,
            actions,
            chunk_size=500,
            max_retries=5,
            initial_backoff=1,
            max_backoff=30,
            raise_on_error=False,
            raise_on_exception=False,
        ):
            if success:
                indexed += 1
            else:
                failed += 1
                details = result.get("index", {})
                status = str(details.get("status", "unknown"))
                failure_statuses[status] = failure_statuses.get(status, 0) + 1
        if failed:
            summary = ", ".join(
                f"{status}: {count}" for status, count in sorted(failure_statuses.items())
            )
            raise RuntimeError(
                f"Elasticsearch bulk publication incomplete: indexed={indexed}, "
                f"failed={failed} ({summary})"
            )
        return {"indexed": indexed, "failed": failed}

    def _index(self, kind: str, cluster: str) -> str:
        cluster_slug = re.sub(r"[^a-z0-9_-]+", "-", cluster.lower()).strip("-_")
        if not cluster_slug:
            raise ValueError("Cluster name cannot be normalized to an Elasticsearch index")
        return f"{self.index_prefix}-{kind}-{cluster_slug}"[:255]


def _acl_document_id(run_id: str, acl: dict[str, str]) -> str:
    import hashlib
    import json

    encoded = json.dumps([run_id, acl], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _edge_document(edge: Any) -> dict[str, Any]:
    from dataclasses import asdict

    result = asdict(edge)
    result["classification"] = edge.classification.value
    for evidence in result["evidence"]:
        evidence["classification"] = evidence["classification"].value
    return result


def _mappings() -> dict[str, Any]:
    keyword_fields = (
        "kind",
        "status",
        "cluster",
        "cluster_id",
        "run_id",
        "generation_id",
        "schema_version",
    )
    mappings: dict[str, Any] = {
        "dynamic": False,
        "properties": {
            **{name: {"type": "keyword"} for name in keyword_fields},
            "started_at": {"type": "date"},
            "finished_at": {"type": "date"},
            "topic_count": {"type": "integer"},
            "acl_count": {"type": "integer"},
            "node_count": {"type": "integer"},
            "edge_count": {"type": "integer"},
            "topic": {
                "dynamic": False,
                "properties": {
                    "id": {"type": "keyword"},
                    "cluster": {"type": "keyword"},
                    "name": {"type": "keyword"},
                    "partition_count": {"type": "integer"},
                    "replication_factors": {"type": "integer"},
                },
            },
            "acl": {
                "dynamic": False,
                "properties": {
                    name: {"type": "keyword"}
                    for name in (
                        "resource_type",
                        "resource_name",
                        "resource_pattern_type",
                        "principal",
                        "host",
                        "operation",
                        "permission_type",
                    )
                },
            },
            "node": {
                "dynamic": False,
                "properties": {
                    "id": {"type": "keyword"},
                    "type": {"type": "keyword"},
                    "name": {"type": "keyword"},
                    "cluster": {"type": "keyword"},
                    "attributes": {"type": "object", "enabled": False},
                },
            },
            "edge": {
                "dynamic": False,
                "properties": {
                    "id": {"type": "keyword"},
                    "source": {"type": "keyword"},
                    "target": {"type": "keyword"},
                    "type": {"type": "keyword"},
                    "classification": {"type": "keyword"},
                    "evidence": {"type": "object", "enabled": False},
                },
            },
        },
    }
    return mappings

