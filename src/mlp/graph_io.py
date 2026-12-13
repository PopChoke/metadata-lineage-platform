"""Validated loading of lineage graphs for all consumers."""

import json
from pathlib import Path
from typing import Any

from .models import Classification, Edge, Evidence, Graph, Node


def _strings(value: dict[str, Any], keys: tuple[str, ...], label: str) -> None:
    if any(not isinstance(value.get(key), str) or not value[key] for key in keys):
        raise ValueError(f"lineage.json contains an invalid {label}")


def _classification(value: Any, label: str) -> Classification:
    try:
        return Classification(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"lineage.json contains an invalid {label} classification") from exc


def parse_graph(payload: Any) -> Graph:
    """Validate graph structure, references and evidence, then construct domain objects."""
    if not isinstance(payload, dict):
        raise ValueError("lineage.json must contain a JSON object")
    _strings(payload, ("run_id", "generation_id", "cluster"), "graph")
    if not isinstance(payload.get("nodes"), list) or not isinstance(payload.get("edges"), list):
        raise ValueError("lineage.json must contain nodes and edges arrays")

    nodes = []
    node_ids = set()
    for item in payload["nodes"]:
        if not isinstance(item, dict):
            raise ValueError("lineage.json contains an invalid node")
        _strings(item, ("id", "type", "name", "cluster"), "node")
        if item["id"] in node_ids:
            raise ValueError("lineage.json contains duplicate node IDs")
        attributes = item.get("attributes", {})
        if not isinstance(attributes, dict):
            raise ValueError("lineage.json contains invalid node attributes")
        nodes.append(Node(item["id"], item["type"], item["name"], item["cluster"], attributes))
        node_ids.add(item["id"])

    edges = []
    edge_ids = set()
    for item in payload["edges"]:
        if not isinstance(item, dict):
            raise ValueError("lineage.json contains an invalid edge")
        _strings(item, ("id", "source", "target", "type", "classification"), "edge")
        if item["id"] in edge_ids or item["source"] not in node_ids or item["target"] not in node_ids:
            raise ValueError("lineage.json contains duplicate edges or unknown endpoints")
        if not isinstance(item.get("evidence"), list) or not item["evidence"]:
            raise ValueError("lineage.json contains an edge without evidence")
        evidence = []
        for source in item["evidence"]:
            if not isinstance(source, dict):
                raise ValueError("lineage.json contains invalid edge evidence")
            _strings(
                source,
                ("source_type", "source_id", "run_id", "rule", "rule_version", "classification"),
                "edge evidence",
            )
            if source["run_id"] != payload["run_id"]:
                raise ValueError("lineage.json contains evidence from a different run")
            if not isinstance(source.get("details"), dict):
                raise ValueError("lineage.json contains invalid evidence details")
            limitations = source.get("limitations")
            if not isinstance(limitations, list) or any(
                not isinstance(item, str) for item in limitations
            ):
                raise ValueError("lineage.json contains invalid evidence limitations")
            evidence.append(Evidence(
                source["source_type"], source["source_id"], source["run_id"], source["rule"],
                source["rule_version"], _classification(source["classification"], "evidence"),
                source["details"], tuple(limitations),
            ))
        edges.append(Edge(
            item["id"], item["source"], item["target"], item["type"],
            _classification(item["classification"], "edge"), tuple(evidence),
        ))
        edge_ids.add(item["id"])

    return Graph(
        payload["generation_id"], payload["run_id"], payload["cluster"],
        tuple(nodes), tuple(edges),
    )


def load_graph(path: str | Path) -> Graph:
    """Load a single graph without requiring a quality report."""
    with Path(path).open(encoding="utf-8") as file:
        return parse_graph(json.load(file))
