"""Open-format graph export."""

import csv
import json
from pathlib import Path
import xml.etree.ElementTree as ET
from typing import Any

from .models import Graph


def graph_json(graph: Graph) -> str:
    return json.dumps(graph.to_dict(), ensure_ascii=False, indent=2)


def graph_csv(graph: Graph) -> dict[str, str]:
    nodes_file = _csv_text(
        ("id", "type", "name", "cluster", "attributes"),
        (
            (node.id, node.type, node.name, node.cluster, json.dumps(node.attributes))
            for node in graph.nodes
        ),
    )
    edges_file = _csv_text(
        ("id", "source", "target", "type", "classification", "evidence"),
        (
            (
                edge.id,
                edge.source,
                edge.target,
                edge.type,
                edge.classification.value,
                json.dumps([_evidence_dict(item) for item in edge.evidence]),
            )
            for edge in graph.edges
        ),
    )
    return {"nodes.csv": nodes_file, "edges.csv": edges_file}


def _csv_text(headers: tuple[str, ...], rows: Any) -> str:
    from io import StringIO

    output = StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(headers)
    for row in rows:
        writer.writerow(tuple(_safe_cell(value) for value in row))
    return output.getvalue()


def _safe_cell(value: Any) -> Any:
    if isinstance(value, str) and value.startswith(("=", "+", "-", "@", "\t", "\r")):
        return "'" + value
    return value


def _evidence_dict(evidence: Any) -> dict[str, Any]:
    return {
        "source_type": evidence.source_type,
        "source_id": evidence.source_id,
        "run_id": evidence.run_id,
        "rule": evidence.rule,
        "rule_version": evidence.rule_version,
        "classification": evidence.classification.value,
        "details": evidence.details,
        "limitations": evidence.limitations,
    }


def graph_graphml(graph: Graph) -> str:
    namespace = "http://graphml.graphdrawing.org/xmlns"
    ET.register_namespace("", namespace)
    root = ET.Element(f"{{{namespace}}}graphml")
    for key_id, domain, name in (
        ("type", "node", "type"),
        ("name", "node", "name"),
        ("cluster", "node", "cluster"),
        ("edge_type", "edge", "type"),
        ("classification", "edge", "classification"),
        ("evidence", "edge", "evidence"),
    ):
        ET.SubElement(
            root,
            f"{{{namespace}}}key",
            id=key_id,
            **{"for": domain, "attr.name": name, "attr.type": "string"},
        )
    graph_element = ET.SubElement(root, f"{{{namespace}}}graph", id=graph.generation_id, edgedefault="directed")
    for node in graph.nodes:
        node_element = ET.SubElement(graph_element, f"{{{namespace}}}node", id=node.id)
        for key, value in (("type", node.type), ("name", node.name), ("cluster", node.cluster)):
            ET.SubElement(node_element, f"{{{namespace}}}data", key=key).text = value
    for edge in graph.edges:
        edge_element = ET.SubElement(
            graph_element,
            f"{{{namespace}}}edge",
            id=edge.id,
            source=edge.source,
            target=edge.target,
        )
        ET.SubElement(edge_element, f"{{{namespace}}}data", key="edge_type").text = edge.type
        ET.SubElement(edge_element, f"{{{namespace}}}data", key="classification").text = (
            edge.classification.value
        )
        ET.SubElement(edge_element, f"{{{namespace}}}data", key="evidence").text = json.dumps(
            [_evidence_dict(item) for item in edge.evidence], ensure_ascii=False
        )
    return ET.tostring(root, encoding="unicode", xml_declaration=True)


def graph_mermaid(graph: Graph) -> str:
    lines = ["flowchart LR"]
    safe_ids = {node.id: f"n{index}" for index, node in enumerate(graph.nodes)}
    for node in graph.nodes:
        label = node.name.replace('"', "'")
        lines.append(f'  {safe_ids[node.id]}["{label} ({node.type})"]')
    for edge in graph.edges:
        label = edge.type.replace("_", " ")
        lines.append(f'  {safe_ids[edge.source]} -->|"{label}"| {safe_ids[edge.target]}')
    return "\n".join(lines) + "\n"


def graph_excel(graph: Graph, path: str | Path) -> None:
    """Write a filtered workbook with nodes, edges, and one row per evidence item."""
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font
    except ImportError as exc:
        raise RuntimeError("Excel export requires the optional dependency: pip install .[excel]") from exc

    workbook = Workbook()
    nodes_sheet = workbook.active
    nodes_sheet.title = "Nodes"
    _write_sheet(
        nodes_sheet,
        ("ID", "Type", "Name", "Cluster", "Attributes"),
        (
            (node.id, node.type, node.name, node.cluster, json.dumps(node.attributes))
            for node in graph.nodes
        ),
        Font(bold=True),
    )
    edges_sheet = workbook.create_sheet("Edges")
    _write_sheet(
        edges_sheet,
        ("ID", "Source", "Target", "Type", "Classification"),
        (
            (edge.id, edge.source, edge.target, edge.type, edge.classification.value)
            for edge in graph.edges
        ),
        Font(bold=True),
    )
    evidence_sheet = workbook.create_sheet("Evidence")
    _write_sheet(
        evidence_sheet,
        ("Edge ID", "Source Type", "Source ID", "Run ID", "Rule", "Rule Version",
         "Classification", "Details", "Limitations"),
        (
            (
                edge.id,
                evidence.source_type,
                evidence.source_id,
                evidence.run_id,
                evidence.rule,
                evidence.rule_version,
                evidence.classification.value,
                json.dumps(evidence.details, ensure_ascii=False),
                json.dumps(evidence.limitations, ensure_ascii=False),
            )
            for edge in graph.edges
            for evidence in edge.evidence
        ),
        Font(bold=True),
    )
    workbook.save(path)


def _write_sheet(sheet: Any, headers: tuple[str, ...], rows: Any, header_font: Any) -> None:
    sheet.append(headers)
    for cell in sheet[1]:
        cell.font = header_font
    for row in rows:
        sheet.append(tuple(_safe_cell(value) for value in row))
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = sheet.dimensions
    for column in sheet.columns:
        column_letter = column[0].column_letter
        width = min(max(len(str(cell.value or "")) for cell in column) + 2, 60)
        sheet.column_dimensions[column_letter].width = max(width, 10)

