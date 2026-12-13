"use strict";

const svgNS = "http://www.w3.org/2000/svg";
const elements = {
  search: document.getElementById("search"),
  type: document.getElementById("type-filter"),
  clearFocus: document.getElementById("clear-focus"),
  graph: document.getElementById("graph"),
  graphStatus: document.getElementById("graph-status"),
  graphError: document.getElementById("graph-error"),
  viewport: document.getElementById("graph-viewport"),
  inspector: document.getElementById("inspector"),
  resources: document.getElementById("resource-list"),
  resourceCount: document.getElementById("resource-count"),
  quality: document.getElementById("quality-list"),
  qualityCount: document.getElementById("quality-count"),
};
const state = {
  graph: null,
  quality: null,
  nodesById: new Map(),
  focus: null,
  selection: null,
};

function element(tag, className, text) {
  const result = document.createElement(tag);
  if (className) result.className = className;
  if (text !== undefined) result.textContent = text;
  return result;
}

function svgElement(tag, attributes = {}) {
  const result = document.createElementNS(svgNS, tag);
  for (const [key, value] of Object.entries(attributes)) result.setAttribute(key, value);
  return result;
}

function matchingNodes() {
  const term = elements.search.value.trim().toLocaleLowerCase();
  return state.graph.nodes.filter((node) => {
    const matchesType = elements.type.value === "all" || node.type === elements.type.value;
    return matchesType && (!term || `${node.name} ${node.id} ${node.cluster}`.toLocaleLowerCase().includes(term));
  });
}

function edgeLabel(edge) {
  if (edge.type === "authorized_read") return "READ";
  if (edge.type === "authorized_write") return "WRITE";
  return edge.type;
}

function nodeFor(id) {
  return state.nodesById.get(id);
}

function selectNode(id) {
  state.focus = id;
  state.selection = { kind: "node", value: nodeFor(id) };
  renderGraph();
  renderInspector();
  elements.viewport.scrollTop = 0;
}

function selectEdge(edge) {
  state.selection = { kind: "edge", value: edge };
  renderGraph();
  renderInspector();
}

function selectFinding(finding) {
  state.focus = state.nodesById.has(finding.resource_id) ? finding.resource_id : null;
  state.selection = { kind: "finding", value: finding };
  renderGraph();
  renderInspector();
  document.querySelector(".inspector-card").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function resetSelection() {
  state.focus = null;
  state.selection = null;
  renderGraph();
  renderInspector();
}

function makeMarker(id, colorClass) {
  const marker = svgElement("marker", {
    id, viewBox: "0 0 10 10", refX: "9", refY: "5",
    markerWidth: "6", markerHeight: "6", orient: "auto-start-reverse",
  });
  marker.append(svgElement("path", { d: "M 0 0 L 10 5 L 0 10 z", class: colorClass }));
  return marker;
}

function makeGraphNode(node, x, y) {
  const kindClass = ["topic", "principal", "application"].includes(node.type) ? node.type : "other";
  const classes = ["graph-node", `node-${kindClass}`];
  if (state.focus === node.id) classes.push("selected");
  const group = svgElement("g", {
    class: classes.join(" "),
    transform: `translate(${x} ${y})`,
    tabindex: "0",
    role: "button",
    "aria-label": `${node.type}: ${node.name}`,
  });
  group.append(svgElement("rect", { width: "250", height: "43", rx: "8" }));
  group.append(svgElement("circle", { cx: "17", cy: "21", r: "4" }));
  const name = svgElement("text", { x: "29", y: "19" });
  name.textContent = node.name.length > 30 ? `${node.name.slice(0, 27)}...` : node.name;
  group.append(name);
  const kind = svgElement("text", { x: "29", y: "33", class: "node-kind" });
  kind.textContent = node.type.toUpperCase();
  group.append(kind);
  const title = svgElement("title");
  title.textContent = node.name;
  group.append(title);
  group.addEventListener("click", () => selectNode(node.id));
  group.addEventListener("keydown", (event) => {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      selectNode(node.id);
    }
  });
  return group;
}

function makeGraphEdge(edge, source, target) {
  const forwards = target.x >= source.x;
  const startX = source.x + (forwards ? 250 : 0);
  const endX = target.x + (forwards ? 0 : 250);
  const startY = source.y + 21;
  const endY = target.y + 21;
  const middleX = (startX + endX) / 2;
  const pathData = `M ${startX} ${startY} C ${middleX} ${startY}, ${middleX} ${endY}, ${endX} ${endY}`;
  const kind = ["authorized_read", "authorized_write"].includes(edge.type) ? edge.type : "other";
  const group = svgElement("g", {
    tabindex: "0",
    role: "button",
    class: "graph-edge-group",
    "aria-label": `${nodeFor(edge.source).name} to ${nodeFor(edge.target).name}: ${edgeLabel(edge)}, ${edge.classification}`,
  });
  const markerId = kind === "authorized_write" ? "arrow-write" : kind === "authorized_read" ? "arrow-read" : "arrow-other";
  const selected = state.selection && state.selection.kind === "edge" && state.selection.value.id === edge.id;
  group.append(svgElement("path", {
    d: pathData,
    class: `graph-edge edge-${kind}${selected ? " selected" : ""}`,
    "marker-end": `url(#${markerId})`,
  }));
  group.append(svgElement("path", { d: pathData, class: "graph-edge-hit" }));
  const title = svgElement("title");
  title.textContent = `${edgeLabel(edge)}: ${nodeFor(edge.source).name} → ${nodeFor(edge.target).name} (${edge.classification})`;
  group.append(title);
  group.addEventListener("click", () => selectEdge(edge));
  group.addEventListener("keydown", (event) => {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      selectEdge(edge);
    }
  });
  return group;
}

function renderGraph() {
  const allNodes = state.graph.nodes;
  const seeds = state.focus ? [nodeFor(state.focus)] : matchingNodes();
  const filtered = Boolean(state.focus || elements.search.value.trim() || elements.type.value !== "all");
  const seedIds = new Set(seeds.map((node) => node.id));
  const edges = filtered
    ? state.graph.edges.filter((edge) => seedIds.has(edge.source) || seedIds.has(edge.target))
    : state.graph.edges;
  const shownIds = new Set(seedIds);
  for (const edge of edges) {
    shownIds.add(edge.source);
    shownIds.add(edge.target);
  }
  const nodes = filtered ? allNodes.filter((node) => shownIds.has(node.id)) : allNodes;
  elements.clearFocus.hidden = !state.focus;
  if (state.focus) {
    elements.graphStatus.textContent = `Direct connections of ${nodeFor(state.focus).name} · ${nodes.length} resources, ${edges.length} relationships`;
  } else if (filtered) {
    elements.graphStatus.textContent = `${seeds.length} matching resources · ${nodes.length} shown with direct neighbors`;
  } else {
    elements.graphStatus.textContent = `${nodes.length} resources · ${edges.length} relationships`;
  }

  elements.graph.replaceChildren();
  if (!nodes.length || nodes.length > 300 || edges.length > 2000) {
    elements.viewport.hidden = true;
    elements.graphError.hidden = false;
    elements.graphError.textContent = !nodes.length
      ? "No resources match your search."
      : `This view contains ${nodes.length} resources and ${edges.length} relationships. Search or select a resource to reduce the graph (maximum 300 resources and 2,000 relationships).`;
    return;
  }
  elements.viewport.hidden = false;
  elements.graphError.hidden = true;
  const columns = [
    { key: "principal", label: "PRINCIPALS", x: 30, nodes: [] },
    { key: "topic", label: "TOPICS", x: 390, nodes: [] },
    { key: "other", label: "APPLICATIONS & OTHER", x: 750, nodes: [] },
  ];
  for (const node of nodes) {
    const column = columns.find((item) => item.key === node.type) || columns[2];
    column.nodes.push(node);
  }
  const positions = new Map();
  let maxRows = 1;
  for (const column of columns) {
    column.nodes.sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id));
    maxRows = Math.max(maxRows, column.nodes.length);
    column.nodes.forEach((node, index) => positions.set(node.id, { x: column.x, y: 58 + index * 57 }));
  }
  const height = Math.max(430, 80 + maxRows * 57);
  elements.graph.setAttribute("viewBox", `0 0 1040 ${height}`);
  elements.graph.setAttribute("width", "1040");
  elements.graph.setAttribute("height", String(height));
  const defs = svgElement("defs");
  defs.append(makeMarker("arrow-write", "arrow-write"));
  defs.append(makeMarker("arrow-read", "arrow-read"));
  defs.append(makeMarker("arrow-other", "arrow-other"));
  elements.graph.append(defs);
  for (const column of columns) {
    const heading = svgElement("text", { x: String(column.x), y: "30", class: "graph-column" });
    heading.textContent = `${column.label} (${column.nodes.length})`;
    elements.graph.append(heading);
  }
  for (const edge of edges) {
    elements.graph.append(makeGraphEdge(edge, positions.get(edge.source), positions.get(edge.target)));
  }
  for (const node of nodes) {
    const position = positions.get(node.id);
    elements.graph.append(makeGraphNode(node, position.x, position.y));
  }
}

function detailRow(container, label, value) {
  const row = element("div", "detail-row");
  row.append(element("strong", null, label));
  row.append(element("span", null, String(value)));
  container.append(row);
}

function detailLimitations(container, limitations) {
  if (!limitations.length) return;
  const row = element("div", "detail-row");
  row.append(element("strong", null, "Limitations"));
  const list = element("ul");
  for (const limitation of limitations) list.append(element("li", null, limitation));
  row.append(list);
  container.append(row);
}

function renderInspector() {
  const container = elements.inspector;
  container.replaceChildren();
  if (!state.selection) {
    const empty = element("div", "inspector-empty");
    empty.append(element("div", "inspector-empty-icon", "◇"));
    empty.append(element("strong", null, "Nothing selected yet"));
    empty.append(element("p", null, "Select a resource or connection to see its details and source evidence."));
    container.append(empty);
    return;
  }
  const { kind, value } = state.selection;
  container.append(element("div", "detail-kicker", kind === "node" ? "Resource" : kind === "edge" ? "Relationship" : "Quality finding"));
  if (kind === "node") {
    container.append(element("h4", "detail-title", value.name));
    container.append(element("span", "detail-pill", value.type.toUpperCase()));
    detailRow(container, "Cluster", value.cluster);
    detailRow(container, "Resource ID", value.id);
    const edges = state.graph.edges.filter((edge) => edge.source === value.id || edge.target === value.id);
    container.append(element("div", "edge-list-heading", `Direct relationships (${edges.length})`));
    if (!edges.length) container.append(element("div", "muted", "No relationships in this graph."));
    for (const edge of edges) {
      const source = nodeFor(edge.source);
      const target = nodeFor(edge.target);
      const button = element("button", "edge-button", `${source.name} → ${target.name} · ${edgeLabel(edge)} · ${edge.classification}`);
      button.type = "button";
      button.addEventListener("click", () => selectEdge(edge));
      container.append(button);
    }
  } else if (kind === "edge") {
    container.append(element("h4", "detail-title", `${nodeFor(value.source).name} → ${nodeFor(value.target).name}`));
    container.append(element("span", "detail-pill", `${edgeLabel(value)} · ${value.classification}`));
    detailRow(container, "Relationship ID", value.id);
    for (const evidence of value.evidence) {
      container.append(element("div", "edge-list-heading", "Source evidence"));
      detailRow(container, "Source", `${evidence.source_type} · ${evidence.source_id}`);
      detailRow(container, "Collection run", evidence.run_id);
      detailRow(container, "Rule", `${evidence.rule} · v${evidence.rule_version}`);
      const row = element("div", "detail-row");
      row.append(element("strong", null, "Evidence details"));
      row.append(element("pre", "evidence-json", JSON.stringify(evidence.details, null, 2)));
      container.append(row);
      detailLimitations(container, evidence.limitations);
    }
  } else {
    container.append(element("h4", "detail-title", value.rule));
    container.append(element("span", "detail-pill", value.severity.toUpperCase()));
    detailRow(container, "Finding", value.message);
    detailRow(container, "Resource ID", value.resource_id);
    detailLimitations(container, value.limitations);
  }
}

function renderResources() {
  const matches = matchingNodes().sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id));
  elements.resources.replaceChildren();
  elements.resourceCount.textContent = String(matches.length);
  if (!matches.length) {
    elements.resources.append(element("div", "empty-state", "No resources match your filters."));
    return;
  }
  for (const node of matches) {
    const button = element("button", "resource-button");
    button.type = "button";
    const content = element("span", "item-content");
    content.append(element("span", "item-name", node.name));
    content.append(element("span", "item-meta", node.cluster));
    button.append(content);
    button.append(element("span", "item-badge", node.type));
    button.append(element("span", "item-arrow", "›"));
    button.addEventListener("click", () => selectNode(node.id));
    elements.resources.append(button);
  }
}

function renderQuality() {
  const term = elements.search.value.trim().toLocaleLowerCase();
  const findings = state.quality.findings.filter((finding) => {
    const node = nodeFor(finding.resource_id);
    return !term || `${finding.rule} ${finding.message} ${finding.severity} ${node ? node.name : ""}`.toLocaleLowerCase().includes(term);
  });
  elements.quality.replaceChildren();
  elements.qualityCount.textContent = String(findings.length);
  if (!findings.length) {
    elements.quality.append(element("div", "empty-state", "No quality findings match your search."));
    return;
  }
  for (const finding of findings) {
    const button = element("button", "quality-item");
    button.type = "button";
    const content = element("span", "item-content");
    content.append(element("span", "item-name", finding.message));
    content.append(element("span", "item-meta", finding.rule));
    button.append(content);
    const severity = ["warning", "error", "info"].includes(finding.severity) ? finding.severity : "info";
    button.append(element("span", `item-badge ${severity}`, finding.severity));
    button.addEventListener("click", () => selectFinding(finding));
    elements.quality.append(button);
  }
}

function render() {
  renderGraph();
  renderInspector();
  renderResources();
  renderQuality();
}

async function initialize() {
  const response = await fetch("/api/results", { cache: "no-store" });
  if (!response.ok) throw new Error(`Unable to load results (HTTP ${response.status}).`);
  const data = await response.json();
  state.graph = data.graph;
  state.quality = data.quality;
  state.nodesById = new Map(state.graph.nodes.map((node) => [node.id, node]));
  document.getElementById("cluster-name").textContent = state.graph.cluster;
  document.getElementById("run-id").textContent = `Run ${state.graph.run_id}`;
  document.getElementById("metric-topics").textContent = String(state.graph.nodes.filter((node) => node.type === "topic").length);
  document.getElementById("metric-principals").textContent = String(state.graph.nodes.filter((node) => node.type === "principal").length);
  document.getElementById("metric-edges").textContent = String(state.graph.edges.length);
  document.getElementById("metric-findings").textContent = String(state.quality.findings.length);
  elements.search.addEventListener("input", () => { state.focus = null; state.selection = null; render(); });
  elements.type.addEventListener("change", () => { state.focus = null; state.selection = null; render(); });
  elements.clearFocus.addEventListener("click", resetSelection);
  render();
}

initialize().catch((error) => {
  const message = document.getElementById("fatal-error");
  message.textContent = error.message;
  message.hidden = false;
  elements.graphStatus.textContent = "Results could not be loaded.";
});
