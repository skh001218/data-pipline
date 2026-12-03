(() => {
  "use strict";

  // Match the producer's ceiling of 128 source tables and 256 relationships.
  const MAX_NODES = 129;
  const MAX_EDGES = 384;
  const MAX_LABEL = 512; // Up to 256 Unicode code points in the producer.
  const MAX_MISSING = 8;
  const MAX_EXAMPLES = 16;
  const MAX_QUESTION = 1024;
  const missingLabels = new Map([
    ["bronze_lineage_missing", "브론즈 계보"],
    ["silver_lineage_missing", "실버 계보"],
    ["mart_input_reference_unresolved", "마트 입력 참조"],
    ["measure_source_reference_missing", "측정값의 원천 참조"],
    ["source_relationships_missing", "원천 테이블 간 관계"],
  ]);

  function first(value, limit) {
    return Array.isArray(value) ? value.slice(0, limit) : [];
  }

  function isText(value, limit) {
    return typeof value === "string" && value.length <= limit
      && Boolean(value.trim()) && !/[\u0000-\u001f\u007f-\u009f]/u.test(value);
  }

  function isIdentifier(value) {
    return isText(value, MAX_LABEL) && !/\s|->/u.test(value);
  }

  function renderLineage(section, lineage, onSourceSelect, element) {
    section.append(element("h3", "원천 계보"));
    const sources = new Map();
    const marts = new Map();
    const nodes = [];
    if (lineage?.status === "partial") {
      for (const node of first(lineage.nodes, MAX_NODES)) {
        const kind = node?.kind;
        const name = node?.name;
        const group = kind === "source_table" && isIdentifier(name) ? sources
          : kind === "mart" && isText(name, MAX_LABEL) ? marts : null;
        if (!group || group.has(name)) continue;
        const entry = { kind, name, outgoing: [] };
        group.set(name, entry);
        nodes.push(entry);
      }
    }

    const status = nodes.length ? "일부 계보만 확인할 수 있습니다."
      : lineage?.status === "unavailable" ? "원천 계보를 확인할 수 없습니다."
      : "등록된 원천 계보가 없습니다.";
    section.append(element("p", status, "mart-lineage-notice"));
    const gaps = new Set();
    for (const code of first(lineage?.missing, MAX_MISSING)) {
      if (missingLabels.has(code)) gaps.add(missingLabels.get(code));
    }
    if (gaps.size) {
      const missing = element("ul", "", "mart-lineage-notice");
      for (const label of gaps) missing.append(element("li", `${label} 정보 없음`));
      section.append(missing);
    }
    if (!nodes.length) return;

    for (const edge of first(lineage.edges, MAX_EDGES)) {
      const from = sources.get(edge?.from);
      if (!from) continue;
      if (edge.kind === "mart_input" && marts.has(edge.to)) {
        from.outgoing.push(`마트 입력 · 도착 마트 ${edge.to}`);
      } else if (edge.kind === "source_relationship" && sources.has(edge.to)
          && isIdentifier(edge.from_column) && isIdentifier(edge.to_column)) {
        from.outgoing.push(`원천 관계 · 출발 ${from.name}.${edge.from_column} → 도착 ${edge.to}.${edge.to_column}`);
      }
    }

    const list = element("ul", "", "mart-lineage-adjacency");
    for (const { kind, name, outgoing } of nodes) {
      const item = element("li");
      if (kind === "source_table" && typeof onSourceSelect === "function") {
        const button = element("button", name);
        button.type = "button";
        button.addEventListener("click", () => onSourceSelect({ kind, name }));
        item.append(button);
      } else {
        item.append(element("span", kind === "mart" ? `${name} 마트` : name));
      }
      if (outgoing.length) {
        const connections = element("ul");
        for (const text of outgoing) connections.append(element("li", text));
        item.append(connections);
      }
      list.append(item);
    }
    section.append(list);
  }

  function renderExamples(section, examples, element) {
    section.append(element("h3", "질문 예시"));
    const questions = examples?.status === "ok"
      ? first(examples.examples, MAX_EXAMPLES).filter((value) => isText(value, MAX_QUESTION))
      : [];
    if (!questions.length) {
      section.append(element("p", "등록된 질문 예시가 없습니다.", "mart-lineage-notice"));
      return;
    }
    const list = element("ul");
    for (const question of questions) list.append(element("li", question));
    section.append(list);
  }

  // The caller supplies producer results and owns any navigation after selection.
  function mount(root, { lineage, examples, onSourceSelect } = {}) {
    const document = root.ownerDocument;
    function element(tag, text = "", className = "") {
      const node = document.createElement(tag);
      node.textContent = text;
      if (className) node.className = className;
      return node;
    }

    const pane = element("div", "", "mart-lineage-pane");
    const lineageSection = element("section");
    renderLineage(lineageSection, lineage, onSourceSelect, element);
    const examplesSection = element("section");
    renderExamples(examplesSection, examples, element);
    pane.append(lineageSection, examplesSection);
    root.replaceChildren(pane);
  }

  if (typeof module === "object" && module.exports) {
    module.exports = { mount };
  } else {
    window.DBExplorerMartLineagePane = { mount };
  }
})();
