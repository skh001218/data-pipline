const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const test = require("node:test");
const { runInNewContext } = require("node:vm");

const panePath = require.resolve("../db_explorer/web/mart_lineage_pane.js");
const { mount } = require(panePath);

class Element {
  constructor(tag, document) {
    this.tag = tag;
    this.ownerDocument = document;
    this.children = [];
    this.listeners = {};
    this.textContent = "";
  }

  set innerHTML(value) { assert.fail(`Unexpected HTML insertion: ${value}`); }
  addEventListener(type, listener) { this.listeners[type] = listener; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  all(tag) {
    return [...(this.tag === tag ? [this] : []), ...this.children.flatMap((child) => child.all(tag))];
  }
}

function makeRoot() {
  const document = { createElement: (tag) => new Element(tag, document) };
  return document.createElement("div");
}

const source = (name) => ({ kind: "source_table", name });
const mart = (name) => ({ kind: "mart", name });
const input = (from, to) => ({ kind: "mart_input", from, to });
const relationship = (from, from_column, to, to_column) => ({
  kind: "source_relationship", from, to, from_column, to_column,
});

test("renders producer lineage as directed nested lists and selects explicit source nodes", () => {
  const root = makeRoot();
  const selected = [];
  mount(root, {
    lineage: {
      status: "partial",
      nodes: [mart("daily"), source("store.events"), source("store.products")],
      edges: [
        input("store.events", "daily"),
        input("store.products", "daily"),
        relationship("store.events", "product_id", "store.products", "id"),
      ],
      missing: ["bronze_lineage_missing", "silver_lineage_missing"],
    },
    onSourceSelect: (node) => selected.push(node),
  });

  const [lineage] = root.all("section");
  assert.equal(lineage.all("h3")[0].textContent, "원천 계보");
  assert.equal(lineage.all("p")[0].textContent, "일부 계보만 확인할 수 있습니다.");
  const [gaps, adjacency] = lineage.children.filter(({ tag }) => tag === "ul");
  assert.deepEqual(gaps.children.map((item) => item.textContent), [
    "브론즈 계보 정보 없음", "실버 계보 정보 없음",
  ]);
  const [martItem, events, products] = adjacency.children;
  assert.equal(martItem.children[0].textContent, "daily 마트");
  assert.deepEqual(events.all("li").slice(1).map((item) => item.textContent), [
    "마트 입력 · 도착 마트 daily",
    "원천 관계 · 출발 store.events.product_id → 도착 store.products.id",
  ]);
  assert.deepEqual(products.all("li").slice(1).map((item) => item.textContent), [
    "마트 입력 · 도착 마트 daily",
  ]);
  assert.deepEqual(root.all("a"), []);
  const buttons = root.all("button");
  assert.deepEqual(buttons.map(({ textContent, type }) => [textContent, type]), [
    ["store.events", "button"], ["store.products", "button"],
  ]);
  assert.deepEqual(selected, []);
  buttons[1].listeners.click();
  assert.deepEqual(selected, [source("store.products")]);
});

test("keeps node kinds distinct and ignores undeclared or malformed edge endpoints", () => {
  const root = makeRoot();
  mount(root, {
    lineage: {
      status: "partial",
      nodes: [mart("same"), source("same"), source("same"), null, { kind: "silver", name: "unused" }],
      edges: [
        input("same", "same"),
        input("unknown", "same"),
        input("same", "unknown"),
        relationship("same", "id", "unknown", "id"),
        relationship("same", null, "same", "id"),
        { kind: "inferred", from: "same", to: "same" },
      ],
    },
  });
  const [lineage] = root.all("section");
  assert.deepEqual(lineage.all("span").map(({ textContent }) => textContent), ["same 마트", "same"]);
  assert.deepEqual(lineage.all("li").map(({ textContent }) => textContent).filter(Boolean), [
    "마트 입력 · 도착 마트 same",
  ]);
  assert.deepEqual(root.all("button"), []);
});

test("shows missing and unavailable states without rendering rejected payloads", () => {
  const root = makeRoot();
  for (const [status, message] of [
    ["missing", "등록된 원천 계보가 없습니다."],
    ["unavailable", "원천 계보를 확인할 수 없습니다."],
    ["unknown", "등록된 원천 계보가 없습니다."],
  ]) {
    mount(root, {
      lineage: { status, nodes: [source("ghost")], edges: [input("ghost", "daily")], reason: "raw error" },
      examples: { status: "missing", reason: "unrecognized_mart_contract", examples: ["ghost"] },
      onSourceSelect: () => assert.fail("Unexpected selection"),
    });
    assert.equal(root.children.length, 1);
    assert.deepEqual(root.all("p").map(({ textContent }) => textContent), [
      message, "등록된 질문 예시가 없습니다.",
    ]);
    assert.deepEqual(root.all("button"), []);
    assert.deepEqual(root.all("li"), []);
  }
  mount(root, { lineage: { status: "partial", nodes: {}, edges: null }, examples: { status: "ok", examples: {} } });
  assert.deepEqual(root.all("p").map(({ textContent }) => textContent), [
    "등록된 원천 계보가 없습니다.", "등록된 질문 예시가 없습니다.",
  ]);
});

test("browser entry point renders pinned questions and markup-like strings as text only", () => {
  const window = {};
  runInNewContext(readFileSync(panePath, "utf8"), { window });
  const root = makeRoot();
  const question = "게시된 데이터 중 가장 최근 UTC 날짜의 이벤트는 몇 건인가요?";
  const markup = '<img src="https://example.invalid/">?';
  window.DBExplorerMartLineagePane.mount(root, {
    lineage: { status: "partial", nodes: [source("<img>")], edges: [] },
    examples: { status: "ok", measures: ["b5_daily_event_count"], examples: [question, markup, {}, " ", null] },
  });
  const [lineage, examples] = root.all("section");
  assert.equal(lineage.all("span")[0].textContent, "<img>");
  assert.deepEqual(examples.all("li").map(({ textContent }) => textContent), [question, markup]);
  for (const tag of ["img", "a", "button", "form"]) assert.deepEqual(examples.all(tag), []);
});

test("bounds DOM work before reading oversized arrays and rejects overlong strings", () => {
  const root = makeRoot();
  const nodes = [mart("daily"), ...Array.from({ length: 127 }, (_, i) => source(`table_${i}`)),
    source("x".repeat(513))];
  const edges = [
    ...Array.from({ length: 127 }, (_, i) => input(`table_${i}`, "daily")),
    ...Array.from({ length: 256 }, (_, i) => relationship("table_0", `ref_${i}`, "table_1", "id")),
    relationship("table_0", "x".repeat(513), "table_1", "id"),
  ];
  const missing = Array(8).fill("bronze_lineage_missing");
  const examples = [...Array.from({ length: 15 }, (_, i) => `Question ${i}?`), "x".repeat(1025)];
  for (const values of [nodes, edges, missing, examples]) {
    Object.defineProperty(values, values.length, { get() { assert.fail("Read beyond the display limit"); } });
  }
  mount(root, {
    lineage: { status: "partial", nodes, edges, missing },
    examples: { status: "ok", examples },
    onSourceSelect() {},
  });
  const [lineage, questions] = root.all("section");
  assert.equal(lineage.all("button").length, 127);
  const [gaps, adjacency] = lineage.children.filter(({ tag }) => tag === "ul");
  assert.equal(gaps.children.length, 1);
  assert.equal(adjacency.all("li").length - adjacency.children.length, 383);
  assert.equal(questions.all("li").length, 15);
});
