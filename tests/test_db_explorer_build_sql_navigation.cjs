const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const test = require("node:test");
const { setImmediate: flush } = require("node:timers/promises");
const { runInNewContext } = require("node:vm");

class Element {
  constructor(tag, document) {
    this.tag = tag;
    this.document = document;
    this.children = [];
    this.attributes = new Map();
    this.dataset = {};
    this.events = new EventTarget();
    this.value = "";
  }

  get id() { return this.attributes.get("id"); }
  get firstElementChild() { return this.children[0]; }
  get lastElementChild() { return this.children.at(-1); }
  get childElementCount() { return this.children.length; }
  get textContent() {
    return (this.text ?? "") + this.children.map((child) => typeof child === "string" ? child : child.textContent).join("");
  }
  set textContent(text) { this.replaceChildren(); this.text = text; }
  setAttribute(name, value) { this.attributes.set(name, value); }
  removeAttribute(name) { this.attributes.delete(name); }
  addEventListener(...args) { this.events.addEventListener(...args); }
  dispatch(type) { this.events.dispatchEvent(new Event(type)); }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.text = ""; this.children = children; }
  focus() { this.document.activeElement = this; }
  reportValidity() { return true; }
  all(predicate) {
    const descendants = this.children.flatMap((child) => child instanceof Element ? child.all(predicate) : []);
    return [...(predicate(this) ? [this] : []), ...descendants];
  }
  querySelectorAll(selector) {
    switch (selector) {
      case "[data-object-id]": return this.all((element) => element.dataset.objectId);
      case "[data-mart-id]": return this.all((element) => element.dataset.martId);
      case '[aria-selected="true"]': return this.all((element) => element.attributes.get("aria-selected") === "true");
      default: assert.fail(`Unexpected selector ${selector}`);
    }
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0]; }
}

const source = { id: "table:37", kind: "table", catalog_kind: "r", schema: "b2", name: "events" };
const decoy = { ...source, id: "table:42", schema: "public" };
const mart = { binding_id: "binding", mart_id: "daily", source_id: "source", source_table: "b2.events" };
const targets = [
  { id: "source", name: "Source", tab: "operational", engine: "postgresql" },
  { id: "decoy", name: "Alternate", tab: "operational", engine: "postgresql" },
  { id: "batch", name: "Batch", tab: "mart", engine: "postgresql" },
];
const sql = "  SELECT count(*) FROM b2.events;\n";
const namespace = (id, name, tables = [], views = []) => ({
  id, name, tables, views, functions: [], procedures: [],
  counts: { tables: tables.length, views: views.length, functions: 0, procedures: 0 },
});
const catalog = (tables = [source], views = []) => ({
  database: "source_db",
  schemas: [namespace("schema:7", "b2", tables, views), namespace("schema:8", "public", [decoy])],
});
const response = (data, status = 200) => ({ ok: status === 200, status, async json() { return data; } });

async function harness({ connection = "source", registered = mart, sources = ["b2.events"], dialect = "postgresql" } = {}) {
  const document = { createElement: (tag) => new Element(tag, document) };
  const root = document.createElement("div");
  const requests = [];
  const clipboard = [];
  const read = {
    "pg.tree": () => response({ data: catalog() }),
    "pg.describe": () => response({ data: source }),
    "pg.preview": () => response({ data: { rows: [{ id: "fixture row" }], masked_columns: [] } }),
    "batch.list": () => response({ data: { status: "ok", marts: [registered] } }),
    "batch.overview": () => response({ data: { status: "ok", mart: registered } }),
    "batch.build_sql": () => response({ data: {
      status: "ok", dialect, refresh_mode: "full", full: {
        status: "ok", sql, sql_sha256: "test-digest",
        summary: { sources, joins: [], conditions: [], group_by: [], measures: [] },
      },
    } }),
  };
  const window = { localStorage: { getItem: () => "expert", setItem() {} } };
  const context = {
    document, window, HTMLElement: Element, Node: Element, EventTarget, Event, CustomEvent,
    AbortController, AbortSignal, performance,
    navigator: { clipboard: { async writeText(text) { clipboard.push(text); } } },
    async fetch(path, options) {
      const body = options.body && JSON.parse(options.body);
      requests.push({ path, body });
      switch (path) {
        case "/api/session": return response({ user: { role: "user", email: "reader@example.test" }, csrf: "test" });
        case "/api/explorer/connections": return response({ connections: targets });
        case "/api/explorer/connect": return response({ status: "connected", id: body.id });
        case "/api/explorer/read": return read[body.op](body);
        default: assert.fail(`Unexpected fetch ${path}`);
      }
    },
  };
  for (const script of ["explorer.js", "operational.js", "marts.js"]) {
    const path = require.resolve(`../db_explorer/web/${script}`);
    runInNewContext(readFileSync(path, "utf8"), context, { filename: path });
  }
  window.DBExplorer.mount(root);
  await flush();

  const byId = (id) => root.all((element) => element.id === id)[0];
  const control = (tab, name) => byId(`explorer-${tab}-${name}`);
  const showTab = (tab) => control(tab, "tab").dispatch("click");
  const button = (label) => control("mart", "panel").all((element) => element.tag === "button" && element.textContent === label)[0];
  function select(tab, target) {
    control(tab, "connection").value = target;
    control(tab, "connection").dispatch("change");
  }
  async function connect(tab, target) {
    select(tab, target);
    control(tab, "username").value = "fixture-user";
    control(tab, "password").value = "fixture-password";
    control(tab, "panel").all((element) => element.tag === "form")[0].dispatch("submit");
    await flush();
  }

  if (connection) await connect("operational", connection);
  showTab("mart");
  await connect("mart", "batch");
  root.all((element) => element.dataset.martId)[0].dispatch("click");
  await flush();
  button("생성 SQL").dispatch("click");
  await flush();
  return {
    root, control, button, read, clipboard, document, select,
    martActive: () => control("mart", "tab").attributes.get("aria-selected") === "true",
    sourceReads: () => requests.filter(({ body }) => body?.op?.startsWith("pg.")).slice(connection ? 1 : 0)
      .map(({ body }) => body),
    connects: () => requests.filter(({ path }) => path === "/api/explorer/connect").map(({ body }) => body.id),
  };
}

test("opens the exact admitted object on the connected operating target and preserves SQL bytes", async () => {
  const app = await harness({ sources: ["b2.events", "public.events", "events", '"b2"."events"'] });
  assert.deepEqual(app.sourceReads(), []);
  for (const label of ["public.events", "events", '"b2"."events"']) assert.equal(app.button(label), undefined);
  assert.match(app.root.textContent, /등록된 운영 원본 테이블과 일치하지 않습니다/);
  assert.equal(app.root.all((element) => element.tag === "code")[0].textContent, sql);
  app.button("전체 생성 SQL 복사").dispatch("click");
  app.button("b2.events").dispatch("click");
  await flush();

  assert.deepEqual(app.clipboard, [sql]);
  assert.deepEqual(app.connects(), ["source", "batch"]);
  assert.equal(app.martActive(), false);
  assert.deepEqual(app.sourceReads(), [
    { id: "source", op: "pg.tree", args: {} },
    { id: "source", op: "pg.preview", args: { object_id: "table:37", limit: 1 } },
    { id: "source", op: "pg.describe", args: { object_id: "table:37" } },
    { id: "source", op: "pg.describe", args: { object_id: "table:37" } },
  ]);
  assert.equal(app.root.all((element) => element.dataset.objectId === "table:37")[0].attributes.get("aria-current"), "true");
  assert.equal(app.document.activeElement.textContent, "b2.events");
  assert.doesNotMatch(app.root.textContent, /fixture row/);
});

test("requires the exact registered source ID and a connected PostgreSQL target", async () => {
  for (const [options, reason] of [
    [{ connection: null }, /등록된 운영 DB에 연결한 뒤/],
    [{ connection: "decoy" }, /등록된 운영 DB에 연결한 뒤/],
    [{ registered: { ...mart, source_id: "Source" } }, /일치하는 등록된 운영 DB가 없습니다/],
    [{ dialect: "sqlite" }, /등록된 운영 원본 테이블과 일치하지 않습니다/],
  ]) {
    const app = await harness(options);
    assert.equal(app.button("b2.events"), undefined);
    assert.match(app.root.textContent, reason);
    assert.equal(app.martActive(), true);
    assert.deepEqual(app.sourceReads(), []);
    assert.deepEqual(app.connects(), [options.connection === undefined ? "source" : options.connection, "batch"].filter(Boolean));
  }
});

test("keeps ambiguous, missing, and wrong-kind catalog identities closed", async () => {
  for (const [tree, reason] of [
    [catalog([source, { ...source, id: "table:38" }]), /운영 카탈로그 개체가 여러 개입니다/],
    [catalog([]), /등록된 원본 테이블을 찾을 수 없습니다/],
    [catalog([], [{ ...source, id: "view:38", kind: "view", catalog_kind: "v" }]), /등록된 원본 테이블을 찾을 수 없습니다/],
  ]) {
    const app = await harness();
    app.read["pg.tree"] = () => response({ data: tree });
    app.button("b2.events").dispatch("click");
    await flush();
    assert.equal(app.martActive(), true);
    assert.match(app.root.textContent, reason);
    assert.deepEqual(app.sourceReads().map(({ op }) => op), ["pg.tree"]);
  }
});

test("keeps masked, unverifiable, changed, and expired sources closed", async () => {
  for (const [op, reply, reason] of [
    ["pg.preview", response({ data: { rows: [{ secret: "fixture marker" }], masked_columns: ["secret"] } }), /가림이 적용된 원본 테이블/],
    ["pg.preview", response({ data: { rows: [] } }), /가림 정책을 확인할 수 없습니다/],
    ["pg.preview", response({ error: "preview_unavailable" }, 409), /가림 정책을 확인할 수 없습니다/],
    ["pg.describe", response({ data: { ...source, name: "renamed" } }), /등록된 원본 테이블을 찾을 수 없습니다/],
    ["pg.tree", response({ error: "connection_required" }, 409), /DB에 다시 연결해 주세요/],
  ]) {
    const app = await harness();
    app.read[op] = () => reply;
    app.button("b2.events").dispatch("click");
    await flush();
    assert.equal(app.martActive(), true);
    assert.match(app.root.textContent, reason);
    assert.doesNotMatch(app.root.textContent, /fixture marker/);
    assert.equal(app.root.all((element) => element.id === "operational-object-panel").length, 0);
    assert.deepEqual(app.connects(), ["source", "batch"]);
  }
});

test("a target change while resolving the source discards the result", async () => {
  const app = await harness();
  let finish;
  app.read["pg.preview"] = () => new Promise((resolve) => { finish = resolve; });
  app.button("b2.events").dispatch("click");
  await flush();
  app.select("operational", "decoy");
  finish(response({ data: { rows: [], masked_columns: [] } }));
  await flush();
  assert.equal(app.martActive(), true);
  assert.match(app.root.textContent, /등록된 운영 DB에 연결한 뒤/);
  assert.deepEqual(app.connects(), ["source", "batch"]);
});
