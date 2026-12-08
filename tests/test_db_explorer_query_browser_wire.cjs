const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const test = require("node:test");
const { runInNewContext } = require("node:vm");
const { setImmediate: flush } = require("node:timers/promises");

const asset = (name) => readFileSync(require.resolve(`../db_explorer/web/${name}`), "utf8");
const index = asset("index.html");
const scripts = [...index.matchAll(/<script src="\/assets\/([^"]+)" defer><\/script>/g)].map(
  ([, name]) => name,
);
const alice = { email: "alice@fixture.test", role: "user" };
const bob = { email: "bob@fixture.test", role: "user" };
const response = (data, status = 200) => ({ status, ok: status < 300, async json() { return data; } });
const connected = (id, queryAvailable = true) => response({ id, status: "connected", queryAvailable });
const result = (value) => response({ data: {
  status: "success", columns: ["value"], rows: [[value]], elapsedMs: 4,
} });

class Element {
  constructor(tag, document) {
    this.tag = tag;
    this.ownerDocument = document;
    this.attributes = {};
    this.children = [];
    this.listeners = new Map();
    this.value = "";
    this.textContent = "";
    this.hidden = false;
  }

  get id() { return this.attributes.id; }
  setAttribute(name, value) {
    this.attributes[name] = value;
    if (name === "hidden") this.hidden = true;
  }
  removeAttribute(name) { delete this.attributes[name]; }
  addEventListener(type, handle, { signal } = {}) {
    this.listeners.set(type, { handle, signal });
  }
  dispatch(type) {
    const listener = this.listeners.get(type);
    if (listener && !listener.signal?.aborted) {
      return listener.handle({ preventDefault() {} });
    }
  }
  append(...children) {
    for (const child of children) child.parent = this;
    this.children.push(...children);
  }
  replaceChildren(...children) {
    for (const child of this.children) child.parent = undefined;
    this.children = [];
    this.append(...children);
  }
  remove() {
    const parent = this.parent;
    if (parent) parent.replaceChildren(...parent.children.filter((child) => child !== this));
  }
  focus() { this.ownerDocument.activeElement = this; }
  reportValidity() { return true; }
  reset() {}
  find(predicate) {
    if (predicate(this)) return this;
    for (const child of this.children) {
      const match = child.find(predicate);
      if (match) return match;
    }
  }
}

async function harness({ user = alice, csrf = "csrf-alice", values = new Map(), mode = "expert", connections } = {}) {
  const document = { createElement: (tag) => new Element(tag, document) };
  const page = document.createElement("body");
  for (const [, tag, id] of index.matchAll(/<(\w+)\b[^>]*\bid="([^"]+)"/g)) {
    const element = document.createElement(tag);
    element.setAttribute("id", id);
    page.append(element);
  }
  document.getElementById = (id) => page.find((node) => node.id === id);
  const root = document.getElementById("explorer-root");
  const window = {
    clearInterval,
    localStorage: {
      // These tests inspect query history independently of the mode preference.
      getItem: (key) => key === "db-explorer:mode" ? mode : values.get(key) ?? null,
      setItem: (key, data) => values.set(key, data),
      removeItem: (key) => values.delete(key),
    },
  };
  const requests = [];
  const server = {
    user, csrf,
    connections: connections ?? (() => ({ connections: [
      { id: "batch", name: "Batch", tab: "mart", engine: "postgresql", queryAvailable: true },
      { id: "realtime", name: "Realtime", tab: "mart", engine: "clickhouse" },
      { id: "source", name: "Source", tab: "operational", engine: "postgresql" },
    ] })),
    connect: ({ id }) => connected(id),
    query: () => result("result value"),
  };
  async function fetch(path, options) {
    requests.push({ path, options });
    switch (path) {
      case "/api/session":
        return response({ configured: true, user: server.user, csrf: server.csrf });
      case "/api/explorer/connections":
        return response(server.connections());
      case "/api/explorer/connect":
        return server.connect(JSON.parse(options.body));
      case "/api/explorer/query":
        return server.query();
      case "/api/auth/logout":
        server.user = null;
        server.csrf = "csrf-after-logout";
        return response({ status: "ok" });
      default:
        assert.fail(`Unexpected request to ${path}`);
    }
  }
  const context = { window, document, HTMLElement: Element, AbortController, EventTarget, fetch };
  for (const name of scripts) {
    if (["operational.js", "marts.js"].includes(name)) continue;
    runInNewContext(asset(name), context, { filename: name });
  }
  await flush();

  const byId = document.getElementById;
  const useTab = (tab) => byId(`explorer-${tab}-tab`).dispatch("click");
  function control(name, tab = "mart") { return byId(`explorer-${tab}-${name}`); }
  function select(id, tab = "mart") {
    const picker = control("connection", tab);
    picker.value = id;
    picker.dispatch("change");
  }
  async function connect(id, tab = "mart") {
    if (control("connection", tab).value !== id) select(id, tab);
    control("username", tab).value = "fixture_reader";
    control("password", tab).value = "fixture_password";
    control("panel", tab).find((node) => node.tag === "form").dispatch("submit");
    await flush();
  }
  const editor = () => root.find((node) => node.tag === "textarea");
  const queryPane = () => root.find((node) => node.attributes.class === "query-pane");
  const run = (sql) => {
    editor().value = sql;
    return queryPane().find((node) => node.tag === "form").dispatch("submit");
  };
  const queryRequests = () => requests.filter(({ path }) => path === "/api/explorer/query");
  return { server, requests, queryRequests, values, useTab, select, connect, editor, queryPane, run, root, byId };
}

test("explains the empty operating scope, preserves the mart choice, and reloads after activation", async () => {
  const mart = { id: "batch", name: "Batch", tab: "mart", engine: "postgresql" };
  const source = { id: "source", name: "Source", tab: "operational", engine: "postgresql" };
  const app = await harness({ connections: () => ({ connections: [mart], operationalStatus: "no_active_source" }) });
  const panel = app.byId("explorer-operational-panel");
  const picker = app.byId("explorer-operational-connection");
  const notice = () => panel.find((node) => node.textContent.includes("첫 적재가 완료됐는지"));
  const reload = panel.find((node) => node.textContent === "연결 목록 다시 불러오기");
  assert.ok(notice());
  assert.equal(reload.hidden, false);
  assert.deepEqual(picker.children.map((option) => option.attributes.value), [""]);
  assert.ok(app.byId("explorer-mart-connection").children.some((option) => option.attributes.value === "batch"));
  assert.equal(app.byId("explorer-mart-panel").find((node) => node.textContent.includes("첫 적재가 완료됐는지")), undefined);
  app.server.connections = () => ({ connections: [mart, source] });
  reload.dispatch("click");
  await flush();
  assert.equal(notice(), undefined);
  assert.equal(reload.hidden, true);
  assert.ok(picker.children.some((option) => option.attributes.value === "source"));
});

test("loads the standalone query assets before the explorer uses them", () => {
  assert.ok(scripts.indexOf("query_history.js") >= 0);
  assert.ok(scripts.indexOf("query_history.js") < scripts.indexOf("query_pane.js"));
  assert.ok(scripts.indexOf("query_pane.js") < scripts.indexOf("explorer.js"));
  assert.match(index, /<link rel="stylesheet" href="\/assets\/query_pane.css">/);
});

test("simple mode does not mount a query editor even on an enabled target", async () => {
  const app = await harness({ mode: null });
  app.useTab("mart");
  await app.connect("batch");
  assert.equal(app.editor(), undefined);
  assert.deepEqual(app.queryRequests(), []);
});

test("requires a completed, matching connect response with literal query availability", async () => {
  const app = await harness();
  app.useTab("mart");
  assert.equal(app.editor(), undefined);
  for (const reply of [
    response({ id: "batch", status: "connected" }),
    connected("batch", false),
    connected("batch", "true"),
    connected("batch", 1),
    connected("realtime"),
    response({ id: "batch", status: "pending", queryAvailable: true }),
    response({ id: "batch", status: "connected", queryAvailable: true }, 503),
  ]) {
    app.server.connect = () => reply;
    await app.connect("batch");
    assert.equal(app.editor(), undefined);
  }

  let complete;
  app.server.connect = () => new Promise((resolve) => { complete = resolve; });
  await app.connect("batch");
  assert.equal(app.editor(), undefined);
  assert.equal(app.queryRequests().length, 0);
  complete(connected("batch"));
  await flush();
  assert.equal(app.editor().value, "");
  assert.equal(app.queryRequests().length, 0);

  app.editor().value = "unsent before reconnect";
  app.server.connect = () => response({ error: "connection_failed" }, 503);
  await app.connect("batch");
  assert.equal(app.editor(), undefined);
  assert.equal(app.queryRequests().length, 0);
});

test("POSTs the original SQL to the fixed URL with session CSRF and renders the unwrapped result", async () => {
  const app = await harness();
  app.useTab("mart");
  await app.connect("batch");
  const sql = " \nSELECT '한글 & + % ? #';\n ";
  await app.run(sql);

  const [request] = app.queryRequests();
  assert.equal(app.queryRequests().length, 1);
  assert.equal(request.path, "/api/explorer/query");
  assert.equal(request.options.method, "POST");
  assert.equal(request.options.credentials, "same-origin");
  assert.equal(request.options.cache, "no-store");
  assert.equal(request.options.redirect, "error");
  assert.equal(request.options.headers["X-CSRF-Token"], "csrf-alice");
  assert.equal(request.options.headers["Content-Type"], "application/json");
  assert.deepEqual(JSON.parse(request.options.body), { id: "batch", sql });
  assert.equal(app.queryPane().find((node) => node.tag === "td").textContent, "result value");
  assert.equal(app.queryPane().find((node) => node.tag === "pre").textContent, sql);
  assert.match([...app.values.keys()][0], /alice@fixture\.test$/);
  assert.doesNotMatch([...app.values.values()][0], /result value|csrf-alice|fixture_password/);
});

test("switching targets clears the editor, aborts its request, and ignores late results", async () => {
  const app = await harness();
  app.useTab("mart");
  await app.connect("batch");
  let complete;
  app.server.query = () => new Promise((resolve) => { complete = resolve; });
  const pending = app.run("SELECT 'old target'");
  await flush();
  const staleEditor = app.editor();
  const staleForm = app.queryPane().find((node) => node.tag === "form");

  app.select("realtime");
  assert.equal(app.editor(), undefined);
  assert.equal(staleEditor.value, "");
  assert.equal(app.queryRequests()[0].options.signal.aborted, true);
  app.select("batch");
  assert.equal(app.editor(), undefined);
  await staleForm.dispatch("submit");
  assert.equal(app.queryRequests().length, 1);

  await app.connect("realtime");
  complete(result("late result"));
  await pending;
  assert.equal(app.editor().value, "");
  assert.equal(app.queryPane().find((node) => node.tag === "td"), undefined);
  assert.equal(app.values.size, 0);
  app.server.query = () => result("new target");
  await app.run("SELECT 2");
  assert.equal(JSON.parse(app.queryRequests()[1].options.body).id, "realtime");
});

test("switching tabs clears the inactive editor and a lost lease requires reconnecting", async () => {
  const app = await harness();
  app.useTab("mart");
  await app.connect("batch");
  app.editor().value = "unsent SQL";
  app.useTab("operational");
  assert.equal(app.editor(), undefined);
  app.useTab("mart");
  assert.equal(app.editor().value, "");
  app.server.query = () => response({ error: "connection_required" }, 409);
  await app.run("SELECT 1");
  assert.equal(app.editor(), undefined);
  assert.equal(app.queryRequests().length, 1);
  await app.connect("batch");
  assert.equal(app.editor().value, "");
});

test("revoked and replaced sessions discard the workspace without sending SQL", async () => {
  for (const update of [{ user: null }, { user: bob }, { csrf: "new-csrf-same-account" }]) {
    const app = await harness();
    app.useTab("mart");
    await app.connect("batch");
    const staleEditor = app.editor();
    Object.assign(app.server, update);
    await app.run("SELECT 'previous session'");
    assert.equal(app.queryRequests().length, 0);
    assert.equal(app.root.children.length, 0);
    assert.equal(staleEditor.value, "");
    assert.equal(app.values.size, 0);
  }
});

test("revocation during a query and logout tear down the pane without recording late results", async () => {
  const app = await harness();
  app.useTab("mart");
  await app.connect("batch");
  app.server.query = () => response({ error: "forbidden" }, 403);
  await app.run("SELECT 'revoked'");
  assert.equal(app.root.children.length, 0);
  assert.equal(app.values.size, 0);

  const reader = await harness();
  reader.useTab("mart");
  await reader.connect("batch");
  await reader.run("SELECT 'alice history'");
  let complete;
  reader.server.query = () => new Promise((resolve) => { complete = resolve; });
  const pending = reader.run("SELECT 'pending at logout'");
  await flush();
  reader.byId("logout").dispatch("click");
  await flush();
  assert.equal(reader.root.children.length, 0);
  assert.equal(reader.queryRequests().at(-1).options.signal.aborted, true);
  complete(result("late logout result"));
  await pending;
  assert.doesNotMatch([...reader.values.values()][0], /pending at logout|late logout result/);

  const newReader = await harness({ user: bob, csrf: "csrf-bob", values: reader.values });
  newReader.useTab("mart");
  await newReader.connect("batch");
  assert.equal(newReader.editor().value, "");
  assert.equal(newReader.queryPane().find((node) => node.tag === "ol").children.length, 0);
  assert.equal(newReader.requests.some(({ path }) => path === "/api/auth/request"), false);
});
