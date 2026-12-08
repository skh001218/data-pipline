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
  set id(value) { this.setAttribute("id", value); }
  get parentNode() { return this.parent; }
  contains(node) { return this === node || this.children.some((child) => child.contains(node)); }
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
  querySelectorAll(selector) {
    const patterns = selector.split(", ");
    const matches = this.children.filter((child) => patterns.some((part) => part.startsWith("[")
      ? Object.hasOwn(child.attributes, part.slice(1, -1)) : child.tag === part));
    return matches.concat(this.children.flatMap((child) => child.querySelectorAll(selector)));
  }
  find(predicate) {
    if (predicate(this)) return this;
    for (const child of this.children) {
      const match = child.find(predicate);
      if (match) return match;
    }
  }
}

async function harness({ user = alice, csrf = "csrf-alice", values = new Map(), mode = "expert",
  owned = false, ownedList = owned } = {}) {
  const document = {
    createElement: (tag) => new Element(tag, document),
    createDocumentFragment: () => new Element("fragment", document),
  };
  const page = document.createElement("body");
  for (const [markup, tag, id] of index.matchAll(/<(\w+)\b[^>]*\bid="([^"]+)"[^>]*>/g)) {
    const element = document.createElement(tag);
    element.setAttribute("id", id);
    element.hidden = /\shidden\b/.test(markup);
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
  const panes = [];
  const destination = { name: "Generic mart", host: "mart.fixture.test", port: 5432,
    database: "warehouse", tab: "mart", tls: "verify-full", address: "192.0.2.5", engine: "postgresql" };
  const server = {
    user, csrf,
    saved: [{ id: "country", name: "Country", tab: "mart", engine: "postgresql", saved: true, catalog: "mart" }],
    connect: ({ id }) => connected(id),
    query: () => result("result value"),
  };
  async function fetch(path, options) {
    requests.push({ path, options });
    switch (path) {
      case "/api/session":
        return response({ configured: true, user: server.user, csrf: server.csrf, ...(owned && { userConnections: true }) });
      case "/api/explorer/connections":
        if (ownedList) return response({ userConnections: true, connections: server.saved, allowedDestinations: [destination] });
        return response({ connections: [
          { id: "batch", name: "Batch", tab: "mart", engine: "postgresql", queryAvailable: true },
          { id: "realtime", name: "Realtime", tab: "mart", engine: "clickhouse" },
          { id: "source", name: "Source", tab: "operational", engine: "postgresql" },
        ] });
      case "/api/explorer/connect":
        return server.connect(JSON.parse(options.body));
      case "/api/explorer/resolve":
        return response({ resolutionId: "fixture-resolution", address: destination.address });
      case "/api/explorer/register":
        server.saved.push({ id: "generic", name: destination.name, engine: "postgresql", tab: "mart",
          saved: true, catalog: "postgres" });
        return response({ status: "connected", id: "generic", tls: "verify-full", warnings: ["public_temp_inherited"] });
      case "/api/explorer/query":
        return server.query();
      case "/api/admin/users": return response({ users: [] });
      case "/api/admin/events": return response({ events: [] });
      case "/api/admin/connections": return response({ connections: [] });
      case "/api/admin/sources": return response({ sources: [] });
      case "/api/auth/logout":
        server.user = null;
        server.csrf = "csrf-after-logout";
        return response({ status: "ok" });
      default:
        assert.fail(`Unexpected request to ${path}`);
    }
  }
  const context = { window, document, HTMLElement: Element, AbortController, EventTarget, fetch, Headers };
  for (const name of scripts) {
    if (["operational.js", "marts.js"].includes(name)) {
      if (ownedList) {
        const kind = name === "operational.js" ? "operational" : "mart";
        window.DBExplorer.registerPanes(kind, { tree: ({ connection }) => panes.push([kind, connection.id]) });
      }
      continue;
    }
    runInNewContext(asset(name), context, { filename: name });
    if (name === "source_wizard.js") window.DBExplorerSourceWizard = context.DBExplorerSourceWizard;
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
    if (!control("username", tab).disabled) {
      control("username", tab).value = "fixture_reader";
      control("password", tab).value = "fixture_password";
    }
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
  return { server, requests, queryRequests, values, useTab, select, connect, editor, queryPane, run, root, byId, panes,
    control };
}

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

test("the viewer lists, pins, registers and reconnects saved PostgreSQL connections without storing secrets", async () => {
  const app = await harness({ ownedList: true });
  app.useTab("mart");
  assert.equal(app.control("add").hidden, false);
  assert.equal(app.control("add", "operational").disabled, true);
  assert.equal(app.control("username").disabled, true);
  app.control("add").dispatch("click");

  const wizard = app.control("wizard");
  const field = (label) => wizard.find((node) => node.attributes["aria-label"] === label);
  const button = (label) => wizard.find((node) => node.tag === "button" && node.textContent === label);
  const submit = async () => {
    wizard.find((node) => node.tag === "form").dispatch("submit");
    await flush();
  };
  field("허용된 접속 대상").value = "0";
  field("허용된 접속 대상").dispatch("change");
  await submit();
  assert.ok(wizard.find((node) => node.textContent === "확정할 IP 주소 192.0.2.5"));
  assert.equal(field("비밀번호"), undefined);
  const resolve = app.requests.find(({ path }) => path === "/api/explorer/resolve");
  assert.deepEqual(JSON.parse(resolve.options.body), {
    name: "Generic mart", host: "mart.fixture.test", port: 5432, database: "warehouse",
    tls: "verify-full", engine: "postgresql", tab: "mart",
  });
  assert.equal(app.requests.some(({ path }) => path === "/api/explorer/register"), false);
  button("이 주소로 계속").dispatch("click");
  const username = field("사용자 이름");
  const password = field("비밀번호");
  username.value = "fixture-owner";
  password.value = "fixture-owned-password";
  await submit();
  assert.equal(username.value, "");
  assert.equal(password.value, "");
  assert.equal(wizard.children.length, 0);

  const register = app.requests.find(({ path }) => path === "/api/explorer/register");
  assert.equal(register.options.headers["X-CSRF-Token"], "csrf-alice");
  assert.deepEqual(JSON.parse(register.options.body), {
    resolutionId: "fixture-resolution", username: "fixture-owner", password: "fixture-owned-password", caPem: null,
  });
  assert.equal(app.requests.at(-1).path, "/api/explorer/connections");
  assert.equal(app.control("connection").value, "generic");
  assert.deepEqual(app.panes, [["operational", "generic"]]);
  assert.ok(app.root.find((node) => node.textContent.includes("PUBLIC에서 TEMP")));

  app.server.connect = ({ id }) => connected(id, false);
  await app.connect("generic");
  await app.connect("country");
  assert.deepEqual(app.panes.slice(-2), [["operational", "generic"], ["mart", "country"]]);
  assert.deepEqual(app.requests.filter(({ path }) => path === "/api/explorer/connect")
    .map(({ options }) => JSON.parse(options.body)), [{ id: "generic" }, { id: "country" }]);
  for (const request of app.requests.filter((item) => item !== register)) {
    assert.doesNotMatch(request.options.body || "", /fixture-owner|fixture-owned-password|fixture-resolution/);
  }
  assert.equal(app.values.size, 0);
});

test("owned administrators see enrollment and login history without requests to legacy DB endpoints", async () => {
  const admin = { role: "admin", email: "admin@fixture.test" };
  assert.match(index, /<details id="admin-source-panel" hidden>/);
  assert.match(index, /<div id="admin-connections-panel" hidden>/);
  const app = await harness({ user: admin, owned: true });
  const source = app.byId("admin-source-panel");
  assert.equal(source.hidden, true);
  assert.equal(app.byId("admin-connections-panel").hidden, true);
  assert.equal(app.byId("admin-action-enable").disabled, true);
  assert.equal(app.byId("admin-action-suspend").disabled, true);
  source.open = true;
  source.dispatch("toggle");
  app.byId("admin-action").value = "suspend";
  app.byId("admin-form").dispatch("submit");
  await flush();
  assert.deepEqual(app.requests.map(({ path }) => path), ["/api/session", "/api/admin/users", "/api/admin/events"]);

  const legacy = await harness({ user: admin });
  const legacySource = legacy.byId("admin-source-panel");
  assert.equal(legacySource.hidden, false);
  assert.equal(legacy.byId("admin-connections-panel").hidden, false);
  legacySource.open = true;
  legacySource.dispatch("toggle");
  await flush();
  assert.deepEqual(legacy.requests.map(({ path }) => path),
    ["/api/session", "/api/admin/users", "/api/admin/events", "/api/admin/connections", "/api/admin/sources"]);
});
