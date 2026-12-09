const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const test = require("node:test");
const { runInNewContext } = require("node:vm");

const panePath = require.resolve("../db_explorer/web/slack_users.js");
const { mount } = require(panePath);
const endpoint = "/api/slack-users";
const emailEndpoint = "/api/slack-email-users";
const id = "U01234567";
const coworker = "W01234567";
const user = { role: "user", email: "reader@example.test" };
const empty = { users: [], changes: [], usage: [] };
const fixtureErrors = [];

test.after(() => assert.deepEqual(fixtureErrors, []));

class Element {
  constructor(tag, document) {
    this.tag = tag;
    this.ownerDocument = document;
    this.children = [];
    this.attributes = {};
    this.listeners = {};
    this.textContent = "";
    this.value = "";
  }

  set innerHTML(value) { assert.fail(`Unexpected HTML insertion: ${value}`); }
  setAttribute(name, value) { this.attributes[name] = value; }
  addEventListener(type, listener, { signal } = {}) { this.listeners[type] = { listener, signal }; }
  append(...nodes) {
    for (const node of nodes) {
      assert.ok(node instanceof Element);
      node.parentNode = this;
      this.children.push(node);
    }
  }
  replaceChildren(...nodes) {
    for (const child of this.children) child.parentNode = null;
    this.children = [];
    this.append(...nodes);
  }
  remove() {
    this.parentNode.children = this.parentNode.children.filter((child) => child !== this);
    this.parentNode = null;
  }
  all(tag) {
    return [...(!tag || this.tag === tag ? [this] : []), ...this.children.flatMap((child) => child.all(tag))];
  }
  get text() { return [this.textContent, ...this.children.map((child) => child.text)].join(" "); }
  fire(type) {
    const event = this.listeners[type];
    assert.ok(event, `${this.tag} has a ${type} listener`);
    if (event.signal?.aborted || (type === "click" && this.disabled)) return;
    let prevented = false;
    const result = event.listener({ preventDefault() { prevented = true; } });
    if (type === "submit") assert.equal(prevented, true);
    return result;
  }
}

function makeRoot() {
  const document = {
    createElement: (tag) => new Element(tag, document), defaultView: { HTMLElement: Element },
  };
  return document.createElement("div");
}

function makeController(routes) {
  const calls = [];
  const fakeFetch = async (path, options) => {
    const payload = options.body && JSON.parse(options.body);
    calls.push({ path, method: options.method, payload });
    const response = routes.shift();
    try {
      assert.equal(options.credentials, "same-origin");
      assert.equal(options.redirect, "error");
      assert.equal(options.headers?.["X-CSRF-Token"], payload ? "fixture-csrf" : undefined);
      assert.ok(options.signal instanceof AbortSignal);
      assert.ok(response, `Unexpected ${options.method} ${path}`);
      assert.equal(path, response.path);
      assert.deepEqual(payload, response.payload);
    } catch (error) {
      fixtureErrors.push(error);
      throw error;
    }
    const data = await response.data;
    return { ok: !response.status || response.status < 400, status: response.status, json: async () => data };
  };
  return {
    calls,
    async request(path, signal, { body } = {}) {
      const options = { credentials: "same-origin", redirect: "error", signal, method: "GET" };
      if (body !== undefined) {
        options.method = "POST";
        options.body = body;
        options.headers = { "Content-Type": "application/json", "X-CSRF-Token": "fixture-csrf" };
      }
      const response = await fakeFetch(path, options);
      const data = await response.json();
      if (!response.ok) throw Object.assign(new Error("untrusted error text"), { code: data.error, status: response.status });
      return data;
    },
  };
}

const list = (data = empty, status) => ({ path: endpoint, data, status });
const lookup = (user_id, data, status) => ({ path: `${endpoint}/lookup`, payload: { user_id }, data, status });
const change = (action, permission, data = { changed: true }, status) => ({
  path: endpoint, payload: { user_id: id, action, ...(permission === undefined ? {} : { permission }) }, data, status,
});
const emailList = (data = { users: [] }, status) => ({ path: emailEndpoint, data, status });
const emailChange = (action, email, data = { status: "ok" }, status) => ({
  path: emailEndpoint, payload: { action, email }, data, status,
});

function findButton(root, label) {
  const match = root.all("button").find((node) => (node.attributes["aria-label"] ?? node.textContent) === label);
  assert.ok(match, `Expected button ${label}`);
  return match;
}

function enter(root, value) {
  const [input] = root.all("input");
  input.value = value;
  input.fire("input");
}

function setup(routes, options = {}) {
  const root = makeRoot();
  const { calls, request } = makeController(routes);
  const pane = mount(root, { user, request, ...options });
  return { root, calls, pane };
}

function registeredRow(permission = "query", status = "active") {
  return {
    user_id: id, display_name: "<b>팀원</b>", permission, status, registered_at: 1_700_000_000,
    registered_by: user.email, changed_by: "coworker@example.test", last_used_at: 1_700_000_100,
  };
}

test("exports the browser mount hook and excludes missing, admin, and aborted sessions", () => {
  const window = {};
  runInNewContext(readFileSync(panePath, "utf8"), { window });
  const request = () => assert.fail("Unauthorized mount requested data");
  const root = makeRoot();
  for (const options of [{}, { user: { role: "admin" } }, { user, signal: AbortSignal.abort() }]) {
    for (const slackEmailRegistry of [false, true]) {
      assert.equal(window.DBExplorerSlackUsers.mount(root, { request, slackEmailRegistry, ...options }), undefined);
      assert.deepEqual(root.children, []);
    }
  }
});

test("validates the ID, confirms the returned display name, and registers with the selected permission", async () => {
  const routes = [list(), lookup(id, { user: { user_id: id, display_name: "<b>팀원</b>" } }),
    change("register", "query_create"), list({ ...empty, users: [registeredRow("query_create")] })];
  const { root, calls, pane } = setup(routes, { slackEmailRegistry: false });
  await pane.ready;
  assert.match(root.text, /멤버 ID 복사/);
  assert.match(root.text, /등록된 Slack 사용자가 없습니다/);
  const [form] = root.all("form");
  const register = findButton(root, "등록");
  enter(root, "U123");
  await form.fire("submit");
  assert.match(root.text, /Slack 사용자 ID 형식/);
  assert.equal(register.disabled, true);
  assert.equal(calls.length, 1);

  enter(root, ` ${id} `);
  await form.fire("submit");
  assert.match(root.text, /<b>팀원<\/b> \(U01234567\)/);
  assert.equal(root.all("b").length, 0);
  assert.equal(register.disabled, false);
  root.all("select")[0].value = "query_create";
  await register.fire("click");
  assert.equal(root.all("input")[0].value, "");
  assert.equal(register.disabled, true);
  assert.match(root.text, /U01234567 등록 완료/);
  assert.match(root.text, /coworker@example.test/);
  assert.match(root.text, /2023-11-14 22:15:00 UTC/);
  assert.deepEqual(routes, []);
});

test("editing an ID invalidates pending and verified results, and rejected lookups never enable registration", async () => {
  let finishLookup;
  const pending = new Promise((resolve) => { finishLookup = resolve; });
  const routes = [list(), lookup(id, pending),
    lookup(coworker, { error: "unverified_user", detail: "private detail" }, 422),
    lookup(id, { user: { user_id: coworker, display_name: "wrong identity" } }),
    lookup(id, { user: { user_id: id, display_name: "팀원" } })];
  const { root, pane } = setup(routes);
  await pane.ready;
  const [form] = root.all("form");
  const register = findButton(root, "등록");
  enter(root, id);
  const first = form.fire("submit");
  enter(root, coworker);
  finishLookup({ user: { user_id: id, display_name: "stale identity" } });
  await first;
  assert.doesNotMatch(root.text, /stale identity/);
  assert.equal(register.disabled, true);
  await form.fire("submit");
  assert.match(root.text, /같은 워크스페이스의 실제 사용자/);
  assert.doesNotMatch(root.text, /private detail|untrusted error text/);
  assert.equal(register.disabled, true);
  enter(root, id);
  await form.fire("submit");
  assert.doesNotMatch(root.text, /wrong identity/);
  assert.equal(register.disabled, true);
  await form.fire("submit");
  assert.equal(register.disabled, false);
  enter(root, coworker);
  assert.equal(register.disabled, true);
  assert.deepEqual(routes, []);
});

test("refreshes the company list after each management action and renders projected audit metadata", async () => {
  const shared = {
    users: [registeredRow()],
    changes: [{ time: 1_700_000_000, actor: "coworker@example.test", user_id: id,
      action: "change", previous_permission: "query", permission: "query_create", detail: "private audit" }],
    usage: [
      { time: 1_700_000_001, user_id: id, channel_id: "C01234567", kind: "query",
        result: "processed", reason: null, request_text: "private question", result_values: "private result" },
      { time: 1_700_000_002, user_id: coworker, channel_id: "C01234567", kind: "approval",
        result: "denied", reason: "permission_denied", prompt: "private prompt", values: "private values" },
    ],
  };
  const routes = [list(shared), change("change", "query_create"), list({ ...shared, users: [registeredRow("query_create")] }),
    change("suspend"), list({ ...shared, users: [registeredRow("query_create", "suspended")] }),
    change("resume"), list({ ...shared, users: [registeredRow("query_create")] }), change("delete"), list({ ...shared, users: [] })];
  let confirmed = false;
  const { root, calls, pane } = setup(routes, { confirmDelete: (userId) => {
    assert.equal(userId, id);
    return confirmed;
  } });
  await pane.ready;
  const [users, changes, usage] = root.all("table");
  assert.match(users.text, /reader@example.test/);
  assert.match(changes.text, /coworker@example.test.*권한 변경.*조회.*조회 \+ 마트 만들기/);
  assert.match(usage.text, /C01234567.*조회.*처리.*승인 버튼.*거부.*권한 없음/);
  assert.doesNotMatch(root.text, /private/);

  const choose = root.all("select")[1];
  const changeButton = findButton(root, `${id} 권한 변경`);
  assert.equal(changeButton.disabled, true);
  choose.value = "query_create";
  choose.fire("change");
  await changeButton.fire("click");
  await findButton(root, `${id} 중지`).fire("click");
  assert.match(root.all("table")[0].all("tbody")[0].text, /중지/);
  await findButton(root, `${id} 다시 사용`).fire("click");
  await findButton(root, `${id} 삭제`).fire("click");
  assert.equal(calls.length, 7);
  confirmed = true;
  await findButton(root, `${id} 삭제`).fire("click");
  assert.match(root.text, /등록된 Slack 사용자가 없습니다/);
  assert.match(root.text, /권한 없음/);
  assert.deepEqual(routes, []);
});

test("session rejection clears all data and disables requests", async () => {
  const routes = [list({ ...empty, users: [registeredRow()] }), lookup(id, { error: "csrf" }, 403)];
  const { root, calls, pane } = setup(routes);
  await pane.ready;
  enter(root, id);
  await root.all("form")[0].fire("submit");
  assert.match(root.text, /다시 로그인/);
  assert.doesNotMatch(root.text, /coworker@example.test/);
  assert.equal(root.all("input")[0].disabled, true);
  assert.equal(findButton(root, "새로고침").disabled, true);
  await pane.refresh();
  assert.equal(calls.length, 2);
});

test("a failed refresh after a saved change clears stale controls and can be retried without another write", async () => {
  const routes = [list({ ...empty, users: [registeredRow()] }), change("suspend"),
    list({ error: "unavailable" }, 503), list({ ...empty, users: [registeredRow("query", "suspended")] })];
  const { root, calls, pane } = setup(routes);
  await pane.ready;
  await findButton(root, `${id} 중지`).fire("click");
  assert.match(root.text, /중지 완료/);
  assert.match(root.text, /다시 불러올 수 없습니다/);
  assert.equal(root.all("table").length, 0);
  await findButton(root, "새로고침").fire("click");
  assert.equal(findButton(root, `${id} 다시 사용`).disabled, false);
  assert.equal(calls.filter(({ method }) => method === "POST").length, 1);
  assert.deepEqual(routes, []);
});

test("unmount aborts in-flight work and ignores a late reply", async () => {
  let finishList;
  const data = new Promise((resolve) => { finishList = resolve; });
  const parent = new AbortController();
  let activeSignal;
  const root = makeRoot();
  const { request, calls } = makeController([list(data)]);
  const pane = mount(root, { user, signal: parent.signal, request: (path, signal, options) => {
    activeSignal = signal;
    return request(path, signal, options);
  } });
  parent.abort();
  assert.equal(activeSignal.aborted, true);
  assert.deepEqual(root.children, []);
  finishList({ ...empty, users: [registeredRow()] });
  await pane.ready;
  await pane.refresh();
  assert.equal(calls.length, 1);
  assert.deepEqual(root.children, []);
});

test("email mode registers and removes through fresh reads of the session-scoped list", async () => {
  const email = "allowed@example.test";
  const active = { email, status: "active", registered_at: 1_700_000_000, revoked_at: null };
  const revoked = { ...active, status: "revoked", revoked_at: 1_700_000_100 };
  const routes = [
    emailList(), emailChange("register", email), emailList({ users: [active] }),
    emailChange("revoke", email), emailList({ users: [revoked] }),
  ];
  let confirmed = false;
  const prompts = [];
  const { root, calls, pane } = setup(routes, { slackEmailRegistry: true, confirmDelete: (value) => {
    prompts.push(value);
    return confirmed;
  } });
  await pane.ready;
  assert.match(root.text, /내 Slack 이메일 허용 목록/);
  assert.match(root.text, /등록된 Slack 이메일이 없습니다/);
  assert.doesNotMatch(root.text, /Slack 사용자 ID|회사 공용|변경 기록|사용 기록/);
  const [form] = root.all("form");
  const [input] = root.all("input");
  assert.equal(input.attributes.type, "email");
  assert.equal(input.attributes.autocomplete, "off");
  assert.equal(root.all("select").length, 0);

  enter(root, "missing-domain@");
  await form.fire("submit");
  assert.match(root.text, /이메일 주소 형식/);
  assert.equal(calls.length, 1);
  enter(root, ` ${email} `);
  await form.fire("submit");
  assert.equal(input.value, "");
  assert.match(root.text, /이메일 등록 완료/);
  assert.match(root.text, /allowed@example\.test.*사용.*2023-11-14 22:13:20 UTC/);

  const remove = findButton(root, `${email} 제거`);
  await remove.fire("click");
  assert.equal(calls.length, 3);
  confirmed = true;
  await remove.fire("click");
  assert.deepEqual(prompts, [email, email]);
  assert.match(root.text, /이메일 제거 완료/);
  assert.match(root.text, /allowed@example\.test.*제거됨.*2023-11-14 22:15:00 UTC/);
  assert.equal(root.all("button").some((node) => node.textContent === "제거"), false);
  await remove.fire("click");
  assert.deepEqual(prompts, [email, email]);
  assert.deepEqual(calls.map(({ method }) => method), ["GET", "POST", "GET", "POST", "GET"]);
  assert.deepEqual(routes, []);
});

test("email mode renders projected data as text and clears it on CSRF rejection", async () => {
  const email = "<img src=x>@example.test";
  const routes = [
    emailList({
      users: [{ email, status: "active", registered_at: "2026-10-01T00:00:00Z",
        code: "private-code", user_id: id, owner_subject: "private-owner", workspace_id: "private-workspace" }],
      changes: [{ detail: "private-audit" }],
      usage: [{ channel_id: "private-channel" }],
    }),
    emailChange("revoke", email, { error: "csrf", detail: "private-detail" }, 403),
  ];
  const { root, calls, pane } = setup(routes, { slackEmailRegistry: true, confirmDelete: () => true });
  await pane.ready;
  assert.ok(root.text.includes(email));
  assert.equal(root.all("img").length, 0);
  for (const node of root.all()) {
    assert.doesNotMatch([node.textContent, ...Object.values(node.attributes)].join(" "), /private-|U01234567/);
  }
  enter(root, "unsaved@example.test");
  await findButton(root, `${email} 제거`).fire("click");
  assert.match(root.text, /다시 로그인/);
  assert.doesNotMatch(root.text, /example.test|private-detail|untrusted error text/);
  const [input] = root.all("input");
  assert.equal(input.value, "");
  assert.equal(input.disabled, true);
  assert.equal(findButton(root, "새로고침").disabled, true);
  await pane.refresh();
  await root.all("form")[0].fire("submit");
  assert.equal(calls.length, 2);
  assert.deepEqual(routes, []);
});

test("email mode disables access when the owner list is forbidden", async () => {
  const routes = [emailList({ error: "forbidden", detail: "private-list" }, 403)];
  const { root, calls, pane } = setup(routes, { slackEmailRegistry: true });
  await pane.ready;
  assert.match(root.text, /이용자 계정으로 로그인/);
  assert.doesNotMatch(root.text, /private-list|untrusted error text/);
  assert.equal(root.all("input")[0].disabled, true);
  assert.equal(findButton(root, "등록").disabled, true);
  await pane.refresh();
  assert.equal(calls.length, 1);
  assert.deepEqual(routes, []);
});

test("email mode reports write errors and retries a failed readback without writing again", async () => {
  const email = "allowed@example.test";
  const invalid = "reader@-example.test";
  const routes = [
    emailList({ users: [{ email, status: "active" }] }),
    emailChange("register", invalid, { error: "invalid_email", detail: "private-detail" }, 400),
    emailChange("revoke", email), emailList({ error: "unavailable" }, 503), emailList(),
  ];
  const { root, calls, pane } = setup(routes, { slackEmailRegistry: true, confirmDelete: () => true });
  await pane.ready;
  enter(root, invalid);
  await root.all("form")[0].fire("submit");
  assert.match(root.text, /이메일 주소 형식/);
  assert.doesNotMatch(root.text, /private-detail|untrusted error text/);
  assert.equal(root.all("input")[0].value, invalid);

  const remove = findButton(root, `${email} 제거`);
  await remove.fire("click");
  assert.match(root.text, /이메일 제거 완료/);
  assert.match(root.text, /다시 불러올 수 없습니다/);
  assert.equal(root.all("table").length, 0);
  await remove.fire("click");
  await pane.refresh();
  assert.match(root.text, /등록된 Slack 이메일이 없습니다/);
  assert.deepEqual(calls.map(({ method }) => method), ["GET", "POST", "POST", "GET", "GET"]);
  assert.deepEqual(routes, []);
});
