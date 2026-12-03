const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const test = require("node:test");
const { runInNewContext } = require("node:vm");
const { boundedResult, toCsv } = require("../db_explorer/web/query_pane.js");
const { createQueryHistory } = require("../db_explorer/web/query_history.js");

test("escapes CSV delimiters, quotes, newlines, and formulas in headers and values", () => {
  const columns = ["=header", "comma,name", 'quote"name', "줄\n바꿈"];
  const rows = [
    ["+1", "-1", "@SUM(A1)", " \t=2"],
    [" \ttext", "\rtext", "\ntext", "\u200b＠SUM(A1)"],
    [-1, 0, false, '서울,"한글"\n다음 줄'],
  ];
  assert.equal(toCsv(boundedResult(columns, rows)), [
    `"'=header","comma,name","quote""name","줄\n바꿈"`,
    `"'+1","'-1","'@SUM(A1)","' \t=2"`,
    `"' \ttext","'\rtext","'\ntext","'\u200b＠SUM(A1)"`,
    '"-1","0","false","서울,""한글""\n다음 줄"',
    "",
  ].join("\r\n"));
});

test("serializes NULL and mask markers without inspecting masked values or extra fields", () => {
  const columns = [{ name: "secret", masked: true }, "present", "missing", "cell"];
  const rows = [
    {
      get secret() { throw new Error("A masked column must not be read"); },
      present: null,
      cell: { masked: true, value: "private" },
      extra: "private",
    },
    ["private", "", "NULL", "가림"],
  ];
  assert.equal(toCsv(boundedResult(columns, rows)), [
    '"secret","present","missing","cell"',
    '"가림","NULL","NULL","가림"',
    '"가림","","NULL","가림"',
    "",
  ].join("\r\n"));
  assert.throws(() => boundedResult(["x"], [[{ password: "private" }]]), TypeError);
  assert.equal(toCsv(boundedResult(["x"], [])), '"x"\r\n');
  assert.equal(toCsv(boundedResult([], [])), "");
});

test("caps result rows and columns before serialization", () => {
  const columns = Array.from({ length: 256 }, (_, index) => `c${index}`);
  const rows = Array.from({ length: 1000 }, () => ["shown"]);
  Object.defineProperty(columns, 256, { get() { throw new Error("out of bounds"); } });
  Object.defineProperty(rows, 1000, { get() { throw new Error("out of bounds"); } });
  const result = boundedResult(columns, rows);
  assert.equal(result.headers.length, 256);
  assert.equal(result.rows.length, 1000);
  assert.equal(result.rowsLimited, true);
  assert.equal(result.columnsLimited, true);
  assert.equal(toCsv(result).split("\r\n").length, 1002);
});

// The pane only needs this DOM subset. No network, storage globals, or browser
// dependencies are provided in the VM.
class Element {
  constructor(tag, document) {
    this.tag = tag;
    this.ownerDocument = document;
    this.attributes = {};
    this.children = [];
    this.listeners = {};
    this.value = "";
    this.hidden = false;
    this.disabled = false;
    this.textContent = "";
  }

  setAttribute(key, value) { this.attributes[key] = value; }
  addEventListener(type, listener) { this.listeners[type] = listener; }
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
    if (this.parent) {
      this.parent.children = this.parent.children.filter((child) => child !== this);
      this.parent = undefined;
    }
  }
  click() {
    if (this.tag === "a") this.ownerDocument.downloads.push(this);
    return this.listeners.click?.();
  }
  submit() { return this.listeners.submit({ preventDefault() {} }); }
  find(tag) { return this.all(tag)[0]; }
  all(tag) {
    return [...(this.tag === tag ? [this] : []), ...this.children.flatMap((child) => child.all(tag))];
  }
  text() { return this.textContent + this.children.map((child) => child.text()).join(" "); }
}

const historySource = readFileSync(require.resolve("../db_explorer/web/query_history.js"), "utf8");
const paneSource = readFileSync(require.resolve("../db_explorer/web/query_pane.js"), "utf8");

function harness() {
  const values = new Map();
  const storage = {
    getItem: (key) => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
    removeItem: (key) => values.delete(key),
  };
  const document = { createElement: (tag) => new Element(tag, document), downloads: [] };
  const root = document.createElement("div");
  const clipboard = [];
  const blobs = new Map();
  const revoked = [];
  const timers = new Map();
  let nextUrl = 0;
  let nextTimer = 0;
  const window = {
    navigator: { clipboard: { async writeText(text) { clipboard.push(text); } } },
    URL: {
      createObjectURL(blob) {
        const url = `blob:test/${++nextUrl}`;
        blobs.set(url, blob);
        return url;
      },
      revokeObjectURL(url) {
        blobs.delete(url);
        revoked.push(url);
      },
    },
    setTimeout(action) {
      timers.set(++nextTimer, action);
      return nextTimer;
    },
    clearTimeout(id) { timers.delete(id); },
  };
  const environment = { window, AbortController, Blob };
  runInNewContext(historySource, environment);
  runInNewContext(paneSource, environment);
  return { mount: window.DBExplorerQueryPane.mount, root, storage, values, clipboard, blobs, revoked, timers };
}

test("runs the original SQL and keeps only scoped history metadata across outcomes", async () => {
  const { mount, root, storage, values } = harness();
  const calls = [];
  const responses = [
    { status: "success", columns: ["<em>name</em>"], rows: [["<b>private value</b>"]], elapsedMs: 4, limitReached: true },
    { status: "rejected", reason: "syntax", rows: [["rejected data"]], elapsedMs: 1 },
    { status: "timeout", reason: "timeout", rows: [["timed-out data"]], elapsedMs: 10_000 },
  ];
  const unmount = mount(root, {
    target: { label: "<i>마트</i>", password: "private credential" },
    userId: "alice",
    storage,
    async run(sql, signal) {
      calls.push([sql, signal]);
      if (!responses.length) throw new Error("private exception");
      return responses.shift();
    },
  });
  const editor = root.find("textarea");
  const form = root.find("form");
  assert.equal(editor.value, "");
  assert.match(root.text(), /<i>마트<\/i>/);
  assert.doesNotMatch(root.text(), /private credential/);

  const queries = [" \nSELECT '한글';\n ", "UPDATE data SET x = 1", "SELECT slow", "SELECT broken"];
  const labels = ["실행 완료 · 4ms · 1행 · 행 상한 도달", "실행 거부", "시간 초과", "실행 오류"];
  for (const [index, query] of queries.entries()) {
    editor.value = query;
    await form.submit();
    assert.equal(root.find("pre").textContent, query);
    assert.ok(root.text().includes(labels[index]));
    if (index === 0) {
      assert.equal(root.find("th").textContent, "<em>name</em>");
      assert.equal(root.find("td").textContent, "<b>private value</b>");
    } else {
      assert.equal(root.find("table"), undefined);
    }
  }
  assert.doesNotMatch(root.text(), /private exception|rejected data|timed-out data/);
  assert.deepEqual(calls.map(([sql]) => sql), queries);
  assert.ok(calls.every(([, signal]) => signal instanceof AbortSignal));

  const entries = createQueryHistory({ storage, userId: "alice" }).list();
  assert.deepEqual(entries.map(({ queryText }) => queryText), queries.toReversed());
  assert.deepEqual(entries.map(({ status }) => status), ["error", "timeout", "rejected", "success"]);
  assert.deepEqual(entries.map(({ rowCount }) => rowCount), [null, null, null, 1]);
  assert.deepEqual(entries.slice(1).map(({ durationMs }) => durationMs), [10_000, 1, 4]);
  assert.ok(entries.every(({ startedAtMs }) => Number.isSafeInteger(startedAtMs)));
  assert.doesNotMatch([...values.values()].join(), /private|reason|columns|limitReached/);

  unmount();
  mount(root, { storage, userId: "alice", async run() {} });
  assert.equal(root.find("textarea").value, "");
  assert.equal(root.find("ol").find("pre").textContent, queries.at(-1));
  mount(root, { storage, userId: "bob", async run() {} });
  assert.equal(root.find("ol").children.length, 0);
  assert.equal(root.find("textarea").value, "");
});

test("copies and downloads only the bounded result and revokes blob URLs", async () => {
  const { mount, root, storage, clipboard, blobs, revoked, timers } = harness();
  const controller = new AbortController();
  const options = {
    userId: "alice", storage, signal: controller.signal,
    async run() {
      return {
        status: "success",
        columns: ["value", { name: "masked", masked: true }],
        rows: Array.from({ length: 1001 }, (_, index) => [
          index === 1000 ? "beyond cap" : "=formula", "private",
        ]),
      };
    },
  };
  mount(root, options);
  root.find("textarea").value = "SELECT editor text";
  await root.find("form").submit();
  assert.equal(root.all("td").length, 2000);
  assert.match(root.text(), /1,000행 · 행 상한 도달/);
  const [, copy, download] = root.all("button");
  await copy.click();
  const expected = '"value","masked"\r\n' + `"'=formula","가림"\r\n`.repeat(1000);
  assert.deepEqual(clipboard, [expected]);

  download.click();
  const [first] = root.ownerDocument.downloads;
  assert.equal(first.attributes.download, "query-results.csv");
  assert.equal(await blobs.get(first.href).text(), expected);
  assert.equal(root.find("a"), undefined);
  const [clearDownload] = timers.values();
  clearDownload();
  assert.deepEqual(revoked, [first.href]);
  assert.equal(timers.size, 0);

  download.click();
  const second = root.ownerDocument.downloads.at(-1);
  await root.find("form").submit();
  assert.deepEqual(revoked, [first.href, second.href]);

  download.click();
  const third = root.ownerDocument.downloads.at(-1);
  controller.abort();
  assert.deepEqual(revoked, [first.href, second.href, third.href]);
  assert.equal(blobs.size, 0);
  assert.equal(timers.size, 0);
  assert.equal(root.children.length, 0);
});

test("allows only one pending invocation and drops late results after abort", async () => {
  const { mount, root, storage, values } = harness();
  const controller = new AbortController();
  let complete;
  let runSignal;
  let calls = 0;
  mount(root, {
    storage, userId: "alice", signal: controller.signal,
    run(_sql, signal) {
      calls += 1;
      runSignal = signal;
      return new Promise((resolve) => { complete = resolve; });
    },
  });
  const form = root.find("form");
  await form.submit();
  assert.equal(calls, 0);
  root.find("textarea").value = "x".repeat(8193);
  await form.submit();
  assert.equal(root.find("textarea").value.length, 8193);
  assert.equal(calls, 0);

  root.find("textarea").value = "SELECT 1";
  const pending = form.submit();
  await form.submit();
  assert.equal(calls, 1);
  assert.match(root.text(), /실행 중/);
  controller.abort();
  assert.equal(runSignal.aborted, true);

  mount(root, { storage, userId: "bob", async run() {} });
  complete({ status: "success", columns: ["late"], rows: [["late"]] });
  await pending;
  assert.doesNotMatch(root.text(), /late/);
  assert.equal(values.size, 0);
});

test("keeps a result available when history storage fails", async () => {
  const { mount, root, storage } = harness();
  storage.setItem = () => { throw new Error("quota exceeded"); };
  mount(root, {
    storage, userId: "alice",
    async run() { return { status: "success", columns: ["x"], rows: [[12]], elapsedMs: 0 }; },
  });
  root.find("textarea").value = "SELECT 12";
  await root.find("form").submit();
  assert.equal(root.find("td").textContent, "12");
  assert.match(root.text(), /쿼리 기록을 저장할 수 없습니다/);
  assert.doesNotMatch(root.text(), /quota exceeded/);
});
