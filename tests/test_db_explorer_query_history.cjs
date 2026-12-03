const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const test = require("node:test");
const { runInNewContext } = require("node:vm");
const { createQueryHistory } = require("../db_explorer/web/query_history.js");

function memoryStorage() {
  const values = new Map();
  return {
    values,
    getItem: (key) => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
    removeItem: (key) => values.delete(key),
  };
}

function entry(overrides = {}) {
  return {
    queryText: " \nSELECT '한글';\n ",
    startedAtMs: 1_700_000_000_000,
    durationMs: 1.25,
    rowCount: 0,
    status: "success",
    ...overrides,
  };
}

test("persists only the original query and allowed metadata for each status", () => {
  const storage = memoryStorage();
  const userId = "alice";
  const history = createQueryHistory({ storage, userId });
  const expected = [
    entry(),
    entry({ status: "rejected", queryText: "", durationMs: 0, rowCount: null }),
    entry({ status: "timeout", durationMs: 10_000, rowCount: null }),
    entry({ status: "error", rowCount: null }),
  ];
  for (const item of expected) {
    history.record({
      ...item,
      rows: [{ private: "returned data" }],
      result: "raw result",
      credentials: { username: "db-user", password: "db-password" },
      connectionId: "connection-id",
      message: "error details",
      toJSON() { throw new Error("The input object must never be serialized"); },
    });
  }

  const newestFirst = [...expected].reverse();
  const reopened = createQueryHistory({ storage, userId });
  assert.deepEqual(reopened.list(), newestFirst);
  assert.deepEqual([...storage.values.values()].map(JSON.parse), [newestFirst]);
  reopened.list()[0].queryText = "edited in memory";
  assert.deepEqual(history.list(), newestFirst);
});

test("scopes lists and purges to a user without clearing unrelated storage", () => {
  const storage = memoryStorage();
  storage.setItem("db-explorer.theme", "dark");
  const alice = createQueryHistory({ storage, userId: "alice" });
  const bob = createQueryHistory({ storage, userId: "bob" });
  const bobEntry = entry({ queryText: "SELECT 2;" });
  alice.record(entry());
  assert.deepEqual(bob.list(), []);
  bob.record(bobEntry);
  assert.deepEqual(alice.list(), [entry()]);

  alice.purge();
  alice.purge();
  assert.deepEqual(createQueryHistory({ storage, userId: "alice" }).list(), []);
  assert.deepEqual(bob.list(), [bobEntry]);
  assert.equal(storage.getItem("db-explorer.theme"), "dark");
  assert.equal(storage.values.size, 2);
});

test("keeps the newest 50 entries and rejects oversized text without truncation", () => {
  const storage = memoryStorage();
  const history = createQueryHistory({ storage, userId: "alice" });
  for (let index = 0; index < 51; index += 1) {
    history.record(entry({ queryText: `SELECT ${index};` }));
  }
  const retained = Array.from({ length: 50 }, (_, index) => `SELECT ${50 - index};`);
  assert.deepEqual(history.list().map(({ queryText }) => queryText), retained);

  const maxLengthQuery = "\u0001".repeat(8192);
  history.record(entry({ queryText: maxLengthQuery }));
  const before = history.list();
  assert.equal(before[0].queryText, maxLengthQuery);
  assert.throws(() => history.record(entry({ queryText: maxLengthQuery + "x" })), TypeError);
  assert.deepEqual(history.list(), before);
});

test("rejects invalid metadata and missing user or storage", () => {
  const storage = memoryStorage();
  const history = createQueryHistory({ storage, userId: "alice" });
  for (const invalid of [
    { queryText: ["SELECT 1"] },
    { startedAtMs: "1700000000000" },
    { durationMs: Infinity },
    { durationMs: -1 },
    { rowCount: 1.5 },
    { rowCount: undefined },
    { status: "pending" },
  ]) {
    assert.throws(() => history.record(entry(invalid)), TypeError);
  }
  assert.throws(() => createQueryHistory({ storage, userId: " " }), TypeError);
  assert.throws(() => createQueryHistory({ userId: "alice" }), TypeError);
  assert.equal(storage.values.size, 0);
});

test("recovers from malformed storage and filters stored entries through the allowlist", () => {
  const storage = memoryStorage();
  const history = createQueryHistory({ storage, userId: "alice" });
  history.record(entry());
  const [key] = storage.values.keys();
  for (const raw of ["{broken", "{}", " ".repeat(2_500_000)]) {
    storage.setItem(key, raw);
    assert.deepEqual(history.list(), []);
  }

  storage.setItem(key, JSON.stringify([null, { status: "error" }, { ...entry(), rows: ["extra"] }]));
  assert.deepEqual(history.list(), [entry()]);
  history.record(entry({ rowCount: 3 }));
  assert.deepEqual(JSON.parse(storage.getItem(key)), [entry({ rowCount: 3 }), entry()]);
});

test("surfaces storage failures to callers", () => {
  const storage = memoryStorage();
  const history = createQueryHistory({ storage, userId: "alice" });
  history.record(entry());
  const failure = new Error("Storage unavailable");
  function fail() { throw failure; }
  storage.setItem = fail;
  storage.removeItem = fail;
  assert.throws(() => history.record(entry({ rowCount: 1 })), (error) => error === failure);
  assert.throws(() => history.purge(), (error) => error === failure);
  assert.deepEqual(history.list(), [entry()]);
  storage.getItem = fail;
  assert.throws(() => history.list(), (error) => error === failure);
});

test("exposes the browser API and works with only the injected storage", () => {
  const source = readFileSync(require.resolve("../db_explorer/web/query_history.js"), "utf8");
  const window = {};
  runInNewContext(source, { window });
  const history = window.DBExplorerQueryHistory.createQueryHistory({
    storage: memoryStorage(), userId: "alice",
  });
  history.record(entry());
  assert.equal(history.list()[0].queryText, entry().queryText);
  history.purge();
  assert.equal(history.list().length, 0);
});
