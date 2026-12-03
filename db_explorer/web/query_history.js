(() => {
  "use strict";

  const KEY_PREFIX = "db-explorer.query-history.v1:";
  const MAX_ENTRIES = 50;
  const MAX_QUERY_LENGTH = 8192;
  // JSON escaping can take up to six code units per query code unit.
  const MAX_STORED_LENGTH = MAX_ENTRIES * (6 * MAX_QUERY_LENGTH + 256);
  const statuses = new Set(["success", "rejected", "timeout", "error"]);

  function isNonnegativeNumber(value) {
    return Number.isFinite(value) && value >= 0;
  }

  function historyEntry(value) {
    if (!value || typeof value !== "object") return null;

    const { queryText, startedAtMs, durationMs, rowCount, status } = value;
    if (typeof queryText !== "string" || queryText.length > MAX_QUERY_LENGTH ||
        !Number.isSafeInteger(startedAtMs) || startedAtMs < 0 ||
        !isNonnegativeNumber(durationMs) ||
        (rowCount !== null && (!Number.isSafeInteger(rowCount) || rowCount < 0)) ||
        !statuses.has(status)) {
      return null;
    }

    return { queryText, startedAtMs, durationMs, rowCount, status };
  }

  // Bind each instance to the authenticated user's stable application identifier.
  function createQueryHistory({ storage, userId }) {
    if (typeof userId !== "string" || userId.trim() === "") {
      throw new TypeError("Query history requires a user identifier");
    }
    if (!storage || typeof storage.getItem !== "function" ||
        typeof storage.setItem !== "function" || typeof storage.removeItem !== "function") {
      throw new TypeError("Query history requires a Storage-compatible object");
    }

    const key = KEY_PREFIX + userId;

    // Return the most recently recorded entries first.
    function list() {
      const raw = storage.getItem(key);
      if (typeof raw !== "string" || raw.length > MAX_STORED_LENGTH) return [];

      let saved;
      try {
        saved = JSON.parse(raw);
      } catch (error) {
        if (error instanceof SyntaxError) return [];
        throw error;
      }
      if (!Array.isArray(saved)) return [];

      const entries = [];
      for (const value of saved) {
        const entry = historyEntry(value);
        if (entry) entries.push(entry);
        if (entries.length === MAX_ENTRIES) break;
      }
      return entries;
    }

    function record(value) {
      const entry = historyEntry(value);
      if (!entry) throw new TypeError("Invalid query history entry");

      const previous = list();
      storage.setItem(key, JSON.stringify([entry, ...previous.slice(0, MAX_ENTRIES - 1)]));
    }

    function purge() {
      storage.removeItem(key);
    }

    return { list, record, purge };
  }

  const api = { createQueryHistory };
  if (typeof module === "object" && module.exports) {
    module.exports = api;
  } else {
    window.DBExplorerQueryHistory = api;
  }
})();
