(() => {
  "use strict";

  const MAX_ROWS = 1000;
  const MAX_COLUMNS = 256;
  const MAX_QUERY_LENGTH = 8192;
  const RELATION_TYPE = "application/x-db-explorer-relation";
  const relationIdentifier = /^[A-Za-z_][A-Za-z_0-9]{0,62}(?![\s\S])/;
  const mounted = new WeakMap();
  const statuses = new Map([
    ["success", "실행 완료"],
    ["rejected", "실행 거부"],
    ["timeout", "시간 초과"],
    ["error", "실행 오류"],
  ]);
  const reasons = new Map([
    ["syntax", "지원하는 SELECT 문인지 확인해 주세요."],
    ["column", "사용할 수 없는 열이 있거나 열 이름이 모호합니다."],
    ["relation", "사용할 수 없는 표이거나 스키마 이름이 빠졌습니다."],
    ["scope", "열 또는 별칭이 중복되는지 확인해 주세요."],
    ["timeout", "실행 시간 제한을 초과했습니다."],
  ]);
  const number = new Intl.NumberFormat("ko-KR");

  function cellValue(value) {
    if (value?.masked === true) return "가림";
    if (value == null) return "NULL";
    if (typeof value === "number") return Number.isFinite(value) ? value : String(value);
    if (["string", "boolean", "bigint"].includes(typeof value)) return value;
    throw new TypeError("Expected a scalar query result");
  }

  // Columns are names or {name, masked} descriptors. Rows are arrays or records
  // keyed by column name. An individual cell can also be marked {masked: true}.
  function boundedResult(columns, rows) {
    if (!Array.isArray(columns) || !Array.isArray(rows)) {
      throw new TypeError("Expected query result columns and rows");
    }
    const headers = Array.from(columns.slice(0, MAX_COLUMNS), (column) => {
      const name = typeof column === "string" ? column : column?.name;
      if (typeof name !== "string") throw new TypeError("Expected a query result column name");
      return { name, masked: column?.masked === true };
    });
    return {
      headers: headers.map(({ name }) => name),
      rows: Array.from(rows.slice(0, MAX_ROWS), (row) => {
        if (!row || typeof row !== "object") throw new TypeError("Expected a query result row");
        return headers.map(({ name, masked }, index) => {
          if (masked) return "가림";
          const key = Array.isArray(row) ? index : name;
          return cellValue(Object.hasOwn(row, key) ? row[key] : null);
        });
      }),
      rowsLimited: rows.length > MAX_ROWS,
      columnsLimited: columns.length > MAX_COLUMNS,
    };
  }

  function csvField(value) {
    let field = String(value);
    // Prefix formula-like text even after leading whitespace or control characters.
    if (typeof value === "string" &&
        /^[\s\p{Cc}\p{Cf}]*[=+\-@＝＋－＠\t\r\n]/u.test(field)) {
      field = "'" + field;
    }
    return '"' + field.replaceAll('"', '""') + '"';
  }

  function toCsv({ headers, rows }) {
    if (!headers.length) return "";
    return [headers, ...rows].map((row) => row.map(csvField).join(",")).join("\r\n") + "\r\n";
  }

  function mount(root, { target, userId, run, storage, signal, relations = [] }) {
    if (typeof run !== "function") throw new TypeError("Query pane requires a runner");
    mounted.get(root)?.();
    if (signal?.aborted) return () => {};

    const document = root.ownerDocument;
    const controller = new AbortController();
    function node(tag, attributes = {}, text = "") {
      const element = document.createElement(tag);
      for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
      element.textContent = text;
      return element;
    }
    function button(text, type = "button") {
      return node("button", { type }, text);
    }
    function notice() {
      return node("p", { class: "query-pane-notice", role: "status" });
    }

    const pane = node("section", { class: "query-pane", "aria-label": "쿼리 창", lang: "ko" });
    pane.append(node("h2", {}, "쿼리 창"));
    const targetName = typeof target === "string" ? target : target?.label ?? target?.name;
    if (typeof targetName === "string" && targetName) {
      pane.append(node("p", {}, `실행 대상 · ${targetName}`));
    }

    const form = node("form");
    const label = node("label", {}, "SQL");
    const editor = node("textarea", { rows: "6", spellcheck: "false", autocomplete: "off" });
    label.append(editor);
    const submit = button("실행", "submit");
    form.append(label, submit);

    // Drop data is only a key into the connected target's approved relation list.
    // It is never used as an SQL fragment and cannot trigger execution.
    const relationNames = new Map();
    for (const { schema, name } of (Array.isArray(relations) ? relations.slice(0, 64).filter(Boolean) : [])) {
      if (typeof schema !== "string" || typeof name !== "string"
          || !relationIdentifier.test(schema) || !relationIdentifier.test(name)) continue;
      relationNames.set(JSON.stringify([schema, name]), `"${schema}"."${name}"`);
    }
    function insertRelation(key) {
      const reference = relationNames.get(key);
      if (!reference || controller.signal.aborted || submit.disabled) return;
      if (!editor.value.trim()) {
        editor.value = `SELECT * FROM ${reference} LIMIT 20`;
      } else if (editor.value.length + reference.length - (editor.selectionEnd - editor.selectionStart) <= MAX_QUERY_LENGTH) {
        editor.setRangeText(reference, editor.selectionStart, editor.selectionEnd, "end");
      }
      editor.focus();
    }
    if (relationNames.size) {
      const relationList = node("div", { class: "query-pane-actions", role: "group", "aria-label": "쿼리용 표" });
      for (const [key, reference] of relationNames) {
        const source = button(reference);
        source.setAttribute("draggable", "true");
        source.addEventListener("click", () => insertRelation(key));
        source.addEventListener("dragstart", (event) => event.dataTransfer?.setData(RELATION_TYPE, key));
        relationList.append(source);
      }
      editor.addEventListener("dragover", (event) => {
        if (event.dataTransfer?.types.includes(RELATION_TYPE)) event.preventDefault();
      });
      editor.addEventListener("drop", (event) => {
        if (!event.dataTransfer?.types.includes(RELATION_TYPE)) return;
        event.preventDefault();
        insertRelation(event.dataTransfer.getData(RELATION_TYPE));
      });
      pane.append(relationList);
    }

    const request = node("pre");
    const requestSection = node("section");
    requestSection.hidden = true;
    requestSection.append(node("h3", {}, "요청 SQL"), request);
    const status = notice();
    const tableHost = node("div", { class: "query-pane-table", tabindex: "0", role: "region", "aria-label": "쿼리 결과" });
    tableHost.hidden = true;
    const actions = node("div", { class: "query-pane-actions" });
    actions.hidden = true;
    const copy = button("결과 복사");
    const download = button("CSV 내려받기");
    actions.append(copy, download);
    const exportStatus = notice();

    const historyPanel = node("details");
    const historyStatus = notice();
    const historyList = node("ol", { class: "query-pane-history" });
    historyPanel.append(node("summary", {}, "쿼리 기록"), historyStatus, historyList);
    pane.append(form, requestSection, status, tableHost, actions, exportStatus, historyPanel);

    let history;
    function renderHistory() {
      historyList.replaceChildren();
      try {
        const entries = history.list();
        for (const entry of entries) {
          const item = node("li");
          const count = entry.rowCount === null ? "" : ` · ${number.format(entry.rowCount)}행`;
          const timestamp = new Date(entry.startedAtMs).toLocaleString("ko-KR");
          item.append(
            node("p", {}, `${timestamp} · ${statuses.get(entry.status)} · ${number.format(entry.durationMs)}ms${count}`),
            node("pre", {}, entry.queryText),
          );
          historyList.append(item);
        }
        historyStatus.textContent = entries.length ? "" : "쿼리 기록이 없습니다.";
      } catch {
        historyStatus.textContent = "쿼리 기록을 불러올 수 없습니다.";
      }
    }
    try {
      history = window.DBExplorerQueryHistory.createQueryHistory({ storage, userId });
      renderHistory();
    } catch {
      historyStatus.textContent = "쿼리 기록을 사용할 수 없습니다.";
    }

    let result = null;
    let downloadUrl;
    let downloadTimer;
    function clearDownload() {
      if (downloadTimer !== undefined) window.clearTimeout(downloadTimer);
      if (downloadUrl !== undefined) window.URL.revokeObjectURL(downloadUrl);
      downloadTimer = undefined;
      downloadUrl = undefined;
    }
    function clearResult() {
      clearDownload();
      result = null;
      tableHost.replaceChildren();
      tableHost.hidden = true;
      actions.hidden = true;
      exportStatus.textContent = "";
    }

    function renderResult(data) {
      if (!data.headers.length) return;
      const table = node("table");
      const head = node("thead");
      const headings = node("tr");
      for (const name of data.headers) headings.append(node("th", { scope: "col" }, name));
      head.append(headings);
      const body = node("tbody");
      for (const row of data.rows) {
        const tr = node("tr");
        for (const cell of row) tr.append(node("td", {}, String(cell)));
        body.append(tr);
      }
      table.append(head, body);
      tableHost.append(table);
      tableHost.hidden = false;
      actions.hidden = false;
    }

    async function execute(event) {
      event.preventDefault();
      if (submit.disabled || controller.signal.aborted) return;
      const queryText = editor.value;
      if (!queryText.trim() || queryText.length > MAX_QUERY_LENGTH) {
        status.textContent = queryText.trim() ? "SQL은 8,192자까지 입력할 수 있습니다." : "SQL을 입력해 주세요.";
        return;
      }

      submit.disabled = true;
      clearResult();
      request.textContent = queryText;
      requestSection.hidden = false;
      status.textContent = "실행 중";
      const startedAtMs = Date.now();
      let responseStatus = "error";
      let durationMs;
      let reason;
      let limitReached = false;
      try {
        const response = await run(queryText, controller.signal);
        if (controller.signal.aborted) return;
        if (statuses.has(response?.status)) {
          const { status: outcome, columns, rows, elapsedMs, limitReached: capped, reason: code } = response;
          if (outcome === "success") {
            const data = boundedResult(columns, rows);
            limitReached = capped === true || data.rowsLimited;
            result = data;
          }
          responseStatus = outcome;
          reason = reasons.get(code);
          if (Number.isFinite(elapsedMs) && elapsedMs >= 0) {
            durationMs = elapsedMs;
          }
        }
      } catch {
        // Runner exceptions can contain database details.
      }
      if (controller.signal.aborted) return;

      durationMs ??= Math.max(0, Date.now() - startedAtMs);
      const rowCount = result ? result.rows.length : null;
      const parts = [statuses.get(responseStatus), `${number.format(durationMs)}ms`];
      if (rowCount !== null) {
        parts.push(`${number.format(rowCount)}행`);
        if (limitReached) parts.push("행 상한 도달");
        if (result.columnsLimited) parts.push("열 상한 도달");
        renderResult(result);
      } else if (reason) {
        parts.push(reason);
      }
      status.textContent = parts.join(" · ");
      submit.disabled = false;

      if (history) {
        try {
          history.record({ queryText, startedAtMs, durationMs, rowCount, status: responseStatus });
          renderHistory();
        } catch {
          historyStatus.textContent = "쿼리 기록을 저장할 수 없습니다.";
        }
      }
    }

    form.addEventListener("submit", execute);
    copy.addEventListener("click", async () => {
      const current = result;
      if (!current || controller.signal.aborted) return;
      let message;
      try {
        await window.navigator.clipboard.writeText(toCsv(current));
        message = "결과를 복사했습니다.";
      } catch {
        message = "결과를 복사하지 못했습니다.";
      }
      if (result === current) exportStatus.textContent = message;
    });

    download.addEventListener("click", () => {
      if (!result || controller.signal.aborted) return;
      clearDownload();
      const anchor = node("a", { download: "query-results.csv" });
      try {
        downloadUrl = window.URL.createObjectURL(new Blob([toCsv(result)], { type: "text/csv;charset=utf-8" }));
        anchor.href = downloadUrl;
        anchor.hidden = true;
        pane.append(anchor);
        anchor.click();
        downloadTimer = window.setTimeout(clearDownload, 1000);
        exportStatus.textContent = "CSV 내려받기를 시작했습니다.";
      } catch {
        clearDownload();
        exportStatus.textContent = "CSV를 내려받지 못했습니다.";
      } finally {
        anchor.remove();
      }
    });

    function destroy() {
      if (controller.signal.aborted) return;
      signal?.removeEventListener("abort", destroy);
      mounted.delete(root);
      clearResult();
      editor.value = "";
      request.textContent = "";
      historyList.replaceChildren();
      pane.remove();
      controller.abort();
    }

    root.replaceChildren(pane);
    mounted.set(root, destroy);
    signal?.addEventListener("abort", destroy, { once: true });
    if (signal?.aborted) destroy();
    return destroy;
  }

  if (typeof module === "object" && module.exports) {
    module.exports = { boundedResult, toCsv };
  } else {
    window.DBExplorerQueryPane = { mount };
  }
})();
