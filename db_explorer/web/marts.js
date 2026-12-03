(() => {
  "use strict";

  const batchViews = new Map([
    ["overview", ["개요", showOverview]],
    ["structure", ["구조", showStructure]],
    ["preview", ["데이터"]],
    ["method", ["만든 방법", showMethod]],
    ["history", ["갱신 기록", (root, data) => showRuns(root, data, false)]],
    ["quality", ["점검 결과", (root, data) => showRuns(root, data, true)]],
  ]);
  const states = new Map([
    ["published", "게시됨"], ["failed_candidate", "후보 점검 실패"],
    ["candidate", "후보"], ["unknown", "상태 기록 없음"],
  ]);
  const statuses = new Map([
    ["missing", "기록 없음"], ["unavailable", "조회할 수 없음"],
    ["unsupported", "지원하지 않음"], ["not_installed", "실시간 묶음 미설치"],
  ]);
  const reasons = new Map([
    ["connection_unavailable", "실시간 DB 연결을 사용할 수 없습니다."],
    ["connection_failed", "DB 연결에 실패했습니다."],
    ["not_connected", "등록된 DB에 다시 연결해 주세요."],
    ["connection_required", "등록된 DB에 다시 연결해 주세요."],
    ["connection_busy", "다른 조회가 처리 중입니다."],
    ["permission_denied", "DB 읽기 권한이 없습니다."],
    ["timeout", "조회 시간이 초과되었습니다."],
    ["forbidden", "로그인 상태와 DB 탐색 권한을 확인해 주세요."],
    ["csrf", "세션을 확인할 수 없습니다. 로그인 상태를 확인해 주세요."],
    ["unknown_target", "등록된 연결을 찾을 수 없습니다."],
    ["unknown_operation", "이 연결에서 지원하지 않는 조회입니다."],
    ["not_configured", "마트 카탈로그 조회가 설정되지 않았습니다."],
    ["invalid_request", "등록된 마트의 조회 인수를 확인할 수 없습니다."],
    ["unsupported_operation", "이 연결에서 지원하지 않는 조회입니다."],
    ["unsupported_engine", "이 연결의 DB 엔진에서는 조회를 지원하지 않습니다."],
    ["schema_unavailable", "카탈로그 스키마를 사용할 수 없습니다."],
    ["unpublished", "게시된 버전이 없습니다."],
    ["serving_relation_unregistered", "조회할 수 있는 게시 테이블이 등록되지 않았습니다."],
    ["serving_structure_mismatch", "게시 테이블의 열 구성이 등록된 구조와 일치하지 않습니다."],
    ["publication_head_mismatch", "게시 버전이 현재 게시 테이블의 버전과 일치하지 않습니다."],
    ["invalid_mask", "설치 설정의 열 가림 규칙을 확인해 주세요."],
    ["invalid_limit", "행 수는 1 이상의 정수로 입력해 주세요."],
    ["invalid_sort", "정렬할 수 있는 열을 선택해 주세요."],
    ["invalid_filter", "필터 열과 일치 값을 확인해 주세요."],
    ["config_missing", "등록된 설정 원본을 사용할 수 없습니다."],
    ["config_digest_mismatch", "설정이 등록된 해시와 일치하지 않습니다."],
    ["config_parser_unavailable", "설정 형식을 읽을 수 없습니다."],
    ["config_source_mismatch", "설정의 소스가 등록된 소스와 일치하지 않습니다."],
    ["invalid_config", "설정이 유효하지 않습니다."],
    ["mart_definition_missing", "설정에 해당 마트 정의가 없습니다."],
    ["definition_binding_mismatch", "설정의 마트 정의가 등록 정보와 일치하지 않습니다."],
    ["approval_metadata_missing", "승인 정보가 누락되었습니다."],
    ["approved_sql_missing", "승인된 SQL 원본을 사용할 수 없습니다."],
    ["approved_sql_digest_mismatch", "SQL 원본이 등록된 해시와 일치하지 않습니다."],
    ["approved_sql_encoding", "승인된 SQL을 UTF-8로 읽을 수 없습니다."],
    ["quality_receipt_missing", "품질 검사 영수증이 없습니다."],
    ["quality_receipt_integrity", "품질 검사 영수증을 검증할 수 없습니다."],
    ["silver_receipt_missing", "Silver 실행 영수증이 없습니다."],
    ["silver_receipt_integrity", "Silver 실행 영수증을 검증할 수 없습니다."],
    ["query_failed", "실시간 창 조회에 실패했습니다."],
    ["invalid_window_data", "실시간 창 데이터가 유효하지 않습니다."],
    ["unknown_mart", "등록된 실시간 마트를 찾을 수 없습니다."],
  ]);
  const changed = "mart-selection-changed";
  const missing = "기록 없음";
  const countFormat = new Intl.NumberFormat("ko-KR");
  const previewDefault = 20;
  const previewMax = 200;
  const pendingReads = new WeakMap();

  function element(tag, text = "", className = "") {
    const node = document.createElement(tag);
    node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function button(label, action) {
    const control = element("button", label);
    control.type = "button";
    control.addEventListener("click", action);
    return control;
  }

  function notice(text, role = "status") {
    const line = element("p", text, "marts-notice");
    line.setAttribute("role", role);
    return line;
  }

  function value(data) {
    if (data == null || data === "") return missing;
    if (typeof data === "boolean") return data ? "예" : "아니요";
    if (typeof data === "object") return JSON.stringify(data);
    return String(data);
  }

  function fields(entries) {
    const list = element("dl", "", "marts-fields");
    for (const [label, data] of entries) {
      list.append(element("dt", label), element("dd", value(data)));
    }
    return list;
  }

  function outcome(data) {
    const status = statuses.get(data?.status) ?? "조회할 수 없음";
    const reason = reasons.get(data?.reason);
    return reason ? `${status} · ${reason}` : status;
  }

  function qualityLabel(passed) {
    if (passed === true) return "통과";
    if (passed === false) return "실패";
    return missing;
  }

  function timestamp(epoch) {
    if (epoch == null) return missing;
    if (!Number.isSafeInteger(epoch)) return "정확한 시각을 표시할 수 없음 (정수 범위 초과)";
    const date = new Date(epoch);
    return Number.isNaN(date.getTime()) ? `${epoch} ms (UTC epoch)` : date.toISOString();
  }

  function elapsedSince(time) {
    const seconds = Math.floor((Date.now() - Date.parse(time)) / 1000);
    if (!Number.isFinite(seconds) || seconds < 0) return value(time);
    if (seconds < 60) return "1분 미만";
    if (seconds < 3600) return `${Math.floor(seconds / 60)}분 전`;
    if (seconds < 86400) return `${Math.floor(seconds / 3600)}시간 전`;
    return `${Math.floor(seconds / 86400)}일 전`;
  }

  class ReadError extends Error {
    constructor(response, code) {
      const unsupported = code === "unsupported" || code === "unsupported_operation"
        || code === "unsupported_engine";
      const fallback = response.status === 504 ? reasons.get("timeout")
        : response.status === 403 ? reasons.get("forbidden") : "마트 정보를 불러올 수 없습니다.";
      super(reasons.get(code) ?? (unsupported ? "이 연결에서 지원하지 않는 조회입니다." : fallback));
    }
  }

  function read(context, op, args, viewSignal = context.signal) {
    const { signal } = context;
    // A discarded view can leave its server read running on the exclusive lease.
    const result = (pendingReads.get(signal) ?? Promise.resolve()).then(() => {
      viewSignal.throwIfAborted();
      return fetchRead(context, op, args, viewSignal);
    });
    pendingReads.set(signal, result.catch(() => {}));
    return result;
  }

  async function fetchRead(context, op, args, viewSignal) {
    const start = performance.now();
    const options = { credentials: "same-origin", cache: "no-store", redirect: "error", signal: context.signal };
    const session = await fetch("/api/session", options);
    if (!session.ok) throw new ReadError(session);
    const { csrf } = await session.json();
    if (typeof csrf !== "string" || !csrf) throw new ReadError(session, "csrf");
    viewSignal.throwIfAborted();
    const result = await fetch("/api/explorer/read", {
      ...options,
      method: "POST",
      headers: { "Content-Type": "application/json", "X-CSRF-Token": csrf },
      body: JSON.stringify({ id: context.connection.id, op, args }),
    });
    const body = await (op === "batch.preview"
      ? result.text().then((json) => JSON.parse(json, preservePreviewInteger))
      : result.json()).catch(() => null);
    viewSignal.throwIfAborted();
    if (!result.ok) throw new ReadError(result, body?.error);
    const data = body?.data;
    if (typeof data?.status !== "string") throw new Error("Invalid mart response");
    const preview = op === "batch.preview" && data.status === "ok";
    const rows = data.marts ?? data.runs ?? data.latest;
    const count = preview ? ` · ${countFormat.format(previewRowCount(data, args.limit))}행`
      : Array.isArray(rows) ? ` · 응답 목록 ${countFormat.format(rows.length)}건` : "";
    const cap = preview && (data.limit_reached || data.has_more) ? " · 상한 도달" : "";
    const status = data.status === "ok" ? "" : ` · ${outcome(data)}`;
    context.setQueryStatus(`조회 ${new Date().toISOString()}${count} · ${Math.round(performance.now() - start)}ms${cap}${status}`);
    return data;
  }

  function preservePreviewInteger(_key, data, context) {
    return Number.isInteger(data) && !Number.isSafeInteger(data)
      ? context?.source ?? "정확한 정수 값을 표시할 수 없음"
      : data;
  }

  function showReadError(context, root, error) {
    const message = error instanceof ReadError ? error.message : "마트 정보를 불러올 수 없습니다.";
    root.replaceChildren(notice(message, "alert"));
    context.setQueryStatus(message);
  }

  function branch(label, key, state, children) {
    const node = element("details", "", "marts-branch");
    node.open = state.expandedNodes.has(key);
    node.append(element("summary", label), children);
    node.addEventListener("toggle", () => {
      if (!node.isConnected) return;
      if (node.open) state.expandedNodes.add(key);
      else state.expandedNodes.delete(key);
    });
    return node;
  }

  function objectList(objects, state) {
    const list = element("ul", "", "marts-list");
    const occurrences = new Map();
    for (const { name } of objects) occurrences.set(name, (occurrences.get(name) ?? 0) + 1);
    for (const object of objects) {
      const item = element("li");
      const control = button(object.name, () => {
        if (!state.openObjects.has(object.id)) state.openObjects.set(object.id, object);
        state.activeObjectId = object.id;
        state.events.dispatchEvent(new Event(changed));
      });
      control.dataset.martId = object.id;
      control.className = "marts-object";
      if (object.metadata) {
        const { operation, published_at, state: status } = object.metadata;
        const method = operation === "custom" ? "LLM SQL" : operation ? `범용 연산 · ${operation}` : missing;
        control.append(element("small",
          `${states.get(status) ?? missing} · ${method} · 갱신 ${elapsedSince(published_at)}`));
        if (occurrences.get(object.name) > 1) {
          control.append(element("small", `바인딩 ${object.args.binding_id}`));
        }
      }
      item.append(control);
      list.append(item);
    }
    return list;
  }

  function updateTreeSelection(root, state) {
    for (const control of root.querySelectorAll("[data-mart-id]")) {
      if (control.dataset.martId === state.activeObjectId) control.setAttribute("aria-current", "true");
      else control.removeAttribute("aria-current");
    }
  }

  function batchTree(root, data, state) {
    if (data.status !== "ok") {
      root.append(notice(outcome(data)));
      return;
    }
    const groups = new Map();
    for (const mart of data.marts) {
      const source = groups.get(mart.source_id) ?? [];
      source.push({
        id: JSON.stringify(["batch", mart.binding_id, mart.mart_id]),
        name: mart.mart_id,
        kind: "batch",
        args: { binding_id: mart.binding_id, mart_id: mart.mart_id },
        metadata: mart,
        view: "overview",
      });
      groups.set(mart.source_id, source);
    }
    const body = element("div");
    if (!groups.size) body.append(notice("등록된 배치 마트가 없습니다."));
    for (const [source, objects] of groups) {
      body.append(branch(`${value(source)} · 마트 (${objects.length})`,
        JSON.stringify(["mart-source", source]), state, objectList(objects, state)));
    }
    root.append(branch(`배치 마트 (${data.marts.length})`, "mart-batch", state, body));
  }

  function realtimeTree(root, data, state) {
    if (data.status === "not_installed") {
      root.append(notice("실시간 묶음 미설치"));
      for (const [id, object] of state.openObjects) {
        if (object.kind === "rt") state.openObjects.delete(id);
      }
      if (state.activeObjectId !== null && !state.openObjects.has(state.activeObjectId)) {
        state.activeObjectId = [...state.openObjects.keys()].at(-1) ?? null;
        state.events.dispatchEvent(new Event(changed));
      }
      return;
    }
    if (data.status !== "ok") root.append(notice(outcome(data)));
    if (!Array.isArray(data.marts)) return;
    const objects = data.marts.map((name) => ({
      id: JSON.stringify(["rt", name]), name, kind: "rt", args: { name }, view: "latest",
    }));
    const body = objects.length ? objectList(objects, state) : notice("등록된 실시간 마트가 없습니다.");
    root.append(branch(`실시간 마트 (${objects.length})`, "mart-rt", state, body));
  }

  function mountTree(context) {
    const { root, state, signal, connection } = context;
    const toolbar = element("div", "", "marts-toolbar");
    const sections = element("div");
    const refresh = button("새로 고침", load);
    toolbar.append(element("h3", "데이터 마트"), refresh);
    root.append(toolbar, sections);
    state.events.addEventListener(changed, () => updateTreeSelection(sections, state), { signal });
    load();

    async function load() {
      refresh.disabled = true;
      const list = element("div");
      sections.replaceChildren(list);
      try {
        if (connection.engine === "postgresql") {
          sections.append(notice(context.hasRealtime ? "실시간 마트를 보려면 등록된 ClickHouse 연결을 선택하세요."
                                                      : "실시간 묶음 미설치"));
          await loadList(list, "batch.list", batchTree);
        } else {
          await loadList(list, "rt.list", realtimeTree);
        }
      } finally {
        if (!signal.aborted) refresh.disabled = false;
      }
    }

    async function loadList(target, op, render) {
      target.append(notice(op === "batch.list" ? "배치 마트를 불러오는 중입니다." : "실시간 마트를 확인하는 중입니다."));
      try {
        const data = await read(context, op, {}, signal);
        if (signal.aborted) return;
        target.replaceChildren();
        render(target, data, state);
        updateTreeSelection(sections, state);
      } catch (error) {
        if (!signal.aborted) showReadError(context, target, error);
      }
    }
  }

  function showOverview(root, data) {
    const mart = data.mart;
    root.append(fields([
      ["마트 이름", mart.mart_id], ["소스", mart.source_id], ["원천 표", mart.source_table],
      ["바인딩", mart.binding_id], ["상태", states.get(mart.state)],
      ["행 수", data.row_count?.status === "ok" ? data.row_count.value : outcome(data.row_count)],
      ["게시 버전", mart.published_version], ["게시 세대", mart.published_generation],
      ["마지막 갱신 시각", mart.published_at],
      ["설명", data.description], ["한 행의 기준", data.grain],
      ["측정값", overviewList(data.measures)], ["차원", overviewList(data.dimensions)],
    ]));
  }

  function overviewList(items) {
    return Array.isArray(items) ? items.join(", ") || "없음" : items;
  }

  function martTable(title, headers, rows) {
    const wrapper = element("div", "", "marts-table");
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-label", title);
    const table = element("table");
    const head = table.createTHead().insertRow();
    for (const label of headers) {
      const column = element("th", label);
      column.scope = "col";
      head.append(column);
    }
    const body = table.createTBody();
    for (const row of rows) {
      const record = body.insertRow();
      for (const cell of row) record.insertCell().textContent = cell;
    }
    wrapper.append(table);
    return wrapper;
  }

  const columnRoles = new Map([["time", "시간"], ["dimension", "차원"], ["measure", "측정값"]]);

  function showStructure(root, data) {
    root.append(fields([["게시 테이블", `${data.relation.schema}.${data.relation.name}`]]));
    root.append(data.columns.length ? martTable("배치 마트 열 구조",
      ["열 이름", "자료형", "NULL 허용", "역할", "열 설명", "가림"],
      data.columns.map((column) => [
        column.name, column.type, value(column.nullable),
        columnRoles.get(column.role) ?? value(column.role),
        column.masked ? "가림" : value(column.description), value(column.masked),
      ])) : notice("표시할 열이 없습니다."));
  }

  function previewRowCount(data, requested = previewDefault) {
    return Math.min(data.rows.length, data.limit, requested, previewMax);
  }

  function showPreviewRows(root, data, requested) {
    const masked = new Set(data.masked_columns);
    const rows = data.rows.slice(0, previewRowCount(data, requested));
    if (!rows.length) {
      root.append(notice("표시할 행이 없습니다."));
      return;
    }
    root.append(martTable("배치 마트 데이터 미리보기",
      data.columns.map((name) => masked.has(name) ? `${name} (가림)` : name),
      rows.map((row) => data.columns.map((name) => {
        if (masked.has(name)) return "가림";
        if (!Object.hasOwn(row, name) || row[name] == null) return "NULL";
        return row[name] === "" ? '""' : value(row[name]);
      }))));
  }

  function previewField(label, control) {
    const field = element("label", label);
    field.append(control);
    return field;
  }

  function previewOptions(select, names, placeholder) {
    const previous = select.value;
    select.replaceChildren(new Option(placeholder, ""));
    for (const name of names) select.add(new Option(name, name));
    select.value = names.includes(previous) ? previous : "";
  }

  function mountPreview(root, context, key, signal) {
    const form = element("form", "", "marts-preview");
    form.method = "post";
    form.hidden = true;
    const controls = element("fieldset");
    const settings = element("div", "", "marts-preview-controls");
    const limit = element("input");
    limit.type = "number";
    limit.min = "1";
    limit.max = String(previewMax);
    limit.step = "1";
    limit.required = true;
    limit.value = String(previewDefault);
    const sort = element("select");
    const direction = element("select");
    direction.add(new Option("오름차순", "asc"));
    direction.add(new Option("내림차순", "desc"));
    settings.append(previewField("행 수", limit), previewField("정렬 열", sort),
      previewField("정렬 방향", direction));
    const filters = element("div");
    const actions = element("div", "", "marts-preview-controls");
    const add = button("필터 추가", addFilter);
    const submit = element("button", "미리보기 갱신");
    submit.type = "submit";
    actions.append(add, submit);
    controls.append(settings, filters, actions);
    form.append(notice(`기본 ${previewDefault}행, 최대 ${previewMax}행. 필터 값은 열의 텍스트 값과 정확히 일치해야 합니다.`),
      controls);
    const status = notice("");
    const result = element("div");
    root.replaceChildren(form, status, result);
    let visible = [];

    function updateControls() {
      previewOptions(sort, visible, "지정 안 함");
      direction.disabled = !sort.value;
      for (const select of filters.querySelectorAll("select")) previewOptions(select, visible, "열 선택");
      add.disabled = filters.childElementCount >= visible.length;
    }

    function addFilter() {
      const filter = element("div", "", "marts-preview-controls");
      const column = element("select");
      column.required = true;
      const exact = element("input");
      exact.type = "text";
      exact.autocomplete = "off";
      exact.spellcheck = false;
      const remove = button("필터 제거", () => {
        filter.remove();
        updateControls();
        add.focus();
      });
      filter.append(previewField("필터 열", column), previewField("일치 값", exact), remove);
      filters.append(filter);
      updateControls();
      column.focus();
    }

    sort.addEventListener("change", () => { direction.disabled = !sort.value; });
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      if (controls.disabled || signal.aborted || !form.reportValidity()) return;
      const values = new Map();
      for (const filter of filters.children) {
        const column = filter.querySelector("select").value;
        if (values.has(column)) {
          status.textContent = "같은 열의 필터는 한 번만 지정해 주세요.";
          return;
        }
        values.set(column, filter.querySelector("input").value);
      }
      const args = { ...key, limit: limit.valueAsNumber };
      if (sort.value) {
        args.sort_by = sort.value;
        args.descending = direction.value === "desc";
      }
      if (values.size) args.filters = Object.fromEntries(values);
      load(args);
    });

    async function load(args) {
      controls.disabled = true;
      status.textContent = "미리보기를 불러오는 중입니다.";
      result.replaceChildren();
      try {
        const data = await read(context, "batch.preview", args, signal);
        if (signal.aborted) return;
        if (data.status !== "ok") {
          form.hidden = true;
          status.textContent = outcome(data);
          return;
        }
        const masked = new Set(data.masked_columns);
        visible = data.columns.filter((name) => !masked.has(name));
        updateControls();
        form.hidden = false;
        const cap = data.limit_reached || data.has_more ? " · 상한 도달" : "";
        status.textContent = `${countFormat.format(previewRowCount(data, args.limit))}행 · 조회 한도 ${data.limit}행${cap}`;
        showPreviewRows(result, data, args.limit);
      } catch (error) {
        if (!signal.aborted) {
          status.textContent = "";
          showReadError(context, result, error);
        }
      } finally {
        if (!signal.aborted) controls.disabled = false;
      }
    }

    return load(key);
  }

  function codeBlock(text, sql = false) {
    const pre = element("pre", "", "marts-code");
    pre.tabIndex = 0;
    const code = element("code");
    if (sql) {
      const tokens = /--[^\r\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|\b(?:select|from|where|group|by|order|having|limit|offset|join|left|right|inner|outer|on|as|with|union|all|distinct|case|when|then|else|end|and|or|not|null|over|partition|asc|desc)\b/gi;
      let offset = 0;
      for (const token of text.matchAll(tokens)) {
        code.append(text.slice(offset, token.index), element("span", token[0], "marts-sql-token"));
        offset = token.index + token[0].length;
      }
      code.append(text.slice(offset));
    } else {
      code.textContent = text;
    }
    pre.append(code);
    return pre;
  }

  function configuration(label, data) {
    const panel = element("details", "", "marts-branch");
    panel.append(element("summary", label), data == null
      ? notice(missing) : codeBlock(JSON.stringify(data, null, 2)));
    return panel;
  }

  function showMethod(root, data) {
    const item = data.definition;
    const sql = data.kind === "approved_sql";
    root.append(fields([
      ["만든 방식", sql ? "LLM SQL" : "범용 연산"], ["연산", item.op],
      ["설정 출처", data.origin === "model_config" ? "모델 설정" : "소스 설정"],
      ["요청 문장", null], ["승인자", item.approved_by],
      ["승인 시각", item.approved_at], ["확인 번호", null],
    ]));
    if (sql) {
      root.append(element("h4", "승인된 SQL"), codeBlock(data.sql, true), fields([["SHA-256", data.sql_sha256]]));
    }
    root.append(configuration("마트 설정 원문", item), configuration("업무 정의", data.definitions));
  }

  function qualityFields(quality) {
    const recordedReason = quality.recorded_reason ?? (quality.passed === false ? missing : null);
    return [
      ["품질 검사", qualityLabel(quality.passed)], ["품질 검사 영수증", quality.status === "ok" ? "확인됨" : outcome(quality)],
      ...(recordedReason == null ? [] : [["기록된 원인", recordedReason]]),
      ["개별 점검 항목과 값", quality.individual_checks],
    ];
  }

  function showRuns(root, data, qualityOnly) {
    root.append(notice(data.scope === "published_head_only"
      ? "공유 바인딩에서 마트에 연결할 수 있는 현재 게시 실행만 표시합니다."
      : "수집 커밋 시각이 최신인 순서로 최대 20건을 표시합니다."));
    if (!data.runs.length) root.append(notice("표시할 실행 기록이 없습니다."));
    for (const run of data.runs) {
      const article = element("article", "", "marts-record");
      article.append(element("h4", value(run.generation)));
      if (!qualityOnly) {
        const interval = run.data_interval;
        article.append(fields([
          ["수집 커밋 시각", run.capture_committed_at],
          ["데이터 기간", interval?.status === "ok" ? `${interval.start} ~ ${interval.end}` : null],
          ["영향 날짜", run.affected_days],
          ["대기 키", run.pending_keys], ["게시 여부", run.published], ["게시 시각", run.published_at],
          ["시작 시각", run.started_at], ["종료 시각", run.ended_at],
          ["처리 행 수", run.processed_rows], ["지연", run.lag],
        ]));
        const references = element("details", "", "marts-branch");
        references.append(element("summary", "실행 참조"), fields([
          ["Silver 실행", run.silver_run], ["Silver 참조", run.silver_ref],
          ["후보 참조", run.candidate_ref], ["점검 참조", run.quality_ref], ["게시 참조", run.publish_ref],
        ]));
        article.append(references);
      }
      article.append(fields(qualityFields(qualityOnly ? run : run.quality)));
      root.append(article);
    }
  }

  const windowStates = new Map([["provisional", "잠정"], ["final", "확정"]]);

  function showRealtime(root, data) {
    const rules = data.rules;
    if (rules) {
      root.append(element("h4", "집계 규칙"), fields([
        ["창 크기", `${rules.window_seconds}초`], ["허용 지연", `${rules.allowed_lateness_seconds}초`],
        ["차원", rules.dimensions.join(", ") || "없음"], ["측정값", rules.measures.join(", ")],
        ["순위 기준", rules.ranking?.join(", ") ?? "해당 없음"],
      ]));
    }
    if (data.status !== "ok") root.append(notice(outcome(data)));
    if (data.status !== "ok" && !rules) return;
    root.append(element("h4", "최신 창 (UTC)"), fields([
      ["최신 창 시작", timestamp(data.latest_window_start)],
      ["최신 창 상태", data.latest?.map((window) => windowStates.get(window.status)).join(", ")],
    ]));
    for (const [key, label] of windowStates) {
      const window = data[key];
      root.append(element("h4", `최신 ${label} 창 (UTC)`), window ? fields([
        ["창 시작", timestamp(window.window_start)], ["창 종료", timestamp(window.window_end)],
        ["갱신 시각", timestamp(window.updated_at)], ["작업 버전", window.job_version],
      ]) : notice("창 기록이 없습니다."));
    }
  }

  function mountDetails(context) {
    const { root, state, signal } = context;
    const open = element("div", "", "marts-open");
    const toolbar = element("div", "", "marts-toolbar");
    const heading = element("h3", "마트 상세");
    const close = button("닫기", closeObject);
    close.setAttribute("aria-label", "선택한 마트 닫기");
    toolbar.append(heading, close);
    const navigation = element("div", "", "marts-actions");
    navigation.setAttribute("role", "group");
    navigation.setAttribute("aria-label", "마트 상세 메뉴");
    const content = element("div");
    const retry = button("상세 다시 조회", load);
    root.append(open, toolbar, navigation, content, retry);

    let request;
    let activeId;
    state.events.addEventListener(changed, render, { signal });
    render();

    function closeObject() {
      state.openObjects.delete(state.activeObjectId);
      state.activeObjectId = [...state.openObjects.keys()].at(-1) ?? null;
      state.events.dispatchEvent(new Event(changed));
      if (state.activeObjectId) open.lastElementChild?.focus();
      else heading.focus();
    }

    function render() {
      const selected = state.openObjects.get(state.activeObjectId);
      open.replaceChildren();
      for (const object of state.openObjects.values()) {
        const control = button(object.name, () => {
          state.activeObjectId = object.id;
          state.events.dispatchEvent(new Event(changed));
          [...open.children].find((node) => node.dataset.objectId === object.id)?.focus();
        });
        control.dataset.objectId = object.id;
        if (object.kind === "batch") control.title = `바인딩 ${object.args.binding_id}`;
        control.setAttribute("aria-pressed", String(object === selected));
        open.append(control);
      }
      if (activeId === state.activeObjectId) return;
      activeId = state.activeObjectId;
      heading.textContent = selected?.name ?? "마트 상세";
      heading.tabIndex = -1;
      close.hidden = !selected;
      retry.hidden = !selected;
      navigation.replaceChildren();
      navigation.hidden = selected?.kind !== "batch";
      if (selected?.kind === "batch") {
        for (const [view, [label]] of batchViews) {
          const control = button(label, () => {
            if (selected.view === view) return;
            selected.view = view;
            selectView(view);
            load();
          });
          control.dataset.view = view;
          navigation.append(control);
        }
        selectView(selected.view);
      }
      load();
    }

    function selectView(view) {
      for (const control of navigation.children) {
        control.setAttribute("aria-pressed", String(control.dataset.view === view));
      }
    }

    async function load() {
      request?.abort();
      const selected = state.openObjects.get(state.activeObjectId);
      if (!selected) {
        content.replaceChildren(notice("트리에서 마트를 선택해 주세요."));
        return;
      }
      request = new AbortController();
      const readSignal = AbortSignal.any([signal, request.signal]);
      const view = selected.view;
      retry.disabled = true;
      content.replaceChildren(notice("마트 상세를 불러오는 중입니다."));
      try {
        if (selected.kind === "batch" && view === "preview") {
          await mountPreview(content, context, selected.args, readSignal);
          return;
        }
        const data = await read(context, `${selected.kind}.${view}`, selected.args, readSignal);
        if (readSignal.aborted) return;
        content.replaceChildren();
        if (selected.kind === "rt") showRealtime(content, data);
        else if (data.status !== "ok") content.append(notice(outcome(data)));
        else batchViews.get(view)[1](content, data);
      } catch (error) {
        if (!readSignal.aborted) showReadError(context, content, error);
      } finally {
        if (!readSignal.aborted) retry.disabled = false;
      }
    }
  }

  window.DBExplorer.registerPanes("mart", { tree: mountTree, details: mountDetails });
})();
