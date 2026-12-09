(() => {
  "use strict";

  const batchViews = new Map([
    ["overview", ["개요", showOverview]],
    ["structure", ["구조", showStructure]],
    ["preview", ["데이터"]],
    ["method", ["만든 방법", showMethod]],
    ["build_sql", ["생성 SQL", showBuildSql]],
    ["lineage", ["원천 계보", showLineage]],
    ["history", ["갱신 기록", (root, data) => showRuns(root, data, false)]],
    ["quality", ["점검 결과", (root, data) => showRuns(root, data, true)]],
    ["examples", ["Slack 연결", showExamples]],
  ]);
  const realtimeViews = new Map([
    ["latest", ["집계 규칙", showRealtime]],
    ["preview", ["데이터"]],
    ["examples", ["Slack 연결", showExamples]],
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
    ["count_query_failed", "실시간 마트의 행 수 조회에 실패했습니다."],
    ["invalid_count_data", "실시간 마트의 행 수가 유효하지 않습니다."],
    ["masked_window_metadata", "설치 설정에서 창 상태 또는 시각을 가렸습니다."],
    ["unknown_mart", "등록된 실시간 마트를 찾을 수 없습니다."],
  ]);
  const changed = "mart-selection-changed";
  const modeChange = "explorer:mode-change";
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
    const isPreview = op.endsWith(".preview") || op === "batch.simple_preview";
    const body = await (isPreview
      ? result.text().then((json) => JSON.parse(json, preservePreviewInteger))
      : result.json()).catch(() => null);
    viewSignal.throwIfAborted();
    if (!result.ok) throw new ReadError(result, body?.error);
    const data = body?.data;
    if (typeof data?.status !== "string") throw new Error("Invalid mart response");
    const preview = isPreview && data.status === "ok";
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

  function objectList(objects, state, { expert = true, all = objects } = {}) {
    const list = element("ul", "", "marts-list");
    const occurrences = new Map();
    for (const { name } of all) occurrences.set(name, (occurrences.get(name) ?? 0) + 1);
    for (const object of objects) {
      const item = element("li");
      const control = button(object.name, () => {
        if (!state.openObjects.has(object.id)) state.openObjects.set(object.id, object);
        state.activeObjectId = object.id;
        state.events.dispatchEvent(new Event(changed));
      });
      control.dataset.martId = object.id;
      control.className = "marts-object";
      if (expert && object.metadata) {
        const { operation, published_at, state: status } = object.metadata;
        const method = operation === "custom" ? "LLM SQL" : operation ? `범용 연산 · ${operation}` : missing;
        control.append(element("small",
          `${states.get(status) ?? missing} · ${method} · 갱신 ${elapsedSince(published_at)}`));
      }
      if (object.metadata && occurrences.get(object.name) > 1) {
        control.append(element("small", ` · ${object.args.binding_id}`, "marts-disambiguation"));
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

  function batchObjects(marts) {
    return marts.map((mart) => ({
      id: JSON.stringify(["batch", mart.binding_id, mart.mart_id]),
      name: mart.mart_id,
      kind: "batch",
      args: { binding_id: mart.binding_id, mart_id: mart.mart_id },
      metadata: mart,
      view: "overview",
    }));
  }

  function batchTree(root, objects, state) {
    const groups = new Map();
    for (const object of objects) {
      const source = object.metadata.source_id;
      if (!groups.has(source)) groups.set(source, []);
      groups.get(source).push(object);
    }
    const body = element("div");
    for (const [source, marts] of groups) {
      body.append(branch(`${value(source)} · 마트 (${marts.length})`,
        JSON.stringify(["mart-source", source]), state, objectList(marts, state, { all: objects })));
    }
    root.append(branch(`배치 마트 (${objects.length})`, "mart-batch", state, body));
  }

  function realtimeObjects(names) {
    return names.map((name) => ({
      id: JSON.stringify(["rt", name]), name, kind: "rt", args: { name }, view: "latest",
    }));
  }

  function mountTree(context) {
    const { root, state, signal, connection } = context;
    const toolbar = element("div", "", "marts-toolbar");
    const sections = element("div");
    const refresh = button("새로 고침", load);
    const search = element("input");
    search.type = "search";
    search.placeholder = "마트 찾기";
    search.setAttribute("aria-label", "마트 찾기");
    toolbar.append(search, refresh);
    root.append(toolbar, sections);
    const batch = connection.engine === "postgresql";
    let expert = context.expertMode;
    let data;
    refresh.hidden = !expert;
    state.events.addEventListener(modeChange, (event) => {
      expert = event.detail;
      if (data) paint();
    }, { signal });
    state.events.addEventListener(changed, () => updateTreeSelection(sections, state), { signal });
    search.addEventListener("input", () => { if (data) paint(); }, { signal });
    load();

    async function load() {
      refresh.disabled = true;
      sections.replaceChildren(notice("마트를 불러오는 중입니다."));
      try {
        data = await read(context, batch ? "batch.list" : "rt.list", {}, signal);
        if (!signal.aborted) paint();
      } catch (error) {
        if (!signal.aborted) {
          data = null;
          refresh.hidden = false;
          showReadError(context, sections, error);
        }
      } finally {
        if (!signal.aborted) refresh.disabled = false;
      }
    }

    function paint() {
      const query = search.value.trim().toLocaleLowerCase();
      const marts = data.marts ?? [];
      const all = batch ? batchObjects(marts) : realtimeObjects(marts);
      const objects = all.filter(({ name }) => name.toLocaleLowerCase().includes(query));
      // A publication can arrive after any successful batch list, even when older marts already exist.
      refresh.hidden = !batch && !expert && data.status === "ok";
      sections.replaceChildren();
      if (data.status !== "ok") sections.append(notice(outcome(data)));
      if (batch && data.stage2_unpublished === true && !query) {
        sections.append(notice("아직 게시본이 없는 Stage2 마트가 있습니다."));
      }
      if (data.status === "ok" || objects.length) {
        if (!objects.length) {
          if (query || data.stage2_unpublished !== true) {
            sections.append(notice(query ? "일치하는 마트가 없습니다." : "등록된 마트가 없습니다."));
          }
        } else if (!expert) {
          objects.sort((a, b) => a.name.localeCompare(b.name, "ko"));
          sections.append(objectList(objects, state, { expert, all }));
        } else if (batch) {
          batchTree(sections, objects, state);
        } else {
          sections.append(branch(`실시간 마트 (${objects.length})`, "mart-rt", state, objectList(objects, state)));
        }
      }
      if (batch && !context.hasRealtime) {
        sections.append(notice("실시간 묶음 미설치"));
      }
      updateTreeSelection(sections, state);
    }
  }

  function showOverview(root, data) {
    const mart = data.mart;
    root.append(fields([
      ["마트 이름", mart.mart_id], ["소스", mart.source_id], ["원천 표", mart.source_table],
      ["바인딩", mart.binding_id], ["상태", states.get(mart.state)],
      ["행 수", data.row_count?.status === "ok" ? data.row_count.value : outcome(data.row_count)],
      ["게시 버전", mart.published_version], ["게시 세대", mart.published_generation],
      ["마지막 갱신 시각", mart.published_at], ["게시 버전 점검", qualityLabel(mart.published_quality_passed)],
      ["설명", data.description], ["한 행의 기준", data.grain],
      ["측정값", overviewList(data.measures)], ["차원", overviewList(data.dimensions)],
    ]));
  }

  function overviewList(items) {
    return Array.isArray(items) ? items.join(", ") || "없음" : items;
  }

  function martTable(title, headers, rows, paintHeader) {
    const wrapper = element("div", "", "marts-table");
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-label", title);
    const table = element("table");
    const head = table.createTHead().insertRow();
    for (const label of headers) {
      const column = element("th", label);
      column.scope = "col";
      paintHeader?.(column, label);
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

  function showLineage(root, data) {
    const nodes = element("ul");
    for (const edge of data.edges) {
      const from = edge.from_column ? `${edge.from}.${edge.from_column}` : edge.from;
      const to = edge.to_column ? `${edge.to}.${edge.to_column}` : edge.to;
      nodes.append(element("li", `${from} → ${to}`));
    }
    const gaps = new Map([
      ["bronze_lineage_missing", "브론즈 계보"], ["silver_lineage_missing", "실버 계보"],
      ["mart_input_reference_unresolved", "마트 입력 참조"],
      ["measure_source_reference_missing", "측정값의 원천 참조"],
      ["source_relationships_missing", "원천 테이블 간 관계"],
    ]);
    root.append(nodes);
    if (data.missing.length) root.append(notice(`정보 없음 · ${data.missing.map((key) => gaps.get(key)).join(", ")}`));
  }

  function showExamples(root, data) {
    root.append(fields([["등록된 지표", overviewList(data.measures)]]));
    const list = element("ul");
    for (const question of data.examples) {
      const item = element("li", question);
      const status = element("span");
      status.setAttribute("role", "status");
      const copy = button("복사", async () => {
        try {
          await navigator.clipboard.writeText(question);
          status.textContent = "복사했습니다.";
        } catch {
          status.textContent = "복사할 수 없습니다.";
        }
      });
      item.append(" ", copy, " ", status);
      list.append(item);
    }
    root.append(list);
  }

  function previewRowCount(data, requested = previewDefault) {
    return Math.min(data.rows.length, data.limit, requested, previewMax);
  }

  function showPreviewRows(root, data, requested, args, sortBy) {
    const masked = new Set(data.masked_columns);
    const rows = data.rows.slice(0, previewRowCount(data, requested));
    if (!rows.length) {
      root.append(notice("표시할 행이 없습니다."));
      return;
    }
    root.append(martTable("마트 데이터 미리보기", data.columns,
      rows.map((row) => data.columns.map((name) => {
        if (masked.has(name)) return "가림";
        if (!Object.hasOwn(row, name) || row[name] == null) return "NULL";
        return row[name] === "" ? '""' : value(row[name]);
      })), (header, name) => {
        if (masked.has(name)) {
          header.textContent = `${name} (가림)`;
          return;
        }
        const active = args.sort_by === name;
        header.setAttribute("aria-sort", active ? (args.descending ? "descending" : "ascending") : "none");
        const control = button(name + (active ? (args.descending ? " ▼" : " ▲") : ""),
          () => sortBy(name, active && !args.descending));
        control.dataset.sortBy = name;
        header.replaceChildren(control);
      }));
  }

  function showBatchChart(root, data) {
    const masked = new Set(data.masked_columns);
    const measure = ["event_count", "amount_minor_sum"]
      .find((column) => !masked.has(column) && data.rows.some((row) => Number.isSafeInteger(row[column])));
    if (!measure) return;
    const dated = !masked.has("event_day");
    const points = data.rows.filter((row) => Number.isSafeInteger(row[measure]));
    if (dated) points.sort((a, b) => a.event_day.localeCompare(b.event_day));
    const dates = dated ? points.map((row) => Date.parse(row.event_day)) : [];
    const line = dates.length > 1 && dates.every(Number.isFinite) && dates[0] < dates.at(-1);
    const canvas = element("canvas", "", "marts-chart");
    canvas.width = 640;
    canvas.height = 160;
    canvas.setAttribute("role", "img");
    canvas.setAttribute("aria-label", `현재 페이지의 ${measure} ${line ? "꺾은선" : "막대"} 차트`);
    const chart = canvas.getContext("2d");
    if (!chart) return;
    const values = points.map((row) => row[measure]);
    const min = Math.min(0, ...values);
    const max = Math.max(0, ...values);
    const plotWidth = canvas.width - 20;
    const y = (value) => 150 - (value - min) / (max - min || 1) * 140;
    const step = plotWidth / values.length;
    const color = getComputedStyle(root).getPropertyValue("--action").trim();
    chart.strokeStyle = chart.fillStyle = color;
    chart.beginPath();
    chart.moveTo(10, y(0));
    chart.lineTo(canvas.width - 10, y(0));
    chart.stroke();
    if (line) chart.beginPath();
    for (const [index, value] of values.entries()) {
      if (line) {
        const x = 10 + plotWidth * (dates[index] - dates[0]) / (dates.at(-1) - dates[0]);
        if (index === 0) chart.moveTo(x, y(value));
        else chart.lineTo(x, y(value));
      } else {
        chart.fillRect(10 + index * step, Math.min(y(value), y(0)), step * .8, Math.abs(y(0) - y(value)));
      }
    }
    if (line) chart.stroke();
    const figure = element("figure", "", "marts-figure");
    figure.append(element("figcaption", `현재 페이지 · ${measure}`), canvas);
    root.append(figure);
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

  function mountPreview(root, context, selected, expert, signal) {
    const { args: key, kind } = selected;
    const op = kind === "batch" && !expert ? "batch.simple_preview" : `${kind}.preview`;
    const form = element("form", "", "marts-preview");
    form.method = "post";
    form.hidden = true;
    const controls = element("fieldset");
    const settings = element("div", "", "marts-preview-controls");
    const search = element("input");
    search.type = "search";
    search.maxLength = 256;
    search.autocomplete = "off";
    const submit = element("button", "검색");
    submit.type = "submit";
    settings.append(previewField("데이터 검색", search), submit);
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
    const filters = element("div");
    const actions = element("div", "", "marts-preview-controls");
    const add = button("필터 추가", addFilter);
    if (expert) {
      submit.textContent = "미리보기 갱신";
      settings.append(previewField("행 수", limit), previewField("정렬 열", sort),
        previewField("정렬 방향", direction));
      actions.append(add);
      controls.append(notice(`필터 값은 열의 텍스트 값과 정확히 일치해야 합니다. 최대 ${previewMax}행.`),
        settings, filters, actions);
    } else {
      controls.append(settings);
    }
    form.append(controls);
    const publication = notice("");
    publication.hidden = expert;
    const status = notice("");
    const result = element("div");
    const pager = element("div", "", "marts-preview-controls");
    pager.setAttribute("role", "group");
    pager.setAttribute("aria-label", "데이터 페이지");
    pager.hidden = true;
    const previous = button("이전", () => load({ ...page, offset: Math.max(0, page.offset - pageSize) }));
    const next = button("다음", () => load({ ...page, offset: page.offset + pageSize }));
    const retry = button("다시 시도", () => load(attempt));
    retry.hidden = true;
    pager.append(previous, next);
    root.replaceChildren(publication, form, status, result, pager, retry);
    let visible = [];
    let page = { ...key, offset: 0, search: "" };
    let attempt = page;
    let pageSize = previewDefault;
    function updateControls() {
      previewOptions(sort, visible, "지정 안 함");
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
      const args = { ...key, offset: 0, search: search.value };
      if (expert) args.limit = limit.valueAsNumber;
      const sortBy = expert ? sort.value : page.sort_by;
      if (sortBy) {
        args.sort_by = sortBy;
        args.descending = expert ? direction.value === "desc" : page.descending;
      }
      if (values.size) args.filters = Object.fromEntries(values);
      load(args);
    });

    async function load(args, focusColumn) {
      if (controls.disabled || signal.aborted) return;
      attempt = args;
      controls.disabled = true;
      retry.hidden = true;
      previous.disabled = true;
      next.disabled = true;
      status.textContent = "미리보기를 불러오는 중입니다.";
      result.replaceChildren();
      try {
        const data = await read(context, op, args, signal);
        if (signal.aborted) return;
        if (!expert && kind === "batch") {
          const current = data.publication;
          const time = current?.published_at;
          publication.textContent = `마지막 갱신 ${time ? `${elapsedSince(time)} (${time})` : missing} · 점검 ${qualityLabel(current?.quality_passed)}`;
          publication.title = current?.quality_ref ? `ctl.refresh_run · ${current.quality_ref}` : "";
        }
        if (data.status !== "ok") {
          form.hidden = true;
          pager.hidden = true;
          status.textContent = outcome(data);
          retry.hidden = data.status === "missing";
          return;
        }
        page = args;
        pageSize = data.limit;
        const masked = new Set(data.masked_columns);
        visible = data.columns.filter((name) => !masked.has(name));
        updateControls();
        sort.value = args.sort_by ?? "";
        direction.disabled = !sort.value;
        direction.value = args.descending ? "desc" : "asc";
        form.hidden = false;
        pager.hidden = false;
        previous.disabled = args.offset === 0;
        next.disabled = !data.has_more || !Number.isSafeInteger(args.offset + pageSize);
        const count = previewRowCount(data, args.limit);
        const range = count ? `${countFormat.format(args.offset + 1)}~${countFormat.format(args.offset + count)}행`
          : "0행";
        const cap = data.limit_reached || data.has_more ? " · 상한 도달" : "";
        const estimate = data.estimated_rows == null ? "" : ` / 약 ${countFormat.format(data.estimated_rows)}행`;
        status.textContent = expert ? `${range} · 조회 한도 ${data.limit}행${cap}` : range + estimate;
        showPreviewRows(result, data, args.limit, args, (name, descending) => {
          load({ ...page, offset: 0, sort_by: name, descending }, name);
        });
        if (expert && kind === "batch") showBatchChart(result, data);
        if (focusColumn) {
          [...result.querySelectorAll("[data-sort-by]")]
            .find((control) => control.dataset.sortBy === focusColumn)?.focus();
        }
      } catch (error) {
        if (!signal.aborted) {
          status.textContent = "";
          showReadError(context, result, error);
          retry.hidden = false;
        }
      } finally {
        if (!signal.aborted) controls.disabled = false;
      }
    }

    const firstPage = load(page);
    if (!expert && kind === "rt") {
      // Preview and metadata use the same exclusive database lease.
      firstPage.then(() => {
        if (signal.aborted) return null;
        return read(context, "rt.latest", key, signal);
      }).then((data) => {
        if (!data || signal.aborted) return;
        const states = data.latest?.map((window) => windowStates.get(window.status));
        const windowSummary = states?.length
          ? `${states.join(" / ")} · 기준 시각 ${timestamp(data.latest_window_start)}`
          : `기준 시각 · ${outcome(data)}`;
        publication.textContent = data.row_count
          ? `정확한 행 수 ${realtimeRowCount(data.row_count)} · ${windowSummary}`
          : windowSummary;
      }).catch((error) => {
        if (!signal.aborted) showReadError(context, publication, error);
      });
    }
    return firstPage;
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

  function showBuildSql(root, data, context, mart, signal) {
    if (!data.full && !data.incremental) {
      const unrecorded = ["unpublished", "execution_receipt_missing"].includes(data.reason);
      root.append(notice(data.status === "missing" && !unrecorded
        ? "게시 SQL의 출처를 검증할 수 없습니다." : outcome(data)));
      return;
    }
    root.append(fields([["게시 버전", data.published_version], ["게시 세대", data.published_generation],
      ["생성 방식", data.kind === "approved_sql" ? "LLM 승인 SQL" : "범용 연산"],
      ["갱신 방식", data.refresh_mode === "incremental" ? "증분" : "전체"]]));
    statement("전체 생성 SQL", data.full);
    if (data.incremental) {
      statement("증분 생성 SQL", data.incremental);
      root.append(fields([["증분 적용 날짜 (UTC)", overviewList(data.incremental.affected_days)]]));
    }
    if (data.cross_validation) statement("교차 검증 SQL", data.cross_validation);
    if (typeof data.config === "string") {
      const config = element("details", "", "marts-branch");
      config.append(element("summary", "승인된 설정 원문"), codeBlock(data.config));
      root.append(config);
    }

    function statement(title, record) {
      root.append(element("h4", title));
      if (record?.status !== "ok") {
        root.append(notice(missing));
        return;
      }
      // Render captured text as data and copy precisely those bytes after UTF-8 decoding.
      const status = element("span");
      status.setAttribute("role", "status");
      const copy = button(`${title} 복사`, async () => {
        try {
          await navigator.clipboard.writeText(record.sql);
          status.textContent = "복사했습니다.";
        } catch {
          status.textContent = "복사할 수 없습니다.";
        }
      });
      const summary = record.summary;
      const expr = (item) => `${item.scope ? `${item.scope}: ` : ""}${item.expression}`;
      const sources = fields([["원본 테이블", summary.sources.length ? null : missing]]);
      if (summary.sources.length) {
        const list = element("ul");
        for (const relation of summary.sources) {
          const item = element("li");
          const follow = data.dialect === "postgresql" && typeof relation === "string" && relation === mart.source_table
            ? context.sourceLink(mart.source_id, relation, signal)
            : "등록된 운영 원본 테이블과 일치하지 않습니다.";
          if (typeof follow === "function") {
            const status = element("span");
            status.setAttribute("role", "status");
            const control = button(relation, async () => {
              if (control.disabled || signal.aborted) return;
              control.disabled = true;
              status.textContent = " 운영 카탈로그를 확인하는 중입니다.";
              const reason = await follow();
              if (signal.aborted) return;
              control.disabled = false;
              status.textContent = reason ? ` ${reason}` : "";
              if (reason && document.activeElement === document.body) control.focus();
            });
            item.append(control, status);
          } else {
            item.textContent = `${relation} · ${follow}`;
          }
          list.append(item);
        }
        sources.lastElementChild.replaceChildren(list);
      }
      root.append(element("h5", "조인·집계 요약"), sources, fields([
          ["조인 종류 및 키", overviewList(summary.joins.map((join) => `${join.type} ${join.relation} ON ${join.condition}`))],
          ["조건", overviewList(summary.conditions.map(expr))],
          ["GROUP BY", overviewList(summary.group_by.map(expr))],
          ["계산 값", overviewList(summary.measures.map((measure) => `${measure.name ? `${measure.name} = ` : ""}${expr(measure)}`))],
        ]), codeBlock(record.sql, true), copy, status, fields([["SHA-256", record.sql_sha256]]));
    }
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

  function realtimeRowCount(count) {
    if (count?.status === "ok" && typeof count.value === "string" && /^[0-9]{1,20}$/.test(count.value)) {
      return `${countFormat.format(BigInt(count.value))}행`;
    }
    return outcome(count);
  }

  function showRealtime(root, data) {
    if (data.row_count) root.append(fields([["정확한 행 수", realtimeRowCount(data.row_count)]]));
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
    let expert = context.expertMode;
    state.events.addEventListener(changed, () => render(), { signal });
    state.events.addEventListener(modeChange, (event) => {
      expert = event.detail;
      render(true);
    }, { signal });
    render();

    function closeObject() {
      state.openObjects.delete(state.activeObjectId);
      state.activeObjectId = [...state.openObjects.keys()].at(-1) ?? null;
      state.events.dispatchEvent(new Event(changed));
      if (state.activeObjectId) open.lastElementChild?.focus();
      else heading.focus();
    }

    function render(force = false) {
      const selected = state.openObjects.get(state.activeObjectId);
      open.replaceChildren();
      open.hidden = !expert;
      if (expert) {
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
      }
      if (!force && activeId === state.activeObjectId) return;
      activeId = state.activeObjectId;
      heading.textContent = selected?.name ?? "마트 상세";
      heading.tabIndex = -1;
      close.hidden = !expert || !selected;
      retry.hidden = !expert || !selected;
      navigation.replaceChildren();
      navigation.hidden = !expert || !selected;
      if (expert && selected) {
        const views = selected.kind === "batch" ? batchViews : realtimeViews;
        for (const [view, [label]] of views) {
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
        content.replaceChildren(notice("마트를 선택해 주세요."));
        return;
      }
      request = new AbortController();
      const readSignal = AbortSignal.any([signal, request.signal]);
      const view = expert ? selected.view : "preview";
      retry.hidden = !expert || view === "preview";
      retry.disabled = true;
      content.replaceChildren(notice("마트 상세를 불러오는 중입니다."));
      try {
        if (view === "preview") {
          await mountPreview(content, context, selected, expert, readSignal);
          return;
        }
        const data = await read(context, `${selected.kind}.${view}`, selected.args, readSignal);
        if (readSignal.aborted) return;
        content.replaceChildren();
        if (selected.kind === "rt" && view === "latest") showRealtime(content, data);
        else if (view === "build_sql") showBuildSql(content, data, context, selected.metadata, readSignal);
        else if (data.status !== "ok" && !(view === "lineage" && data.status === "partial")) {
          content.append(notice(outcome(data)));
        } else {
          (selected.kind === "batch" ? batchViews : realtimeViews).get(view)[1](content, data);
        }
      } catch (error) {
        if (!readSignal.aborted) showReadError(context, content, error);
      } finally {
        if (!readSignal.aborted) retry.disabled = false;
      }
    }
  }

  window.DBExplorer.registerPanes("mart", { tree: mountTree, details: mountDetails });
})();
