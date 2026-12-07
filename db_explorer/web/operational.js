(() => {
  "use strict";

  const DEFAULT_ROWS = 20;
  const MAX_ROWS = 200;
  const MAX_REQUEST_BYTES = 4096;
  const MAX_SEARCH_LENGTH = 256;
  const OBJECT_CHANGE = "operational:object-change";
  const MODE_CHANGE = "explorer:mode-change";
  const groups = new Map([
    ["tables", "표"], ["views", "뷰"], ["functions", "함수"], ["procedures", "프로시저"],
  ]);
  const kinds = new Map([
    ["schema", "스키마"], ["table", "표"], ["view", "뷰"], ["function", "함수"],
    ["procedure", "프로시저"],
  ]);
  const errors = new Map([
    ["forbidden", "로그인 상태와 DB 탐색 권한을 확인해 주세요."],
    ["csrf", "세션을 확인할 수 없습니다. 다시 시도해 주세요."],
    ["connection_required", "DB에 다시 연결해 주세요."],
    ["connection_failed", "DB에 연결할 수 없습니다. 다시 연결해 주세요."],
    ["connection_busy", "다른 연결 요청이 처리 중입니다. 잠시 후 다시 시도해 주세요."],
    ["unknown_target", "등록된 연결을 찾을 수 없습니다. 연결 목록을 새로고침해 주세요."],
    ["not_configured", "이 설치에서 카탈로그 조회를 사용할 수 없습니다."],
    ["permission_denied", "이 개체를 조회할 권한이 없습니다."],
    ["timeout", "조회 시간이 초과되었습니다."],
    ["object_changed", "개체가 변경되었습니다. 트리를 새로고침해 주세요."],
    ["object_not_found", "개체를 찾을 수 없습니다. 트리를 새로고침해 주세요."],
    ["unknown_object", "개체를 찾을 수 없습니다. 트리를 새로고침해 주세요."],
    ["preview_unavailable", "이 개체의 데이터 미리보기를 사용할 수 없습니다."],
    ["definition_unavailable", "이 개체의 카탈로그 정의를 사용할 수 없습니다."],
    ["relationships_unavailable", "이 개체의 관계를 조회할 수 없습니다."],
    ["stats_unavailable", "이 개체의 통계를 조회할 수 없습니다."],
    ["exact_count_unavailable", "이 개체는 정확한 행 수 조회를 지원하지 않습니다."],
    ["invalid_sort", "선택한 열을 정렬할 수 없습니다. 다른 열을 선택해 주세요."],
    ["invalid_filter", "이 필터를 사용할 수 없습니다. 열과 값을 확인해 주세요."],
    ["invalid_limit", "행 수는 1 이상의 정수로 입력해 주세요."],
  ]);
  const unavailable = new Set([
    "not_configured", "preview_unavailable", "definition_unavailable", "relationships_unavailable",
    "stats_unavailable",
  ]);
  const pendingReads = new WeakMap();
  const formatNumber = new Intl.NumberFormat("ko-KR");
  const compareNames = new Intl.Collator("ko-KR").compare;

  function node(tag, attributes = {}, text = "") {
    const element = document.createElement(tag);
    for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
    element.textContent = text;
    return element;
  }

  function button(text, action, attributes = {}) {
    const control = node("button", { type: "button", ...attributes }, text);
    if (action) control.addEventListener("click", action);
    return control;
  }

  function notice(text = "", role = "status") {
    return node("p", { class: "operational-notice", role }, text);
  }

  function labelOf(object, qualified = false) {
    const prefix = qualified && object.schema ? `${object.schema}.` : "";
    const signature = object.identity_arguments == null ? "" : `(${object.identity_arguments})`;
    return prefix + object.name + signature;
  }

  function selectObject(state, object, focus) {
    const entry = state.openObjects.get(object.id);
    if (!entry) state.openObjects.set(object.id, { object });
    else if (object.catalog_kind && !entry.object.catalog_kind) entry.object = object;
    else if (state.activeObjectId === object.id && !focus) return;
    state.activeObjectId = object.id;
    if (object.kind === "table") state.lastTableId = object.id;
    state.events.dispatchEvent(new CustomEvent(OBJECT_CHANGE, { detail: focus }));
  }

  function selectedEntry(state, simple) {
    const entry = state.openObjects.get(state.activeObjectId);
    if (!simple || entry?.object.kind === "table") return entry;
    return state.openObjects.get(state.lastTableId)
      || Array.from(state.openObjects.values()).findLast(({ object }) => object.kind === "table");
  }

  function inMode(mountPane) {
    return (context) => {
      const { root, signal, state, expertMode } = context;
      let view;
      function mount(expert) {
        view?.abort();
        view = new AbortController();
        root.replaceChildren();
        mountPane({ ...context, simple: !expert, readSignal: signal,
          signal: AbortSignal.any([signal, view.signal]) });
      }
      state.events.addEventListener(MODE_CHANGE, (event) => mount(event.detail), { signal });
      mount(expertMode);
    };
  }

  class ReadError extends Error {
    constructor(code) {
      super(errors.get(code) || "카탈로그를 조회할 수 없습니다.");
      this.code = code;
    }
  }

  function read(context, op, args, viewSignal = context.signal, clamped = false) {
    const { connection, readSignal: signal, setQueryStatus } = context;
    // Finish requests on the lease in order. A pane change can discard a result
    // even when the backend still needs to finish the read.
    const result = (pendingReads.get(signal) || Promise.resolve()).then(async () => {
      viewSignal.throwIfAborted();
      signal.throwIfAborted();
      const options = { credentials: "same-origin", cache: "no-store", redirect: "error", signal };
      const start = performance.now();
      try {
        const session = await fetch("/api/session", options);
        if (!session.ok) throw new ReadError(session.status === 403 ? "forbidden" : "csrf");
        const { csrf } = await session.json();
        if (typeof csrf !== "string" || !csrf) throw new ReadError("csrf");
        viewSignal.throwIfAborted();
        const response = await fetch("/api/explorer/read", {
          ...options,
          method: "POST",
          headers: { "Content-Type": "application/json", "X-CSRF-Token": csrf },
          body: JSON.stringify({ id: connection.id, op, args }),
        });
        const payload = await response.json().catch(() => undefined);
        if (!response.ok) throw new ReadError(payload?.error || (response.status === 504 ? "timeout" : ""));
        if (!payload?.data || typeof payload.data !== "object") throw new ReadError();
        viewSignal.throwIfAborted();
        const { data } = payload;
        const rowCount = op === "pg.preview" ? ` · ${data.rows.length}행` : "";
        const cap = clamped || data.limit_reached || data.has_more ? " · 상한 도달" : "";
        setQueryStatus(`마지막 조회 ${new Date().toLocaleTimeString("ko-KR")} · ${Math.round(performance.now() - start)}ms${rowCount}${cap}`);
        return data;
      } catch (error) {
        if (!viewSignal.aborted && !signal.aborted) {
          setQueryStatus(error instanceof ReadError ? error.message : "카탈로그를 조회할 수 없습니다.");
        }
        throw error;
      }
    });
    pendingReads.set(signal, result.catch(() => {}));
    return result;
  }

  function renderError(root, error, retry) {
    const message = error instanceof ReadError ? error.message : "카탈로그를 조회할 수 없습니다.";
    root.replaceChildren(notice(message, "alert"));
    if (!unavailable.has(error?.code)) root.append(button("다시 시도", retry));
  }

  function mountTree(context) {
    const { root, connection, state, signal, simple } = context;
    const tree = node("div", { class: "operational-tree" });
    const search = node("input", { type: "search", id: "operational-search", autocomplete: "off" });
    const status = notice();
    const refresh = button(simple ? "다시 시도" : "새로고침", load);
    refresh.hidden = simple;
    const toolbar = node("div", { class: "operational-toolbar" });
    toolbar.append(field(simple ? "테이블 찾기" : "개체 이름 검색", search), refresh);
    root.append(toolbar, status, tree);
    let catalog;

    function branch(key, label, content, searching, action) {
      const item = node("details");
      item.open = searching || state.expandedNodes.has(key);
      if (!searching) {
        item.addEventListener("toggle", () => {
          if (signal.aborted || !tree.contains(item) || search.value.trim()) return;
          if (item.open) state.expandedNodes.add(key);
          else state.expandedNodes.delete(key);
        });
      }
      const summary = node("summary", {}, label);
      item.append(summary);
      if (action) item.append(action);
      item.append(content);
      return item;
    }

    function objectButton(object, title, schema) {
      const control = button(title, () => {
        if (schema) {
          for (const key of ["connection", "database", schema.id, `${schema.id}/tables`]) {
            state.expandedNodes.add(key);
          }
        }
        selectObject(state, object);
      }, { class: "operational-object" });
      control.dataset.objectId = object.id;
      return control;
    }

    function updateSelection() {
      const selected = selectedEntry(state, simple)?.object.id;
      for (const item of tree.querySelectorAll("[data-object-id]")) {
        if (item.dataset.objectId === selected) item.setAttribute("aria-current", "true");
        else item.removeAttribute("aria-current");
      }
    }

    function paintTables(query) {
      const names = new Map();
      const tables = catalog.schemas.flatMap((schema) => schema.tables.map((object) => ({ schema, object })));
      for (const { object } of tables) names.set(object.name, (names.get(object.name) || 0) + 1);
      const matches = tables.filter(({ object }) => object.name.toLocaleLowerCase().includes(query));
      matches.sort((a, b) => compareNames(a.object.name, b.object.name) || compareNames(a.schema.name, b.schema.name));
      const list = node("ul", { class: "operational-table-list" });
      for (const { schema, object } of matches) {
        const item = node("li");
        const control = objectButton(object, object.name, schema);
        if (names.get(object.name) > 1) {
          control.append(node("span", { class: "operational-table-schema" }, ` · ${schema.name}`));
        }
        item.append(control);
        list.append(item);
      }
      tree.replaceChildren(list);
      status.textContent = matches.length ? "" : query ? "일치하는 테이블이 없습니다." : "표시할 테이블이 없습니다.";
      updateSelection();
    }

    function paint() {
      if (!catalog) return;
      const query = search.value.trim().toLocaleLowerCase();
      if (simple) {
        paintTables(query);
        return;
      }
      const database = node("div");
      let matches = 0;
      for (const schema of catalog.schemas) {
        const children = node("div");
        for (const [group, label] of groups) {
          const objects = schema[group].filter((object) => !query || object.name.toLocaleLowerCase().includes(query));
          if (query && !objects.length) continue;
          matches += objects.length;
          const leaves = node("div");
          for (const object of objects) leaves.append(objectButton(object, labelOf(object)));
          const total = schema.counts[group];
          const count = query ? `${objects.length}/${total}` : total;
          if (!objects.length) leaves.append(node("p", {}, "개체가 없습니다."));
          children.append(branch(`${schema.id}/${group}`, `${label} (${count})`, leaves, query));
        }
        const schemaMatches = query && schema.name.toLocaleLowerCase().includes(query);
        if (query && !children.childElementCount && !schemaMatches) continue;
        const schemaObject = { id: schema.id, name: schema.name, kind: "schema" };
        const overview = !query || schemaMatches ? objectButton(schemaObject, "스키마 개요") : null;
        database.append(branch(schema.id, schema.name, children, query, overview));
      }

      tree.replaceChildren();
      if (query && !database.childElementCount) {
        status.textContent = "일치하는 개체가 없습니다.";
        return;
      }
      status.textContent = query ? `일치하는 개체 ${matches}개 · 표시된 스키마 ${database.childElementCount}개` : "";
      if (!database.childElementCount) database.append(node("p", {}, "표시할 스키마가 없습니다."));
      const connectionContents = node("div");
      connectionContents.append(branch("database", catalog.database, database, query));
      tree.append(branch("connection", connection.name, connectionContents, query));
      updateSelection();
    }

    async function load() {
      const restoreFocus = document.activeElement === refresh;
      refresh.disabled = true;
      tree.setAttribute("aria-busy", "true");
      status.textContent = "카탈로그를 불러오는 중입니다.";
      try {
        catalog = await read(context, "pg.tree", {});
        if (simple) refresh.hidden = true;
        paint();
      } catch (error) {
        if (!signal.aborted) {
          status.textContent = error instanceof ReadError ? error.message : "카탈로그를 불러올 수 없습니다.";
          refresh.hidden = false;
        }
      } finally {
        if (!signal.aborted) {
          refresh.disabled = false;
          tree.removeAttribute("aria-busy");
          if (restoreFocus && refresh.hidden) search.focus();
          else if (restoreFocus && document.activeElement === document.body) refresh.focus();
        }
      }
    }

    state.events.addEventListener(OBJECT_CHANGE, updateSelection, { signal });
    search.addEventListener("input", paint, { signal });
    if (!simple) {
      state.resolveSqlSource = resolveSqlSource;
      signal.addEventListener("abort", () => {
        if (state.resolveSqlSource === resolveSqlSource) delete state.resolveSqlSource;
      }, { once: true });
    }
    if (!simple && !state.operationalTreeInitialized) {
      state.expandedNodes.add("connection");
      state.expandedNodes.add("database");
      state.operationalTreeInitialized = true;
    }
    load();

    async function resolveSqlSource(relation, originSignal) {
      const parts = /^([a-z_][a-z0-9_$]*)\.([a-z_][a-z0-9_$]*)$/.exec(relation);
      const outside = "운영 카탈로그에서 등록된 원본 테이블을 찾을 수 없습니다.";
      if (!parts || parts[0] !== relation) return outside;
      const [, schemaName, tableName] = parts;
      const readSignal = AbortSignal.any([signal, originSignal]);
      const maskUnknown = "원본 테이블의 가림 정책을 확인할 수 없습니다.";
      try {
        const fresh = await read(context, "pg.tree", {}, readSignal);
        const matches = fresh.schemas.filter((schema) => schema.name === schemaName).flatMap((schema) =>
          [...schema.tables, ...schema.views].filter((object) => object.name === tableName)
            .map((object) => ({ schema, object })));
        if (matches.length > 1) return "일치하는 운영 카탈로그 개체가 여러 개입니다.";
        const { schema, object } = matches[0] ?? {};
        if (object?.kind !== "table" || object.schema !== schemaName
            || typeof object.id !== "string" || !/^table:[1-9][0-9]{0,9}$/.test(object.id)) {
          return outside;
        }

        // The admitted preview is the only catalog read that reports effective masks.
        const args = { object_id: object.id };
        const preview = await read(context, "pg.preview", { ...args, limit: 1 }, readSignal);
        if (!Array.isArray(preview.masked_columns)) return maskUnknown;
        if (preview.masked_columns.length) return "가림이 적용된 원본 테이블은 이 링크로 열 수 없습니다.";
        const confirmed = await read(context, "pg.describe", args, readSignal);
        if (confirmed.id !== object.id || confirmed.schema !== schemaName || confirmed.name !== tableName
            || confirmed.kind !== object.kind || confirmed.catalog_kind !== object.catalog_kind) return outside;

        return () => {
          catalog = fresh;
          search.value = "";
          for (const key of ["connection", "database", schema.id, `${schema.id}/tables`]) state.expandedNodes.add(key);
          paint();
          const previouslyOpen = state.openObjects.get(object.id)?.object;
          if (previouslyOpen && (previouslyOpen.schema !== schemaName || previouslyOpen.name !== tableName)) {
            state.openObjects.delete(object.id);
          }
          selectObject(state, object, "object");
        };
      } catch (error) {
        if (readSignal.aborted) return;
        if (error.code === "invalid_mask" || error.code === "preview_unavailable") return maskUnknown;
        return error instanceof ReadError ? error.message : "운영 카탈로그를 조회할 수 없습니다.";
      }
    }
  }

  function field(text, control) {
    const label = node("label", { class: "operational-field" });
    label.append(node("span", {}, text), control);
    return label;
  }

  function tablist(label, items, active, panelId, onSelect) {
    const list = node("div", { class: "operational-tabs", role: "tablist", "aria-label": label });
    const controls = items.map(({ id, text }, index) => {
      const selected = id === active;
      const tab = button(text, () => onSelect(id), {
        id: `${panelId}-tab-${index}`, role: "tab", "aria-controls": panelId,
        "aria-selected": String(selected), tabindex: selected ? "0" : "-1",
      });
      list.append(tab);
      return tab;
    });
    list.addEventListener("keydown", (event) => {
      const index = controls.indexOf(event.target);
      if (index < 0) return;
      const length = controls.length;
      const next = { ArrowLeft: (index + length - 1) % length, ArrowRight: (index + 1) % length,
        Home: 0, End: length - 1 }[event.key];
      if (!Number.isInteger(next)) return;
      event.preventDefault();
      controls[next].click();
    });
    return list;
  }

  function selectedTab(list) {
    return list.querySelector('[aria-selected="true"]');
  }

  const structureSection = ["describe", "구조"];
  const relationSections = [["preview", "데이터"], ["relationships", "관계"], ["stats", "통계"]];

  function sectionsFor(object) {
    if (object.kind === "schema") return [["stats", "개요"]];
    if (object.kind === "table") {
      return [structureSection, ["indexes", "인덱스·제약"], ...relationSections, ["definition", "DDL"]];
    }
    if (object.kind === "view") return [["definition", "정의"], structureSection, ...relationSections];
    return [["describe", "인자·반환형"], ["definition", "정의"]];
  }

  function mountDetails(context) {
    const { root, state, signal, simple } = context;
    let view;

    function render(focus) {
      view?.abort();
      root.replaceChildren();
      const entry = selectedEntry(state, simple);
      if (!entry) {
        root.append(node("p", { tabindex: "-1" }, simple ? "테이블을 선택해 주세요." : "트리에서 개체를 선택해 주세요."));
        if (focus) root.firstElementChild.focus();
        return;
      }

      view = new AbortController();
      const viewSignal = AbortSignal.any([signal, view.signal]);
      const { object } = entry;
      if (simple) {
        root.append(node("h3", { class: "operational-object-heading" }, labelOf(object, true)));
        mountSimplePreview(root, context, object, viewSignal);
        return;
      }
      const open = Array.from(state.openObjects, ([id, value]) => ({
        id, text: labelOf(value.object, true),
      }));
      const objectPanel = node("div", { id: "operational-object-panel", role: "tabpanel" });
      const objectTabs = tablist("열린 개체", open, object.id, objectPanel.id, (id) => {
        if (id !== object.id) selectObject(state, state.openObjects.get(id).object, "object");
      });
      const close = button("닫기", () => {
        const index = open.findIndex(({ id }) => id === object.id);
        state.openObjects.delete(object.id);
        state.activeObjectId = (open[index + 1] || open[index - 1])?.id ?? null;
        state.events.dispatchEvent(new CustomEvent(OBJECT_CHANGE, { detail: "object" }));
      }, { "aria-label": `${labelOf(object, true)} 닫기` });
      const objectBar = node("div", { class: "operational-object-bar" });
      objectBar.append(objectTabs, close);
      objectPanel.setAttribute("aria-labelledby", selectedTab(objectTabs).id);
      objectPanel.append(node("h3", { class: "operational-object-heading" }, labelOf(object, true)),
        node("p", { class: "operational-kind" }, kinds.get(object.kind) || ""));

      const sections = sectionsFor(object).map(([id, text]) => ({ id, text }));
      const section = entry.section || sections[0].id;
      const content = node("div", { id: "operational-section-panel", role: "tabpanel", tabindex: "0" });
      const sectionTabs = tablist("개체 상세 항목", sections, section, content.id, (id) => {
        if (id !== section) {
          entry.section = id;
          render("section");
        }
      });
      content.setAttribute("aria-labelledby", selectedTab(sectionTabs).id);
      objectPanel.append(sectionTabs, content);
      root.append(objectBar, objectPanel);
      if (focus) selectedTab(focus === "object" ? objectTabs : sectionTabs).focus();
      loadSection(content, context, object, section, viewSignal);
    }

    state.events.addEventListener(OBJECT_CHANGE, (event) => render(event.detail), { signal });
    render();
  }

  async function loadSection(root, context, object, section, signal) {
    if (section === "preview") {
      if (object.catalog_kind && !["r", "v"].includes(object.catalog_kind)) {
        root.replaceChildren(notice(errors.get("preview_unavailable")));
      } else {
        mountPreview(root, context, object, signal);
      }
      return;
    }
    root.replaceChildren(notice("카탈로그를 불러오는 중입니다."));
    const op = section === "indexes" ? "describe" : section;
    try {
      const data = await read(context, `pg.${op}`, { object_id: object.id }, signal);
      root.replaceChildren();
      switch (section) {
        case "describe": renderStructure(root, data); break;
        case "indexes": renderIndexes(root, data); break;
        case "definition": renderDefinition(root, data, signal); break;
        case "relationships": renderRelationships(root, data, context.state); break;
        case "stats": renderStats(root, data, context, object, signal); break;
      }
    } catch (error) {
      if (!signal.aborted) renderError(root, error, () => loadSection(root, context, object, section, signal));
    }
  }

  function textOf(value) {
    if (value == null) return "—";
    if (typeof value === "object") return JSON.stringify(value);
    return String(value);
  }

  function displayTable(label, headers, rows, renderHeader) {
    const region = node("div", { class: "operational-table", role: "region", "aria-label": label, tabindex: "0" });
    const table = node("table", { "aria-label": label });
    const head = node("thead");
    const headings = node("tr");
    for (const header of headers) {
      const cell = node("th", { scope: "col" });
      if (renderHeader) renderHeader(cell, header);
      else cell.textContent = header;
      headings.append(cell);
    }
    head.append(headings);
    const body = node("tbody");
    for (const values of rows) {
      const row = node("tr");
      for (const value of values) {
        const cell = node("td");
        if (value instanceof Node) cell.append(value);
        else cell.textContent = textOf(value);
        row.append(cell);
      }
      body.append(row);
    }
    table.append(head, body);
    region.append(table);
    return region;
  }

  function facts(entries) {
    const list = node("dl", { class: "operational-facts" });
    for (const [label, value] of entries) list.append(node("dt", {}, label), node("dd", {}, textOf(value)));
    return list;
  }

  function renderStructure(root, data) {
    if (!data.columns) {
      root.append(facts([
        ["인자", data.arguments || "없음"], ["반환형", data.return_type], ["언어", data.language],
      ]));
      return;
    }
    if (data.comment) root.append(node("p", {}, data.comment));
    const columns = data.columns.map((column) => [
      column.name, column.data_type, column.nullable ? "예" : "아니요", column.default,
      column.primary_key ? "기본 키" : "—", column.unique_indexes.join(", ") || null,
      column.generation_expression ?? ({ a: "ALWAYS", d: "BY DEFAULT" }[column.identity]), column.comment,
    ]);
    root.append(columns.length ? displayTable("열 구조",
      ["열", "자료형", "NULL 허용", "기본값", "기본 키", "고유 인덱스", "생성", "주석"], columns)
      : notice("열이 없습니다."));
  }

  function renderIndexes(root, data) {
    const indexes = data.indexes.map((item) => [
      item.name, item.method, item.keys.join(", "), item.included_columns.join(", ") || null,
      [item.primary && "기본 키", item.unique && "고유", !item.valid && "유효하지 않음"].filter(Boolean).join(", ") || null,
      item.definition,
    ]);
    const constraints = data.constraints.map((item) => [
      item.name, ({ p: "기본 키", u: "고유", f: "외래 키", c: "CHECK", x: "EXCLUDE" })[item.kind],
      item.definition, item.validated ? "예" : "아니요",
    ]);
    root.append(node("h4", {}, "인덱스"),
      indexes.length ? displayTable("인덱스", ["이름", "방식", "키", "포함 열", "속성", "정의"], indexes)
        : notice("인덱스가 없습니다."),
      node("h4", {}, "제약"),
      constraints.length ? displayTable("제약", ["이름", "종류", "정의", "검증됨"], constraints)
        : notice("제약이 없습니다."));
  }

  const provenance = new Map([
    ["pg_get_viewdef", "PostgreSQL이 pg_get_viewdef로 생성한 SELECT 정의입니다."],
    ["pg_get_functiondef", "PostgreSQL이 pg_get_functiondef로 생성한 CREATE 정의입니다."],
  ]);

  function renderDefinition(root, data, signal) {
    function appendDefinition(title, description, value, heading = "h4") {
      const status = notice();
      const code = node("pre", { tabindex: "0", "aria-label": title });
      code.append(node("code", {}, value));
      const copy = button(`${title} 복사`, async () => {
        try {
          await navigator.clipboard.writeText(value);
          if (!signal.aborted) status.textContent = "복사했습니다.";
        } catch {
          if (!signal.aborted) {
            code.focus();
            status.textContent = "클립보드에 쓸 수 없습니다. 텍스트를 선택해 복사해 주세요.";
          }
        }
      });
      root.append(node(heading, {}, title), node("p", {}, description), code, copy, status);
    }

    if (["registered_table_ddl", "reconstructed_base_table"].includes(data.source)) {
      const originalTitle = "최초 생성 원문";
      const historyTitle = "DDL 변경 이력";
      if (data.source === "reconstructed_base_table" || !["ok", "missing"].includes(data.status)) {
        root.append(notice("등록된 표 DDL 원본 소스를 사용할 수 없습니다.", "alert"),
          node("h4", {}, originalTitle), notice("최초 생성 원문을 확인할 수 없습니다."),
          node("h4", {}, historyTitle), notice("DDL 변경 이력을 확인할 수 없습니다."));
        return;
      }

      if (data.original) {
        appendDefinition(originalTitle, `SHA-256: ${data.original.sha256}`, data.original.text);
      } else {
        root.append(node("h4", {}, originalTitle), notice("기록 없음"));
      }

      root.append(node("h4", {}, historyTitle));
      if (!data.changes.length) root.append(notice("기록 없음"));
      for (const { revision, text, sha256 } of data.changes) {
        appendDefinition(`리비전 ${revision}`, `SHA-256: ${sha256}`, text, "h5");
      }
      return;
    }

    if (typeof data.text !== "string") {
      root.append(notice(errors.get("definition_unavailable")));
      return;
    }
    appendDefinition("카탈로그 정의", provenance.get(data.source) || "PostgreSQL 카탈로그에서 가져온 정의입니다.", data.text);
    if (typeof data.stored_body === "string") {
      appendDefinition("저장된 본문", "PostgreSQL 카탈로그의 pg_proc.prosrc에 저장된 본문입니다.", data.stored_body);
    }
  }

  function renderRelationships(root, data, state) {
    function link(object, columns) {
      const control = button(labelOf(object, true),
        () => selectObject(state, { ...object, kind: object.kind || "table" }, "object"),
        { class: "operational-object" });
      const content = node("div");
      content.append(control);
      if (columns) content.append(node("div", {}, columns.join(", ")));
      return content;
    }

    for (const [key, title] of [["outgoing", "참조하는 표"], ["incoming", "참조되는 표"]]) {
      const edges = data[key];
      if (!edges.length) continue;
      root.append(node("h4", {}, title),
        displayTable(title, ["외래 키", "참조하는 개체", "참조 대상"], edges.map(({ name, source, target }) =>
          [name, link(source, source.columns), link(target, target.columns)])));
    }
    if (data.references.length) {
      const list = node("ul");
      for (const reference of data.references) {
        const item = node("li");
        item.append(link(reference));
        list.append(item);
      }
      root.append(node("h4", {}, "뷰가 참조하는 개체"), list);
    }
    if (!root.childElementCount) root.append(notice("표시할 관계가 없습니다."));
  }

  function renderStats(root, data, context, object, signal) {
    const count = (number) => number == null ? "정보 없음" : formatNumber.format(number);
    const size = data.total_bytes == null ? "정보 없음" : `${count(data.total_bytes)} B`;
    if (data.counts) {
      root.append(facts([...Array.from(groups, ([group, label]) => [label, count(data.counts[group])]),
        ["전체 크기", size]]));
      return;
    }
    root.append(facts([
      ["행 수 추정", count(data.estimated_rows)], ["전체 크기", size],
      ["최근 VACUUM", data.last_vacuum], ["최근 자동 VACUUM", data.last_autovacuum],
      ["최근 ANALYZE", data.last_analyze], ["최근 자동 ANALYZE", data.last_autoanalyze],
    ]));
    if (object.kind !== "table" || object.catalog_kind !== "r") return;
    const status = notice();
    const exact = button("정확한 행 수 조회", async () => {
      exact.disabled = true;
      status.textContent = "정확한 행 수를 조회하는 중입니다.";
      try {
        const value = await read(context, "pg.exact_count", { object_id: object.id }, signal);
        status.textContent = `정확한 행 수: ${count(value.row_count)}`;
      } catch (error) {
        if (!signal.aborted) status.textContent = error.message || "행 수를 조회하지 못했습니다.";
      } finally {
        if (!signal.aborted) exact.disabled = false;
      }
    });
    root.append(exact, status);
  }

  function previewTable(data, rows, masked, sort) {
    return displayTable("데이터 미리보기", data.columns, rows.map((row) => data.columns.map((name) => {
      if (masked.has(name)) return node("span", { class: "operational-masked" }, "가림");
      return Object.hasOwn(row, name) && row[name] !== null ? row[name] : node("span", {}, "NULL");
    })), (cell, name) => {
      if (masked.has(name)) cell.textContent = `${name} (가림)`;
      else if (sort) sort(cell, name);
      else cell.textContent = name;
    });
  }

  function mountSimplePreview(root, context, object, signal) {
    const form = node("form", { class: "operational-preview-controls operational-simple-search", method: "post" });
    const search = node("input", { type: "search", autocomplete: "off" });
    form.append(field("데이터 검색", search), node("button", { type: "submit" }, "검색"));
    const status = notice();
    const result = node("div");
    const failure = node("div");
    const pager = node("div", { class: "operational-pager", role: "group", "aria-label": "데이터 페이지" });
    let args = { object_id: object.id, offset: 0, search: "" };
    let loading = false;
    const prev = button("이전", () => load({ ...args, offset: Math.max(0, args.offset - DEFAULT_ROWS) }));
    const next = button("다음", () => load({ ...args, offset: args.offset + DEFAULT_ROWS }));
    prev.disabled = next.disabled = true;
    pager.append(prev, next);
    root.append(form, status, result, failure, pager);

    async function load(request) {
      if (loading || signal.aborted) return;
      loading = true;
      const previousStatus = status.textContent;
      status.textContent = "데이터를 불러오는 중입니다.";
      result.setAttribute("aria-busy", "true");
      try {
        const data = await read(context, "pg.simple_preview", request, signal);
        args = { ...request, offset: data.offset };
        const rows = data.rows.slice(0, DEFAULT_ROWS);
        const masked = new Set(data.masked_columns);
        const previouslyFocused = document.activeElement;
        let focusedHeader;
        result.replaceChildren();
        if (data.columns.length) {
          result.append(previewTable(data, rows, masked, (cell, name) => {
            const sorted = args.sort_by === name;
            const descending = sorted && args.descending;
            if (sorted) cell.setAttribute("aria-sort", descending ? "descending" : "ascending");
            const control = button(name, () => load({ ...args, offset: 0, sort_by: name, descending: sorted && !descending }),
              { class: "operational-sort", "data-sort-by": name });
            if (sorted) control.append(node("span", { "aria-hidden": "true" }, descending ? " ↓" : " ↑"));
            if (previouslyFocused?.getAttribute("data-sort-by") === name) focusedHeader = control;
            cell.append(control);
          }));
        }
        focusedHeader?.focus();
        failure.replaceChildren();
        status.textContent = rows.length ? `${formatNumber.format(args.offset + 1)}–${formatNumber.format(args.offset + rows.length)}행`
          : "표시할 행이 없습니다.";
        prev.disabled = args.offset === 0;
        next.disabled = !data.has_more;
      } catch (error) {
        if (signal.aborted) return;
        status.textContent = previousStatus;
        renderError(failure, error, () => load(request));
      } finally {
        if (!signal.aborted) {
          loading = false;
          result.removeAttribute("aria-busy");
        }
      }
    }

    form.addEventListener("submit", (event) => {
      event.preventDefault();
      if (loading) return;
      const query = search.value.trim();
      if (Array.from(query).length > MAX_SEARCH_LENGTH) {
        failure.replaceChildren(notice(`검색어는 ${MAX_SEARCH_LENGTH}자까지 입력할 수 있습니다.`, "alert"));
        return;
      }
      if (/[\p{C}\p{Z}]/u.test(query.replaceAll(" ", ""))) {
        failure.replaceChildren(notice("검색어에 사용할 수 없는 문자가 있습니다.", "alert"));
        return;
      }
      load({ ...args, offset: 0, search: query });
    }, { signal });
    load(args);
  }

  function mountPreview(root, context, object, signal) {
    const form = node("form", { class: "operational-preview", method: "post" });
    const fields = node("fieldset", { class: "operational-preview-controls" });
    const limit = node("input", { type: "number", min: "1", step: "1", value: DEFAULT_ROWS, required: "" });
    const sort = node("select");
    const direction = node("select");
    direction.append(node("option", { value: "asc" }, "오름차순"), node("option", { value: "desc" }, "내림차순"));
    const filters = node("div", { class: "operational-filters" });
    const add = button("필터 추가", addFilter);
    const hint = node("p", { id: "operational-preview-hint", class: "operational-kind" },
      "최대 200행. 필터는 열의 텍스트 값과 정확히 일치하는 행을 찾습니다.");
    const submit = node("button", { type: "submit" }, "미리보기 갱신");
    const status = notice();
    const result = node("div");
    let columns = [];
    let loading = false;

    fields.append(field("행 수", limit), field("정렬 열", sort), field("정렬 방향", direction));
    form.setAttribute("aria-describedby", hint.id);
    form.append(fields, filters, hint, add, submit);
    form.hidden = true;
    root.append(form, status, result);

    function options(select, names, text) {
      const previous = select.value;
      select.replaceChildren(node("option", { value: "" }, text));
      for (const name of names) select.append(node("option", { value: name }, name));
      select.value = names.includes(previous) ? previous : "";
    }

    function updateControls() {
      options(sort, columns, "지정 안 함");
      direction.disabled = !sort.value;
      for (const select of filters.querySelectorAll("select")) options(select, columns, "열 선택");
      add.disabled = filters.childElementCount >= columns.length;
    }

    function addFilter() {
      const picker = node("select", { required: "" });
      options(picker, columns, "열 선택");
      const value = node("input", { type: "text", autocomplete: "off", spellcheck: "false" });
      const row = node("div", { class: "operational-preview-controls" });
      const remove = button("필터 제거", () => {
        const focus = row.nextElementSibling?.querySelector("select") || row.previousElementSibling?.querySelector("select") || add;
        row.remove();
        updateControls();
        focus.focus();
      });
      row.append(field("필터 열", picker), field("일치 값", value), remove);
      filters.append(row);
      updateControls();
      picker.focus();
    }

    async function load(args, clamped = false) {
      loading = true;
      submit.setAttribute("aria-disabled", "true");
      status.textContent = "미리보기를 불러오는 중입니다.";
      result.replaceChildren();
      try {
        const data = await read(context, "pg.preview", args, signal, clamped);
        const masked = new Set(data.masked_columns);
        columns = data.columns.filter((name) => !masked.has(name));
        updateControls();
        form.hidden = false;
        const rows = data.rows.slice(0, Math.min(args.limit ?? DEFAULT_ROWS, MAX_ROWS));
        const cap = clamped || data.limit_reached || data.has_more;
        status.textContent = `${rows.length}행${cap ? " · 상한 도달" : ""}`;
        if (!rows.length) result.append(node("p", {}, "표시할 행이 없습니다."));
        if (data.columns.length) result.append(previewTable(data, rows, masked));
      } catch (error) {
        if (signal.aborted) return;
        status.textContent = "";
        renderError(result, error, () => load(args, clamped));
      } finally {
        if (!signal.aborted) {
          loading = false;
          submit.removeAttribute("aria-disabled");
        }
      }
    }

    sort.addEventListener("change", () => { direction.disabled = !sort.value; });
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      if (loading || !form.reportValidity()) return;
      const requested = limit.valueAsNumber;
      if (!Number.isInteger(requested) || requested < 1) {
        status.textContent = errors.get("invalid_limit");
        return;
      }
      const args = { object_id: object.id, limit: Math.min(requested, MAX_ROWS) };
      limit.value = String(args.limit);
      if (sort.value) {
        args.sort_by = sort.value;
        args.descending = direction.value === "desc";
      }
      const values = new Map();
      for (const row of filters.children) {
        const picker = row.querySelector("select");
        const value = row.querySelector("input");
        if (values.has(picker.value)) {
          status.textContent = "같은 열에 필터를 두 번 지정할 수 없습니다.";
          picker.focus();
          return;
        }
        if (value.value.includes("\0")) {
          status.textContent = errors.get("invalid_filter");
          value.focus();
          return;
        }
        values.set(picker.value, value.value);
      }
      if (values.size) args.filters = Object.fromEntries(values);
      const body = JSON.stringify({ id: context.connection.id, op: "pg.preview", args });
      if (new TextEncoder().encode(body).length > MAX_REQUEST_BYTES) {
        status.textContent = "필터 입력이 너무 깁니다. 값을 줄여 주세요.";
        return;
      }
      load(args, requested > MAX_ROWS);
    });
    load({ object_id: object.id, limit: DEFAULT_ROWS });
  }

  window.DBExplorer.registerPanes("operational", { tree: inMode(mountTree), details: inMode(mountDetails) });
})();
