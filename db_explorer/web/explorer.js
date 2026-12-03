(() => {
  "use strict";

  const tabs = new Map([
    ["operational", "운영 DB"],
    ["mart", "데이터 마트 DB"],
  ]);
  const engines = new Map([["postgresql", "PostgreSQL"], ["clickhouse", "ClickHouse"]]);
  const errors = new Map([
    ["connection_failed", "DB에 연결할 수 없습니다."],
    ["timeout", "DB 연결 시간이 초과되었습니다."],
    ["permission_denied", "DB에 접속할 권한이 없습니다. 계정과 비밀번호를 확인해 주세요."],
    ["read_only_required", "읽기 전용 계정을 사용해 주세요."],
    ["connection_busy", "다른 연결 요청이 처리 중입니다. 잠시 후 다시 시도해 주세요."],
    ["unknown_target", "등록된 연결을 찾을 수 없습니다. 목록을 새로고침해 주세요."],
    ["invalid_request", "DB 계정과 비밀번호를 확인해 주세요."],
    ["forbidden", "DB 탐색 권한을 확인할 수 없습니다. 로그인 상태를 확인해 주세요."],
    ["csrf", "요청을 확인할 수 없습니다. 비밀번호를 다시 입력하고 시도해 주세요."],
  ]);
  const registrations = new Map();
  let workspace;

  function element(tag, attributes = {}, content = "") {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    node.textContent = content;
    return node;
  }

  function labeled(label, control) {
    const field = element("div", { class: "explorer-field" });
    field.append(element("label", { for: control.id }, label), control);
    return field;
  }

  async function request(path, signal, { csrf, body } = {}) {
    const options = { credentials: "same-origin", cache: "no-store", redirect: "error", signal };
    if (body !== undefined) {
      options.method = "POST";
      options.headers = { "Content-Type": "application/json", "X-CSRF-Token": csrf };
      options.body = body;
    }
    const response = await fetch(path, options);
    const data = await response.json();
    if (!response.ok) {
      const fallback = response.status === 504 ? errors.get("timeout") : "";
      throw new RequestError(errors.get(data?.error) || fallback, data?.error);
    }
    return data;
  }

  class RequestError extends Error {
    constructor(message, code) {
      super(message);
      this.code = code;
    }
  }

  function createTab(id, label) {
    const prefix = `explorer-${id}`;
    const button = element("button", {
      id: `${prefix}-tab`, type: "button", role: "tab", "aria-controls": `${prefix}-panel`,
    }, label);
    const panel = element("section", {
      id: `${prefix}-panel`, role: "tabpanel", "aria-labelledby": button.id,
    });
    const form = element("form", { class: "explorer-connect", method: "post" });
    const fields = element("fieldset", { class: "explorer-fields" });
    fields.append(element("legend", {}, "DB 연결"));
    const picker = element("select", { id: `${prefix}-connection`, required: "" });
    const username = element("input", {
      id: `${prefix}-username`, autocomplete: "off", autocapitalize: "none",
      spellcheck: "false", maxlength: "256", required: "",
    });
    const password = element("input", {
      id: `${prefix}-password`, type: "password", autocomplete: "off", maxlength: "1024", required: "",
    });
    const submit = element("button", { type: "submit" }, "연결");
    fields.append(labeled("등록된 연결", picker), labeled("DB 계정", username),
      labeled("DB 비밀번호", password), submit);
    const loadStatus = element("p", { class: "explorer-message", role: "status" });
    const loadError = element("p", { class: "explorer-message explorer-notice", role: "alert" });
    const reload = element("button", { type: "button" }, "연결 목록 다시 불러오기");
    const connectError = element("p", { class: "explorer-message explorer-notice", role: "alert" });
    const connectionStatus = element("p", { class: "explorer-message", role: "status" });
    const warning = element("p", { class: "explorer-message explorer-notice", role: "status" });
    form.append(loadStatus, loadError, reload, fields, connectError, connectionStatus, warning);

    const panes = element("div", { class: "explorer-panes" });
    const tree = element("section", { class: "explorer-pane", "aria-label": "개체 탐색" });
    const details = element("section", { class: "explorer-pane", "aria-label": "개체 상세" });
    const queryStatus = element("footer", { class: "explorer-query-status", role: "status" });
    const queryRoot = element("div", { class: "explorer-query", hidden: "" });
    panes.append(tree, details);
    panel.append(form, panes, queryStatus, queryRoot);
    return { id, button, panel, form, fields, picker, username, password, submit, loadStatus,
      loadError, reload, connectError, connectionStatus, warning, tree, details, panes, queryStatus, queryRoot,
      entries: new Map(), connection: null, state: null, paneController: null, unknownTarget: false,
      queryAvailable: false, queryController: null, queryRelations: [] };
  }

  function showTab(view, selected, focus = false) {
    for (const tab of view.tabs.values()) {
      const active = tab === selected;
      tab.button.setAttribute("aria-selected", String(active));
      tab.button.tabIndex = active ? 0 : -1;
      tab.panel.hidden = !active;
      if (!active && tab !== view.connecting) tab.password.value = "";
    }
    if (view.activeTab !== selected) {
      if (view.activeTab) stopQuery(view.activeTab);
      view.activeTab = selected;
      mountQuery(view, selected);
    }
    if (focus) selected.button.focus();
  }

  function paintConnection(view, tab) {
    tab.fields.disabled = view.loading || !tab.entries.size || tab === view.connecting;
    tab.submit.disabled = Boolean(view.connecting) || !tab.entries.has(tab.picker.value);
    if (!view.loading) tab.reload.hidden = !tab.loadError.textContent && !tab.unknownTarget;
    tab.reload.disabled = view.loading || Boolean(view.connecting);
    tab.submit.textContent = tab.connectError.textContent ? "다시 시도" : "연결";
    const current = tab.connection;
    tab.connectionStatus.textContent = tab === view.connecting ? "DB에 연결하는 중입니다."
      : current ? `${current.name} · 연결됨 · 읽기 전용` : "연결되지 않음";
    tab.warning.textContent = current?.tls === "disable"
      ? "보안 경고: TLS가 꺼져 있어 DB로 전송하는 계정 정보와 데이터가 암호화되지 않습니다."
      : "";
  }

  async function loadConnections(view, retryTab) {
    if (view.loading || view.connecting) return;
    const { signal } = view.controller;
    view.loading = true;
    for (const tab of view.tabs.values()) {
      tab.loadStatus.textContent = "등록된 연결을 불러오는 중입니다.";
      tab.loadError.textContent = "";
      paintConnection(view, tab);
    }
    try {
      const { connections } = await request("/api/explorer/connections", signal);
      if (signal.aborted) return;
      if (!Array.isArray(connections)) throw new RequestError();
      for (const tab of view.tabs.values()) {
        const previous = tab.picker.value;
        tab.entries = new Map();
        tab.picker.replaceChildren(element("option", { value: "" }, "연결 선택"));
        for (const entry of connections) {
          if (entry?.tab !== tab.id || typeof entry.id !== "string" || !entry.id
              || typeof entry.name !== "string" || !engines.has(entry.engine)) continue;
          const { id, name, engine } = entry;
          tab.entries.set(id, { id, name, engine, tab: tab.id });
          tab.picker.append(element("option", { value: id }, `${name} · ${engines.get(engine)}`));
        }
        tab.picker.value = tab.entries.has(previous) ? previous : "";
        if (tab.picker.value !== previous) resetQuery(tab);
        tab.hasRealtime = connections.some((entry) => entry?.tab === "mart" && entry.engine === "clickhouse");
        tab.loadStatus.textContent = tab.entries.size ? "" : "이 탭에 등록된 연결이 없습니다.";
        if (tab.id === "mart" && !tab.entries.size && !tab.hasRealtime) {
          tab.loadStatus.textContent += " 실시간 묶음 미설치";
        }
        tab.unknownTarget = false;
      }
    } catch (error) {
      if (signal.aborted) return;
      for (const tab of view.tabs.values()) {
        tab.loadStatus.textContent = "";
        tab.loadError.textContent = error instanceof RequestError && error.message
          ? error.message : "등록된 연결을 불러올 수 없습니다.";
      }
    } finally {
      view.loading = false;
      if (!signal.aborted) {
        const restoreFocus = retryTab && document.activeElement === retryTab.reload;
        for (const tab of view.tabs.values()) paintConnection(view, tab);
        if (restoreFocus && retryTab.reload.hidden) {
          (retryTab.entries.size ? retryTab.picker : retryTab.button).focus();
        }
      }
    }
  }

  function mountPanes(tab) {
    tab.paneController?.abort();
    tab.paneController = null;
    tab.tree.replaceChildren();
    tab.details.replaceChildren();
    tab.queryStatus.textContent = "";
    tab.panes.hidden = !tab.connection;
    if (!tab.connection) return;

    tab.paneController = new AbortController();
    const { signal } = tab.paneController;
    const context = {
      connection: tab.connection,
      hasRealtime: tab.hasRealtime,
      state: tab.state,
      signal,
      setQueryStatus(text) {
        if (!signal.aborted) tab.queryStatus.textContent = text;
      },
    };
    const panes = registrations.get(tab.id);
    for (const name of ["tree", "details"]) {
      const root = tab[name];
      const mountPane = panes?.[name];
      if (!mountPane) {
        root.textContent = name === "tree" ? "개체 탐색을 사용할 수 없습니다." : "개체 상세를 사용할 수 없습니다.";
        continue;
      }
      try {
        mountPane({ root, ...context });
      } catch {
        root.textContent = "화면을 열 수 없습니다. DB에 다시 연결해 주세요.";
      }
    }
  }

  function stopQuery(tab) {
    tab.queryController?.abort();
    tab.queryController = null;
    tab.queryRoot.hidden = true;
  }

  function resetQuery(tab) {
    tab.queryAvailable = false;
    tab.queryRelations = [];
    stopQuery(tab);
  }

  function canQuery(view, tab, target) {
    return tab.queryAvailable && target && tab.connection === target
      && target.id === tab.picker.value && tab === view.activeTab;
  }

  async function readSession(view, signal) {
    const { user, csrf } = await request("/api/session", signal);
    signal.throwIfAborted();
    if (user?.role !== "user" || typeof user.email !== "string" || !user.email.trim()
        || (view.session && (view.session.email !== user.email || view.session.csrf !== csrf))) {
      unmount();
      throw new RequestError(errors.get("forbidden"), "forbidden");
    }
    if (typeof csrf !== "string" || !csrf) throw new RequestError(errors.get("csrf"));
    view.session ??= { email: user.email, csrf };
    return view.session;
  }

  function mountQuery(view, tab) {
    const pane = window.DBExplorerQueryPane;
    const target = tab.connection;
    if (!pane || !canQuery(view, tab, target)) return;

    const controller = new AbortController();
    tab.queryController = controller;
    let storage;
    try {
      storage = window.localStorage;
    } catch {
      // The pane can still execute when browser storage is unavailable.
    }
    pane.mount(tab.queryRoot, {
      target,
      userId: view.session.email,
      storage,
      relations: tab.queryRelations,
      signal: controller.signal,
      async run(sql, signal) {
        controller.signal.throwIfAborted();
        try {
          if (!canQuery(view, tab, target)) return;
          const { csrf } = await readSession(view, signal);
          controller.signal.throwIfAborted();
          if (!canQuery(view, tab, target)) return;
          const result = await request("/api/explorer/query", signal, {
            csrf,
            body: JSON.stringify({ id: target.id, sql }),
          });
          signal.throwIfAborted();
          return result?.data;
        } catch (error) {
          if (!controller.signal.aborted && error instanceof RequestError) {
            if (error.code === "forbidden" || error.code === "csrf") unmount();
            if (error.code === "connection_required" || error.code === "unknown_target") {
              resetQuery(tab);
              tab.connection = null;
              tab.state = null;
              mountPanes(tab);
              paintConnection(view, tab);
            }
            if (error.code === "not_found") resetQuery(tab);
          }
          throw error;
        }
      },
    });
    tab.queryRoot.hidden = false;
  }

  async function connect(view, tab) {
    const entry = tab.entries.get(tab.picker.value);
    if (view.loading || view.connecting || !entry || !tab.form.reportValidity()) return;
    const { signal } = view.controller;
    view.connecting = tab;
    resetQuery(tab);
    tab.connectError.textContent = "";
    for (const item of view.tabs.values()) paintConnection(view, item);
    try {
      const { csrf } = await readSession(view, signal);
      let response;
      try {
        response = request("/api/explorer/connect", signal, {
          csrf,
          body: JSON.stringify({ id: entry.id, username: tab.username.value, password: tab.password.value }),
        });
      } finally {
        tab.password.value = "";
      }
      const result = await response;
      if (signal.aborted) return;
      if (result?.status !== "connected" || result.id !== entry.id) throw new RequestError();
      tab.unknownTarget = false;
      if (tab.connection?.id !== entry.id) {
        tab.state = { expandedNodes: new Set(), openObjects: new Map(), activeObjectId: null,
          events: new EventTarget() };
      }
      tab.connection = Object.freeze({ ...entry, tls: result.tls });
      mountPanes(tab);
      tab.queryAvailable = result.queryAvailable === true && tab.picker.value === entry.id;
      tab.queryRelations = tab.queryAvailable && Array.isArray(result.queryRelations) ? result.queryRelations : [];
      mountQuery(view, tab);
    } catch (error) {
      if (!signal.aborted) {
        if (error instanceof RequestError && error.code === "forbidden") {
          unmount();
          return;
        }
        tab.connectError.textContent = error instanceof RequestError && error.message
          ? error.message : errors.get("connection_failed");
        tab.unknownTarget = error instanceof RequestError && error.code === "unknown_target";
      }
    } finally {
      tab.password.value = "";
      view.connecting = null;
      if (!signal.aborted) {
        for (const item of view.tabs.values()) paintConnection(view, item);
      }
    }
  }

  function mount(root) {
    if (workspace?.root === root) return;
    if (!(root instanceof HTMLElement)) throw new TypeError("DBExplorer.mount requires an HTML element");
    unmount();
    const controller = new AbortController();
    const shell = element("div", { class: "explorer-shell" });
    const tablist = element("div", { class: "explorer-tabs", role: "tablist", "aria-label": "데이터베이스" });
    shell.append(tablist);
    const view = { root, shell, controller, tabs: new Map(), loading: false, connecting: null };
    workspace = view;
    const { signal } = controller;
    for (const [id, label] of tabs) {
      const tab = createTab(id, label);
      view.tabs.set(id, tab);
      tablist.append(tab.button);
      shell.append(tab.panel);
      tab.button.addEventListener("click", () => showTab(view, tab, true), { signal });
      tab.button.addEventListener("keydown", (event) => {
        const items = Array.from(view.tabs.values());
        const index = items.indexOf(tab);
        let next;
        switch (event.key) {
          case "ArrowLeft": next = (index + items.length - 1) % items.length; break;
          case "ArrowRight": next = (index + 1) % items.length; break;
          case "Home": next = 0; break;
          case "End": next = items.length - 1; break;
          default: return;
        }
        event.preventDefault();
        showTab(view, items[next], true);
      }, { signal });
      tab.picker.addEventListener("change", () => {
        resetQuery(tab);
        tab.password.value = "";
        tab.connectError.textContent = "";
        tab.unknownTarget = false;
        paintConnection(view, tab);
      }, { signal });
      tab.reload.addEventListener("click", () => loadConnections(view, tab), { signal });
      tab.form.addEventListener("submit", (event) => {
        event.preventDefault();
        connect(view, tab);
      }, { signal });
      tab.reload.hidden = true;
      mountPanes(tab);
    }
    showTab(view, view.tabs.get("operational"));
    root.append(shell);
    loadConnections(view);
  }

  function unmount() {
    if (!workspace) return;
    const view = workspace;
    workspace = undefined;
    view.controller.abort();
    for (const tab of view.tabs.values()) {
      tab.password.value = "";
      tab.username.value = "";
      tab.paneController?.abort();
      resetQuery(tab);
    }
    view.shell.remove();
  }

  // Each optional pane is a synchronous mount function receiving
  // { root, connection, state, signal, setQueryStatus(text) }. Both panes share
  // one tab's state and can coordinate through state.events. Use signal for
  // listeners and requests, and clean up other resources when it aborts.
  // Switching tabs hides the panel without remounting it. A new target resets
  // its state. Unregistering or replacing panes remounts with the same state.
  function registerPanes(tabId, { tree, details }) {
    if (!tabs.has(tabId) || [tree, details].some((pane) => pane !== undefined && typeof pane !== "function")) {
      throw new TypeError("DBExplorer.registerPanes requires a valid tab and pane mount functions");
    }
    const registration = { tree, details };
    registrations.set(tabId, registration);
    if (workspace) mountPanes(workspace.tabs.get(tabId));
    return () => {
      if (registrations.get(tabId) !== registration) return;
      registrations.delete(tabId);
      if (workspace) mountPanes(workspace.tabs.get(tabId));
    };
  }

  window.DBExplorer = { mount, unmount, registerPanes };
})();
