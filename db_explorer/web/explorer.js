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
  const MODE_KEY = "db-explorer:mode";
  const MODE_CHANGE = "explorer:mode-change";
  const LIST_COLLAPSED = "data-dbx-list-collapsed";
  const DISPLAY_TEXT = [
    ".operational-table > table :is(th, td)",
    ".marts-table > table :is(th, td)",
    ".query-pane-table > table :is(th, td)",
    ".operational-facts > dd",
    ".marts-fields > dd",
  ].join(", ");
  let workspace;

  function element(tag, attributes = {}, content = "") {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    node.textContent = content;
    return node;
  }

  function displayText(node) {
    if (node.nodeType === 3) return node.data;
    if (node.nodeType !== 1 || node.matches('[hidden], [aria-hidden="true"], script, style, template')) return "";
    return Array.from(node.childNodes, displayText).join("");
  }

  function observeDisplayTitles(shell, signal) {
    if (typeof MutationObserver !== "function") return;
    // Panes replace results independently. Read the rendered text after their
    // formatting and masking are complete, without accessing result payloads.
    const observer = new MutationObserver((records) => {
      const cells = new Set();
      for (const { target, addedNodes } of records) {
        const cell = (target.nodeType === 1 ? target : target.parentElement)?.closest(DISPLAY_TEXT);
        if (cell) cells.add(cell);
        for (const node of addedNodes) {
          if (node.nodeType !== 1) continue;
          if (node.matches(DISPLAY_TEXT)) cells.add(node);
          for (const descendant of node.querySelectorAll(DISPLAY_TEXT)) cells.add(descendant);
        }
      }
      for (const cell of cells) {
        if (!shell.contains(cell)) continue;
        const text = displayText(cell);
        if (text.trim()) cell.setAttribute("title", text);
        else cell.removeAttribute("title");
      }
    });
    observer.observe(shell, { subtree: true, childList: true, characterData: true,
      attributes: true, attributeFilter: ["hidden", "aria-hidden"] });
    signal.addEventListener("abort", () => observer.disconnect(), { once: true });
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
      const code = data?.error ?? data?.code;
      throw new RequestError(errors.get(code) || fallback, code);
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
    const usernameField = labeled("DB 계정", username);
    const passwordField = labeled("DB 비밀번호", password);
    fields.append(labeled("등록된 연결", picker), usernameField, passwordField, submit);
    const loadStatus = element("p", { class: "explorer-message", role: "status" });
    const loadError = element("p", { class: "explorer-message explorer-notice", role: "alert" });
    const reload = element("button", { type: "button" }, "연결 목록 다시 불러오기");
    const connectError = element("p", { class: "explorer-message explorer-notice", role: "alert" });
    const connectionStatus = element("p", { class: "explorer-message", role: "status" });
    const warning = element("p", { class: "explorer-message explorer-notice", role: "status" });
    form.append(loadStatus, loadError, reload, fields, connectError, connectionStatus, warning);
    const add = element("button", { id: `${prefix}-add`, type: "button", hidden: "" }, "연결 추가");
    const wizardRoot = element("div", { id: `${prefix}-wizard` });

    const panes = element("div", { class: "explorer-panes" });
    const tree = element("section", {
      id: `${prefix}-table-list`, class: "explorer-pane", "aria-label": "개체 탐색",
    });
    const listToggle = element("button", { class: "dbx-list-toggle", type: "button", hidden: "",
      "aria-controls": tree.id, "aria-expanded": "true",
    }, "테이블 목록 접기");
    const details = element("section", { class: "explorer-pane", "aria-label": "개체 상세" });
    const queryStatus = element("footer", { class: "explorer-query-status", role: "status" });
    const queryRoot = element("div", { class: "explorer-query", hidden: "" });
    panes.append(tree, details);
    panel.append(form, add, wizardRoot, listToggle, panes, queryStatus, queryRoot);
    return { id, button, panel, form, fields, picker, username, password, submit, loadStatus,
      loadError, reload, connectError, connectionStatus, warning, tree, details, panes, queryStatus, queryRoot,
      usernameField, passwordField, add, wizardRoot, listToggle, hasOperationalList: false, listCollapsed: false,
      entries: new Map(), connection: null, state: null, paneController: null, unknownTarget: false,
      queryAvailable: false, queryController: null, queryRelations: [] };
  }

  function showTab(view, selected, focus = false) {
    for (const tab of view.navigation) {
      const active = tab === selected;
      tab.button.setAttribute("aria-selected", String(active));
      tab.button.tabIndex = active ? 0 : -1;
      tab.panel.hidden = !active;
      if (!active && tab !== view.connecting && tab.password) tab.password.value = "";
    }
    if (view.activeTab !== selected) {
      if (view.activeTab?.queryRoot) {
        closeWizard(view, view.activeTab);
        stopQuery(view.activeTab);
      }
      view.slackLifetime?.abort();
      view.slackLifetime = null;
      view.activeTab = selected;
      paintWorkspaceListState(view);
      view.modeSwitch.hidden = selected.id === "slack";
      if (selected.id === "slack") {
        view.slackLifetime = new AbortController();
        const signal = AbortSignal.any([view.controller.signal, view.slackLifetime.signal]);
        window.DBExplorerSlackUsers.mount(selected.panel, {
          user: { role: "user" }, signal, slackEmailRegistry: view.slackEmailRegistry,
          async request(path, lifetime, options) {
            const session = await readSession(view, lifetime);
            try {
              return await request(path, lifetime, { ...options, csrf: session.csrf });
            } catch (error) {
              if (error.code === "forbidden" || error.code === "csrf") unmount();
              throw error;
            }
          },
        });
      } else {
        mountQuery(view, selected);
      }
    }
    if (focus) selected.button.focus();
  }

  function paintConnection(view, tab) {
    const entry = tab.entries.get(tab.picker.value);
    tab.fields.disabled = view.loading || !tab.entries.size || tab === view.connecting || Boolean(tab.wizard);
    tab.submit.disabled = Boolean(view.connecting || tab.wizard) || !entry || (view.userConnections && !entry.saved);
    tab.usernameField.hidden = tab.passwordField.hidden = view.userConnections;
    tab.username.disabled = tab.password.disabled = view.userConnections;
    tab.add.hidden = !view.userConnections;
    tab.add.disabled = view.loading || Boolean(view.connecting || tab.wizard) || !tab.destinations?.length;
    if (!view.loading) tab.reload.hidden = !tab.loadError.textContent && !tab.unknownTarget;
    tab.reload.disabled = view.loading || Boolean(view.connecting || tab.wizard);
    tab.submit.textContent = tab.connectError.textContent ? "다시 시도" : "연결";
    const current = tab.connection;
    tab.connectionStatus.textContent = tab === view.connecting ? "DB에 연결하는 중입니다."
      : current ? `${current.name} · 연결됨 · 읽기 전용` : "연결되지 않음";
    const warnings = [];
    if (current?.tls === "disable") {
      warnings.push("보안 경고: TLS가 꺼져 있어 DB로 전송하는 계정 정보와 데이터가 암호화되지 않습니다.");
    }
    if (current?.publicTemp) {
      warnings.push("주의: 이 로그인은 PUBLIC에서 TEMP 권한을 상속합니다. 탐색기는 임시 테이블을 만들지 않습니다.");
    }
    tab.warning.textContent = warnings.join(" ");
  }

  function closeWizard(view, tab, focus = false) {
    if (!tab.wizard) return;
    tab.wizard.destroy();
    tab.wizard = null;
    paintConnection(view, tab);
    if (focus && !tab.add.disabled) tab.add.focus();
  }

  function openWizard(view, tab) {
    if (tab.add.hidden || tab.add.disabled || view.activeTab !== tab) return;
    tab.wizard = window.DBExplorerSourceWizard?.mountOwned(tab.wizardRoot, {
      tab: tab.id, destinations: tab.destinations,
      async request(path, signal, payload) {
        try {
          const { csrf } = await readSession(view, signal);
          const body = JSON.stringify(payload);
          payload = null;
          return await request(path, signal, { csrf, body });
        } catch (error) {
          if (!signal.aborted && (error.code === "forbidden" || error.code === "csrf")) unmount();
          throw error;
        } finally {
          payload = null;
        }
      },
      onCancel: () => closeWizard(view, tab, true),
      onConnected(result) {
        closeWizard(view, tab, true);
        tab.pendingRegistration = { id: result.id, tls: result.tls, warnings: result.warnings };
        tab.connectError.textContent = "";
        loadConnections(view);
      },
    });
    paintConnection(view, tab);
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
      const { connections, userConnections, allowedDestinations } = await request("/api/explorer/connections", signal);
      if (signal.aborted) return;
      if (!Array.isArray(connections)) throw new RequestError();
      view.userConnections ||= userConnections === true;
      if (view.userConnections && !Array.isArray(allowedDestinations)) throw new RequestError();
      for (const tab of view.tabs.values()) {
        const previous = tab.picker.value;
        tab.entries = new Map();
        tab.destinations = view.userConnections ? allowedDestinations.filter(entry => entry?.tab === tab.id
          && typeof entry.host === "string" && typeof entry.database === "string" && typeof entry.name === "string"
          && Number.isInteger(entry.port) && entry.port >= 1 && entry.port <= 65535
          && ["verify-full", "disable"].includes(entry.tls)) : [];
        tab.picker.replaceChildren(element("option", { value: "" }, "연결 선택"));
        for (const entry of connections) {
          const engine = view.userConnections && entry?.engine === "postgres" ? "postgresql" : entry?.engine;
          if (entry?.tab !== tab.id || typeof entry.id !== "string" || !entry.id
              || typeof entry.name !== "string" || !engines.has(engine)) continue;
          const { id, name, saved, catalog } = entry;
          if (view.userConnections && (saved !== true || !["postgres", "mart"].includes(catalog))) continue;
          tab.entries.set(id, { id, name, engine, tab: tab.id, ...(view.userConnections && { saved, catalog }) });
          tab.picker.append(element("option", { value: id }, `${name} · ${engines.get(engine)}`));
        }
        tab.picker.value = tab.entries.has(previous) ? previous : "";
        if (tab.picker.value !== previous) resetQuery(tab);
        tab.hasRealtime = connections.some((entry) => entry?.tab === "mart" && entry.engine === "clickhouse");
        tab.loadStatus.textContent = tab.entries.size ? "" : "이 탭에 등록된 연결이 없습니다.";
        if (view.userConnections && !tab.destinations.length) {
          tab.loadStatus.textContent += `${tab.loadStatus.textContent ? " " : ""}이 탭에 허용된 접속 대상이 없습니다.`;
        }
        if (!view.userConnections && tab.id === "mart" && !tab.entries.size && !tab.hasRealtime) {
          tab.loadStatus.textContent += " 실시간 묶음 미설치";
        }
        tab.unknownTarget = false;
        if (tab.pendingRegistration) {
          const entry = tab.entries.get(tab.pendingRegistration.id);
          if (entry) {
            const result = tab.pendingRegistration;
            tab.pendingRegistration = null;
            tab.picker.value = entry.id;
            useConnection(view, tab, entry, result);
          } else {
            tab.loadError.textContent = "등록한 연결을 목록에서 확인할 수 없습니다. 목록을 다시 불러와 주세요.";
          }
        }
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

  function sourceLink(view, mart, sourceId, relation, signal) {
    const tab = view.tabs.get("operational");
    const entry = tab.entries.get(sourceId);
    const connection = tab.connection;
    const state = tab.state;
    if (entry?.engine !== "postgresql") return "이 소스와 일치하는 등록된 운영 DB가 없습니다.";
    const connected = () => tab.entries.get(sourceId)?.engine === "postgresql"
      && connection?.id === sourceId && tab.connection === connection && tab.picker.value === sourceId
      && !view.loading && !view.connecting;
    const disconnected = "등록된 운영 DB에 연결한 뒤 마트 상세를 다시 조회해 주세요.";
    if (!connected() || !state?.resolveSqlSource) return disconnected;
    return async () => {
      const current = () => !signal.aborted && view.expertMode && view.activeTab === mart;
      if (!current()) return;
      if (!connected() || tab.state !== state || !state.resolveSqlSource) return disconnected;
      const open = await state.resolveSqlSource(relation, signal);
      if (!current()) return;
      if (!connected() || tab.state !== state) return disconnected;
      if (typeof open !== "function") return open;
      showTab(view, tab);
      open();
    };
  }

  function mountPanes(view, tab) {
    tab.paneController?.abort();
    tab.paneController = null;
    tab.tree.replaceChildren();
    tab.details.replaceChildren();
    tab.queryStatus.textContent = "";
    tab.panes.hidden = !tab.connection;
    const paneId = paneTab(tab);
    const panes = registrations.get(paneId);
    tab.hasOperationalList = Boolean(tab.id === "operational" && tab.connection
      && paneId === "operational" && panes?.tree);
    paintListDisclosure(view, tab);
    if (!tab.connection) return;

    tab.paneController = new AbortController();
    const { signal } = tab.paneController;
    const context = {
      connection: tab.connection,
      hasRealtime: tab.hasRealtime,
      state: tab.state,
      expertMode: tab.expertMode,
      signal,
      sourceLink(sourceId, relation, readSignal) {
        return sourceLink(view, tab, sourceId, relation, readSignal);
      },
      setQueryStatus(text) {
        if (!signal.aborted && tab.expertMode) tab.queryStatus.textContent = text;
      },
    };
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

  function paintWorkspaceListState({ root, shell, activeTab }) {
    const collapsed = String(Boolean(activeTab?.hasOperationalList && activeTab.listCollapsed));
    root.setAttribute(LIST_COLLAPSED, collapsed);
    shell.setAttribute(LIST_COLLAPSED, collapsed);
  }

  function paintListDisclosure(view, tab) {
    const collapsed = tab.hasOperationalList && tab.listCollapsed;
    tab.listToggle.hidden = !tab.hasOperationalList;
    if (collapsed && tab.tree.contains(document.activeElement)) tab.listToggle.focus();
    tab.tree.hidden = collapsed;
    tab.listToggle.textContent = collapsed ? "테이블 목록 펼치기" : "테이블 목록 접기";
    tab.listToggle.setAttribute("aria-expanded", String(!collapsed));
    tab.panel.setAttribute(LIST_COLLAPSED, String(collapsed));
    tab.panes.setAttribute(LIST_COLLAPSED, String(collapsed));
    if (view.activeTab === tab) paintWorkspaceListState(view);
  }

  function paneTab(tab) {
    if (tab.connection?.catalog === "postgres") return "operational";
    if (tab.connection?.catalog === "mart") return "mart";
    return tab.id;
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
    return tab.expertMode && tab.queryAvailable && target && tab.connection === target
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
              mountPanes(view, tab);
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
    if (view.loading || tab.submit.disabled || !entry || !tab.form.reportValidity()) return;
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
          body: JSON.stringify(entry.saved ? { id: entry.id }
            : { id: entry.id, username: tab.username.value, password: tab.password.value }),
        });
      } finally {
        tab.password.value = "";
      }
      const result = await response;
      if (signal.aborted) return;
      if (result?.status !== "connected" || result.id !== entry.id) throw new RequestError();
      useConnection(view, tab, entry, result);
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

  function useConnection(view, tab, entry, result) {
    resetQuery(tab);
    tab.unknownTarget = false;
    if (tab.connection?.id !== entry.id) {
      tab.state = { expandedNodes: new Set(), openObjects: new Map(), activeObjectId: null,
        events: new EventTarget() };
    }
    const publicTemp = Array.isArray(result.warnings) ? result.warnings.includes("public_temp_inherited")
      : tab.connection?.id === entry.id && tab.connection.publicTemp;
    tab.connection = Object.freeze({ ...entry, tls: result.tls, publicTemp });
    mountPanes(view, tab);
    tab.queryAvailable = result.queryAvailable === true && tab.picker.value === entry.id;
    tab.queryRelations = tab.queryAvailable && Array.isArray(result.queryRelations) ? result.queryRelations : [];
    mountQuery(view, tab);
  }

  function savedExpertMode() {
    try {
      return window.localStorage.getItem(MODE_KEY) === "expert";
    } catch {
      return false;
    }
  }

  function switchMode(view) {
    view.expertMode = !view.expertMode;
    view.modeSwitch.setAttribute("aria-checked", String(view.expertMode));
    try {
      window.localStorage.setItem(MODE_KEY, view.expertMode ? "expert" : "simple");
    } catch {
      // The current workspace can switch modes without browser storage.
    }
    for (const tab of view.tabs.values()) {
      tab.expertMode = view.expertMode;
      tab.queryStatus.textContent = "";
      if (!view.expertMode) stopQuery(tab);
      tab.state?.events.dispatchEvent(new CustomEvent(MODE_CHANGE, { detail: view.expertMode }));
    }
    if (view.expertMode && view.activeTab?.queryRoot) mountQuery(view, view.activeTab);
  }

  function mount(root, { userConnections = false, slackEmailRegistry = false } = {}) {
    if (workspace?.root === root) return;
    if (!(root instanceof HTMLElement)) throw new TypeError("DBExplorer.mount requires an HTML element");
    unmount();
    const controller = new AbortController();
    const shell = element("div", { class: "explorer-shell" });
    const tablist = element("div", { class: "explorer-tabs", role: "tablist", "aria-label": "데이터베이스" });
    const expertMode = savedExpertMode();
    const modeSwitch = element("button", {
      class: "explorer-mode-switch", type: "button", role: "switch", "aria-checked": String(expertMode),
    }, "전문가 모드");
    const toolbar = element("div", { class: "explorer-toolbar" });
    toolbar.append(tablist, modeSwitch);
    shell.append(toolbar);
    const view = { root, shell, controller, expertMode, modeSwitch, tabs: new Map(), navigation: [],
      userConnections, slackEmailRegistry, loading: false, connecting: null };
    workspace = view;
    const { signal } = controller;
    observeDisplayTitles(shell, signal);
    modeSwitch.addEventListener("click", () => switchMode(view), { signal });
    function addNavigation(tab) {
      view.navigation.push(tab);
      tablist.append(tab.button);
      shell.append(tab.panel);
      tab.button.addEventListener("click", () => showTab(view, tab, true), { signal });
      tab.button.addEventListener("keydown", (event) => {
        const items = view.navigation;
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
    }
    for (const [id, label] of tabs) {
      const tab = createTab(id, label);
      tab.expertMode = expertMode;
      view.tabs.set(id, tab);
      addNavigation(tab);
      tab.listToggle.addEventListener("click", () => {
        if (!tab.hasOperationalList) return;
        tab.listCollapsed = !tab.listCollapsed;
        paintListDisclosure(view, tab);
      }, { signal });
      tab.picker.addEventListener("change", () => {
        resetQuery(tab);
        tab.password.value = "";
        tab.connectError.textContent = "";
        tab.unknownTarget = false;
        paintConnection(view, tab);
      }, { signal });
      tab.reload.addEventListener("click", () => loadConnections(view, tab), { signal });
      tab.add.addEventListener("click", () => openWizard(view, tab), { signal });
      tab.form.addEventListener("submit", (event) => {
        event.preventDefault();
        connect(view, tab);
      }, { signal });
      tab.reload.hidden = true;
      mountPanes(view, tab);
    }
    if (typeof window.DBExplorerSlackUsers?.mount === "function") {
      const button = element("button", { id: "explorer-slack-tab", type: "button", role: "tab",
        "aria-controls": "explorer-slack-panel" }, "Slack 사용자");
      const panel = element("section", { id: "explorer-slack-panel", role: "tabpanel", "aria-labelledby": button.id });
      addNavigation({ id: "slack", button, panel });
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
    view.root.removeAttribute(LIST_COLLAPSED);
    for (const tab of view.tabs.values()) {
      closeWizard(view, tab);
      tab.password.value = "";
      tab.username.value = "";
      tab.paneController?.abort();
      resetQuery(tab);
    }
    view.shell.remove();
  }

  // Each optional pane is a synchronous mount function receiving
  // { root, connection, state, expertMode, signal, setQueryStatus(text), sourceLink(...) }. Both panes share
  // one tab's state and can coordinate through state.events. Use signal for
  // listeners and requests, and clean up other resources when it aborts.
  // Each tab emits explorer:mode-change with the new expertMode value.
  // Switching tabs hides the panel without remounting it. A new target resets
  // its state. Unregistering or replacing panes remounts with the same state.
  function registerPanes(tabId, { tree, details }) {
    if (!tabs.has(tabId) || [tree, details].some((pane) => pane !== undefined && typeof pane !== "function")) {
      throw new TypeError("DBExplorer.registerPanes requires a valid tab and pane mount functions");
    }
    const registration = { tree, details };
    registrations.set(tabId, registration);
    function refresh() {
      if (!workspace) return;
      for (const tab of workspace.tabs.values()) {
        if (paneTab(tab) === tabId) mountPanes(workspace, tab);
      }
    }
    refresh();
    return () => {
      if (registrations.get(tabId) !== registration) return;
      registrations.delete(tabId);
      refresh();
    };
  }

  window.DBExplorer = { mount, unmount, registerPanes };
})();
