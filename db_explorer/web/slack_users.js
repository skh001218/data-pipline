(() => {
  "use strict";

  const endpoint = "/api/slack-users";
  const userIdPattern = /^[UW][A-Z0-9]{8,63}$/;
  const permissions = new Map([["query", "조회"], ["query_create", "조회 + 마트 만들기"]]);
  const states = new Map([["active", "사용"], ["suspended", "중지"]]);
  const actions = new Map([
    ["register", "등록"], ["change", "권한 변경"], ["suspend", "중지"],
    ["resume", "다시 사용"], ["delete", "삭제"],
  ]);
  const errors = new Map([
    ["forbidden", "Slack 사용자 탭을 이용하려면 이용자 계정으로 로그인해 주세요."],
    ["csrf", "세션을 확인할 수 없습니다. 다시 로그인해 주세요."],
    ["invalid_user_id", "Slack 사용자 ID 형식을 확인해 주세요."],
    ["unverified_user", "같은 워크스페이스의 실제 사용자 계정인지 확인해 주세요."],
    ["directory_unavailable", "Slack 사용자를 확인할 수 없습니다. 잠시 후 다시 시도해 주세요."],
    ["already_registered", "이미 등록된 Slack 사용자입니다."],
    ["not_configured", "Slack 사용자 관리가 설정되어 있지 않습니다."],
  ]);
  const usageKinds = new Map([
    ["query", "조회"], ["create", "마트 만들기"], ["approval", "승인 버튼"],
  ]);
  const reasons = new Map([
    ["unregistered", "미등록"], ["suspended", "중지"],
    ["permission_denied", "권한 없음"], ["channel_not_allowed", "허용 채널 밖"],
  ]);

  function timestamp(value) {
    if (!Number.isFinite(value)) return value;
    const date = new Date(value * 1000);
    if (Number.isFinite(date.getTime())) return `${date.toISOString().slice(0, 19).replace("T", " ")} UTC`;
  }

  function sessionError(error) {
    return error?.code === "forbidden" || error?.code === "csrf"
      || error?.status === 401 || (!error?.code && error?.status === 403);
  }

  // request(path, signal, { body }) returns parsed JSON. The shell supplies
  // the session-bound controller, including same-origin credentials and POST CSRF.
  function mount(root, { user, signal, request, confirmDelete = (id) => window.confirm(`${id} 사용자를 삭제할까요?`) }) {
    root.replaceChildren();
    if (user?.role !== "user" || signal?.aborted) return;
    const controller = new AbortController();
    const lifetime = controller.signal;
    const doc = root.ownerDocument;

    function element(tag, content = "", attributes = {}) {
      const node = doc.createElement(tag);
      node.textContent = content;
      for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
      return node;
    }

    function button(label, type = "button") {
      return element("button", label, { type });
    }

    function field(label, control) {
      const wrapper = element("label");
      wrapper.append(element("span", label), control);
      return wrapper;
    }

    function permissionSelect(permission) {
      const select = element("select");
      for (const [value, label] of permissions) select.append(element("option", label, { value }));
      select.value = permission;
      return select;
    }

    function section(title) {
      const node = element("section");
      const body = element("div");
      node.append(element("h3", title), body);
      pane.append(node);
      return body;
    }

    function table(region, title, headings, rows, emptyText) {
      if (!rows.length) {
        region.replaceChildren(element("p", emptyText));
        return;
      }
      const scroll = element("div", "", {
        class: "slack-users-table", tabindex: "0", role: "region", "aria-label": title,
      });
      const grid = element("table", "", { "aria-label": title });
      const head = element("thead");
      const headers = element("tr");
      for (const heading of headings) headers.append(element("th", heading, { scope: "col" }));
      head.append(headers);
      const body = element("tbody");
      for (const values of rows) {
        const row = element("tr");
        for (const value of values) {
          const cell = element("td");
          if (value instanceof doc.defaultView.HTMLElement) cell.append(value);
          else cell.textContent = typeof value === "string" && value ? value : "—";
          row.append(cell);
        }
        body.append(row);
      }
      grid.append(head, body);
      scroll.append(grid);
      region.replaceChildren(scroll);
    }

    const pane = element("div", "", { class: "slack-users-pane" });
    const refreshButton = button("새로고침");
    const status = element("p", "", { role: "status" });
    const errorStatus = element("p", "", { role: "alert" });
    const toolbar = element("div", "", { class: "slack-users-toolbar" });
    toolbar.append(element("h2", "Slack 사용자"), refreshButton);
    pane.append(toolbar, status, errorStatus);

    const registration = section("Slack 사용자 등록");
    const form = element("form", "", { method: "post" });
    const input = element("input", "", {
      type: "text", required: "", maxlength: "64", autocomplete: "off",
      autocapitalize: "off", spellcheck: "false",
    });
    const lookupButton = button("사용자 확인", "submit");
    const lookupResult = element("p", "", { role: "status" });
    const permission = permissionSelect("query");
    const registerButton = button("등록");
    const lookupFields = element("div", "", { class: "slack-users-fields" });
    lookupFields.append(field("Slack 사용자 ID", input), lookupButton);
    const saveFields = element("div", "", { class: "slack-users-fields" });
    saveFields.append(field("권한", permission), registerButton);
    form.append(lookupFields, lookupResult, saveFields);
    registration.append(element("p", "Slack 프로필에서 더 보기 ▸ 멤버 ID 복사를 선택하세요."), form);

    const users = section("회사 공용 사용자 목록");
    const changes = section("변경 기록");
    const usage = section("사용 기록");
    const regions = [users, changes, usage];
    let busy = false;
    let accessDenied = false;
    let revision = 0;
    let verified = null;
    let rowControls = [];

    function updateControls() {
      const disabled = busy || accessDenied;
      pane.setAttribute("aria-busy", String(busy));
      refreshButton.disabled = disabled;
      input.disabled = accessDenied;
      lookupButton.disabled = disabled || !input.value.trim();
      saveFields.hidden = !verified;
      permission.disabled = disabled || !verified;
      registerButton.disabled = disabled || !verified;
      for (const control of rowControls) {
        for (const node of control.nodes) node.disabled = disabled;
        if (control.change) control.change.disabled = disabled || control.select.value === control.original;
      }
    }

    function clearLookup() {
      verified = null;
      lookupResult.textContent = "";
      permission.value = "query";
    }

    function clearTables() {
      for (const region of regions) region.replaceChildren();
      rowControls = [];
    }

    function renderActions(id, original, state) {
      if (typeof id !== "string" || !userIdPattern.test(id) || !permissions.has(original) || !states.has(state)) return "";
      const container = element("div", "", { class: "slack-users-actions" });
      const select = permissionSelect(original);
      select.setAttribute("aria-label", `${id} 권한`);
      const change = button(actions.get("change"));
      const toggle = state === "active" ? "suspend" : "resume";
      const toggleButton = button(actions.get(toggle));
      const deleteButton = button(actions.get("delete"));
      const control = { nodes: [select, toggleButton, deleteButton], change, select, original };
      rowControls.push(control);
      container.append(select, change, toggleButton, deleteButton);
      const isCurrent = () => !busy && !accessDenied && !lifetime.aborted && rowControls.includes(control);
      select.addEventListener("change", () => {
        if (isCurrent()) updateControls();
      });
      for (const [node, action] of [[change, "change"], [toggleButton, toggle], [deleteButton, "delete"]]) {
        node.setAttribute("aria-label", `${id} ${actions.get(action)}`);
        node.addEventListener("click", () => {
          if (!isCurrent() || node.disabled) return;
          if (action === "delete" && !confirmDelete(id)) return;
          return mutate(id, action, action === "change" ? select.value : undefined);
        });
      }
      return container;
    }

    function paint(data) {
      if (![data?.users, data?.changes, data?.usage].every(Array.isArray)) {
        throw new Error("Invalid Slack user list");
      }
      rowControls = [];
      table(users, "회사 공용 사용자 목록",
        ["Slack 사용자 ID", "표시 이름", "권한", "상태", "등록일", "등록한 이용자", "마지막 변경자", "마지막 사용", "관리"],
        data.users.filter(Boolean).map((row) => {
          const id = row.user_id;
          return [id, row.display_name, permissions.get(row.permission), states.get(row.status),
            timestamp(row.registered_at), row.registered_by, row.changed_by, timestamp(row.last_used_at),
            renderActions(id, row.permission, row.status)];
        }), "등록된 Slack 사용자가 없습니다.");
      table(changes, "변경 기록", ["시각", "변경한 이용자", "Slack 사용자 ID", "변경", "이전 권한", "권한"],
        data.changes.filter(Boolean).map((row) => [timestamp(row.time), row.actor,
          row.user_id, actions.get(row.action),
          permissions.get(row.previous_permission), permissions.get(row.permission)]), "변경 기록이 없습니다.");
      table(usage, "사용 기록", ["시각", "Slack 사용자 ID", "채널", "요청 종류", "결과", "거부 이유"],
        data.usage.filter(Boolean).map((row) => {
          const reason = reasons.get(row.reason);
          const result = row.result === "processed" ? "처리" : row.result === "denied" ? "거부" : null;
          return [timestamp(row.time), row.user_id, row.channel_id,
            usageKinds.get(row.kind), result, reason];
        }), "사용 기록이 없습니다.");
    }

    async function call(path, body) {
      lifetime.throwIfAborted();
      const options = body === undefined ? undefined : { body: JSON.stringify(body) };
      const data = await request(path, lifetime, options);
      lifetime.throwIfAborted();
      return data;
    }

    function showError(error, fallback) {
      if (sessionError(error)) {
        accessDenied = true;
        input.value = "";
        clearLookup();
        clearTables();
        status.textContent = "";
        errorStatus.textContent = errors.get(error.code) || errors.get("forbidden");
      } else {
        errorStatus.textContent = errors.get(error?.code) || fallback;
      }
    }

    async function run(task, fallback) {
      if (busy || accessDenied || lifetime.aborted) return;
      busy = true;
      errorStatus.textContent = "";
      status.textContent = "";
      updateControls();
      try {
        await task();
      } catch (error) {
        if (!lifetime.aborted) showError(error, fallback);
      } finally {
        busy = false;
        if (!lifetime.aborted) updateControls();
      }
    }

    async function load() {
      try {
        paint(await call(endpoint));
      } catch (error) {
        if (!lifetime.aborted) clearTables();
        throw error;
      }
    }

    function refresh() {
      return run(async () => {
        status.textContent = "Slack 사용자 정보를 불러오는 중입니다.";
        try {
          await load();
          status.textContent = "Slack 사용자 정보를 불러왔습니다.";
        } catch (error) {
          if (!lifetime.aborted) status.textContent = "";
          throw error;
        }
      }, "Slack 사용자 정보를 불러올 수 없습니다. 새로고침해 주세요.");
    }

    function mutate(id, action, selectedPermission) {
      if (["register", "change"].includes(action) && !permissions.has(selectedPermission)) return;
      return run(async () => {
        const payload = { user_id: id, action };
        if (selectedPermission !== undefined) payload.permission = selectedPermission;
        const submittedRevision = revision;
        const result = await call(endpoint, payload);
        const changed = result?.changed !== false;
        if (action === "register" && changed && submittedRevision === revision) {
          input.value = "";
          clearLookup();
        }
        status.textContent = changed ? `${id} ${actions.get(action)} 완료` : `${id} 사용자 정보가 이미 최신 상태입니다.`;
        try {
          await load();
        } catch (error) {
          if (!lifetime.aborted) showError(error, "사용자 정보를 다시 불러올 수 없습니다. 새로고침해 주세요.");
        }
      }, `${actions.get(action)}에 실패했습니다. 다시 시도해 주세요.`);
    }

    input.addEventListener("input", () => {
      revision += 1;
      clearLookup();
      if (!busy) errorStatus.textContent = "";
      updateControls();
    }, { signal: lifetime });
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      return run(async () => {
        clearLookup();
        updateControls();
        const id = input.value.trim();
        if (!userIdPattern.test(id)) {
          errorStatus.textContent = errors.get("invalid_user_id");
          return;
        }
        const submittedRevision = revision;
        lookupResult.textContent = "Slack 사용자를 확인하는 중입니다.";
        try {
          const { user: found } = await call(`${endpoint}/lookup`, { user_id: id });
          if (revision !== submittedRevision) return;
          if (found?.user_id !== id || typeof found.display_name !== "string" || !found.display_name.trim()) {
            throw new Error("Invalid Slack lookup response");
          }
          verified = id;
          lookupResult.textContent = `${found.display_name} (${id})`;
        } catch (error) {
          if (!lifetime.aborted && revision === submittedRevision) clearLookup();
          if (revision === submittedRevision || sessionError(error)) throw error;
        }
      }, "Slack 사용자를 확인할 수 없습니다. ID와 워크스페이스를 확인해 주세요.");
    }, { signal: lifetime });
    registerButton.addEventListener("click", () => {
      if (!verified || input.value.trim() !== verified) return;
      return mutate(verified, "register", permission.value);
    }, { signal: lifetime });
    refreshButton.addEventListener("click", refresh, { signal: lifetime });

    function unmount() {
      controller.abort();
      if (pane.parentNode === root) pane.remove();
    }

    signal?.addEventListener("abort", unmount, { once: true, signal: lifetime });
    root.append(pane);
    const ready = refresh();
    return { ready, refresh, unmount };
  }

  if (typeof module === "object" && module.exports) module.exports = { mount };
  else window.DBExplorerSlackUsers = { mount };
})();
