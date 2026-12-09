(() => {
  "use strict";

  const byId = (id) => document.getElementById(id);
  const loginView = byId("login-view");
  const sessionView = byId("session-view");
  const adminView = byId("admin-view");
  const explorerRoot = byId("explorer-root");
  const loginStatus = byId("login-availability");
  const sessionStatus = byId("session-status");
  const emailInput = byId("login-email");
  const codeInput = byId("login-otp");
  const resendButton = byId("resend-otp");
  const adminEmailInput = byId("admin-email");
  const adminActionInput = byId("admin-action");
  const logoutButton = byId("logout");

  const codeLifetimeMs = 600_000;
  const resendDelayMs = 60_000;
  const requestStatus = "등록된 이메일이면 인증 번호가 발송됩니다.";
  const serviceError = "요청을 처리할 수 없습니다. 잠시 후 다시 시도해 주세요.";
  const adminTables = [
    { name: "users", fields: ["email", "status", "registered_at", "last_login"] },
    { name: "events", fields: ["email", "time", "result", "ip_prefix"] },
    { name: "connections", fields: ["id", "name", "engine", "host", "port", "database"] }
  ];

  let session = { configured: false, user: null, csrf: "" };
  let challenge = null;
  let enteringCode = false;
  let timer;
  let busy = false;
  let sourceWizard = null;
  const sourcePanel = byId("admin-source-panel");

  function clearSourceWizard() {
    sourceWizard?.destroy();
    sourceWizard = null;
  }

  sourcePanel?.addEventListener("toggle", () => {
    if (!sourcePanel.open || !legacyAdmin()) {
      clearSourceWizard();
      return;
    }
    if (sourceWizard) return;
    const actor = session.user.email;
    sourceWizard = window.DBExplorerSourceWizard?.mount(byId("admin-source-wizard"), {
      administrator: true,
      request(path, init = {}) {
        // The server verifies the current administrator independently.
        if (!legacyAdmin() || session.user.email !== actor) throw new Error("세션이 만료되었습니다.");
        const headers = new Headers(init.headers);
        if (init.method === "POST") headers.set("X-CSRF-Token", session.csrf);
        return fetch(path, { ...init, headers, credentials: "same-origin", cache: "no-store", redirect: "error" });
      },
    });
  });

  function isAdmin() {
    return session.user?.role === "admin";
  }

  function userConnections() {
    return session.userConnections === true || session.features?.userConnections === true;
  }

  function legacyAdmin() {
    return isAdmin() && !userConnections();
  }

  async function api(path, body) {
    const options = { cache: "no-store", credentials: "same-origin", redirect: "error" };
    if (body !== undefined) {
      options.method = "POST";
      options.headers = { "Content-Type": "application/json", "X-CSRF-Token": session.csrf };
      options.body = JSON.stringify(body);
    }
    return fetch(path, options);
  }

  async function readSession() {
    const response = await api("/api/session");
    if (!response.ok) {
      throw new Error("Session unavailable");
    }
    return response.json();
  }

  function stopTimer() {
    window.clearInterval(timer);
    timer = undefined;
  }

  function updateTimer() {
    if (!enteringCode) {
      return;
    }

    const now = Date.now();
    const secondsLeft = Math.max(0, Math.ceil((challenge.expiresAt - now) / 1000));
    const resendSeconds = Math.max(0, Math.ceil((challenge.resendAt - now) / 1000));
    const minutes = Math.floor(secondsLeft / 60);
    const seconds = String(secondsLeft % 60).padStart(2, "0");
    byId("otp-expiry").textContent = secondsLeft
      ? `남은 시간 ${minutes}:${seconds}`
      : "인증 시간이 지났습니다. 인증 번호를 다시 받아 주세요.";
    byId("resend-wait").textContent = resendSeconds ? `${resendSeconds}초 후에 다시 보낼 수 있습니다.` : "";
    byId("verify-otp").disabled = secondsLeft === 0;
    resendButton.disabled = resendSeconds > 0;
    if (!secondsLeft) {
      stopTimer();
    }
  }

  function showCodeStep(show) {
    enteringCode = show;
    byId("email-step").hidden = show;
    byId("otp-step").hidden = !show;
    byId(show ? "email-step-label" : "otp-step-label").removeAttribute("aria-current");
    byId(show ? "otp-step-label" : "email-step-label").setAttribute("aria-current", "step");
    codeInput.value = "";
    stopTimer();
    if (show) {
      updateTimer();
      if (Date.now() < challenge.expiresAt) {
        timer = window.setInterval(updateTimer, 1000);
      }
    }
  }

  function updateControls() {
    byId("email-fields").disabled = busy || !session.configured;
    byId("otp-fields").disabled = busy || !session.configured;
    byId("admin-fields").disabled = busy || !isAdmin();
    byId("refresh-admin").disabled = busy || !isAdmin();
    logoutButton.disabled = busy || !session.user;
  }

  function clearAdmin() {
    for (const { name } of adminTables) {
      byId(`admin-${name}`).replaceChildren();
    }
  }

  function showSession(nextSession) {
    const previousUser = session.user?.email;
    const previousMode = userConnections();
    const previousEmailRegistry = session.slackEmailRegistry === true;
    session = nextSession;
    const legacy = legacyAdmin();
    if (!legacy || previousUser !== session.user?.email) {
      clearSourceWizard();
      if (sourcePanel) sourcePanel.open = false;
    }
    if (sourcePanel) sourcePanel.hidden = !legacy;
    byId("admin-connections-panel").hidden = !legacy;
    byId("admin-connections").replaceChildren();
    for (const action of ["suspend", "enable"]) {
      const option = byId(`admin-action-${action}`);
      option.hidden = option.disabled = !legacy;
    }
    loginView.hidden = Boolean(session.user);
    sessionView.hidden = !session.user;
    adminView.hidden = !isAdmin();
    explorerRoot.hidden = session.user?.role !== "user";
    // The workspace holds live connection state only for the current reader.
    if (explorerRoot.hidden || previousUser !== session.user?.email || previousMode !== userConnections()
        || previousEmailRegistry !== (session.slackEmailRegistry === true)) {
      window.DBExplorer.unmount();
    }
    if (!explorerRoot.hidden) window.DBExplorer.mount(explorerRoot, {
      userConnections: userConnections(), slackEmailRegistry: session.slackEmailRegistry === true,
    });
    byId("session-email").textContent = session.user?.email ?? "";
    byId("session-heading").textContent = isAdmin() ? "관리자" : "연결된 세션";
    document.title = session.user ? "DB 탐색기" : "로그인 | DB 탐색기";
    sessionStatus.textContent = "";
    loginStatus.textContent = session.configured ? "" : "현재 로그인 서비스를 사용할 수 없습니다.";
    if (!isAdmin()) {
      clearAdmin();
      byId("admin-form").reset();
    }
    if (session.user || !session.configured) {
      challenge = null;
      byId("login-form").reset();
      showCodeStep(false);
    }
  }

  async function run(work) {
    if (busy) {
      return;
    }
    const previousFocus = document.activeElement;
    busy = true;
    updateControls();
    let focus;
    try {
      focus = await work();
    } catch {
      const status = session.user ? sessionStatus : loginStatus;
      status.textContent = serviceError;
      focus = previousFocus;
    } finally {
      busy = false;
      updateControls();
      focus?.focus();
    }
  }

  function renderTable({ name, fields }, rows) {
    const fragment = document.createDocumentFragment();
    for (const row of rows) {
      const tr = document.createElement("tr");
      for (const field of fields) {
        const cell = document.createElement("td");
        cell.textContent = row[field] ?? "—";
        tr.append(cell);
      }
      fragment.append(tr);
    }
    if (rows.length === 0) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = fields.length;
      cell.textContent = "표시할 항목이 없습니다.";
      row.append(cell);
      fragment.append(row);
    }
    byId(`admin-${name}`).replaceChildren(fragment);
  }

  async function recoverAdminSession() {
    // Clear data immediately when the server rejects admin access.
    showSession({ configured: false, user: null, csrf: "" });
    showSession(await readSession());
    const status = session.user ? sessionStatus : loginStatus;
    status.textContent = "세션 또는 접근 권한을 확인해 주세요.";
    return session.user ? byId("session-heading") : emailInput;
  }

  async function loadAdmin(successMessage) {
    if (!isAdmin()) {
      return;
    }
    clearAdmin();
    sessionStatus.textContent = "관리 정보를 불러오는 중입니다.";
    const tables = legacyAdmin() ? adminTables : adminTables.filter(({ name }) => name !== "connections");
    const responses = await Promise.all(tables.map(({ name }) => api(`/api/admin/${name}`)));
    if (responses.some(({ status }) => status === 401 || status === 403)) {
      return recoverAdminSession();
    }
    if (responses.some((response) => !response.ok)) {
      throw new Error("Admin information unavailable");
    }
    const payloads = await Promise.all(responses.map((response) => response.json()));
    tables.forEach((table, index) => renderTable(table, payloads[index][table.name]));
    sessionStatus.textContent = successMessage;
  }

  async function refreshLoginSession() {
    showSession(await readSession());
    if (session.user) {
      return (await loadAdmin("관리 정보를 불러왔습니다.")) || byId("session-heading");
    }
    if (session.configured) {
      loginStatus.textContent = serviceError;
      return enteringCode ? codeInput : emailInput;
    }
  }

  async function requestCode(email) {
    loginStatus.textContent = "";
    const response = await api("/api/auth/request", { email });
    if (response.status === 403) {
      return refreshLoginSession();
    }
    if (response.status !== 202) {
      throw new Error("Code request failed");
    }
    const now = Date.now();
    challenge = { email, expiresAt: now + codeLifetimeMs, resendAt: now + resendDelayMs };
    showCodeStep(true);
    loginStatus.textContent = requestStatus;
    return codeInput;
  }

  byId("login-form").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!session.configured || session.user || enteringCode) {
      return;
    }
    const email = emailInput.value.trim();
    run(() => {
      if (email.toLowerCase() === challenge?.email.toLowerCase() && Date.now() < challenge.resendAt) {
        showCodeStep(true);
        loginStatus.textContent = requestStatus;
        return codeInput;
      }
      return requestCode(email);
    });
  });

  byId("change-email").addEventListener("click", () => {
    showCodeStep(false);
    loginStatus.textContent = "";
    emailInput.focus();
  });

  resendButton.addEventListener("click", () => {
    if (enteringCode && Date.now() >= challenge.resendAt) {
      run(() => requestCode(challenge.email));
    }
  });

  byId("otp-form").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!enteringCode || Date.now() >= challenge.expiresAt) {
      return;
    }
    run(async () => {
      loginStatus.textContent = "";
      const response = await api("/api/auth/verify", { email: challenge.email, code: codeInput.value });
      if (response.status === 401) {
        codeInput.value = "";
        loginStatus.textContent = "인증 번호를 확인할 수 없습니다. 다시 시도해 주세요.";
        return codeInput;
      }
      if (response.status === 403) {
        return refreshLoginSession();
      }
      if (!response.ok) {
        throw new Error("Verification failed");
      }
      showSession(await readSession());
      return (await loadAdmin("관리 정보를 불러왔습니다.")) || byId("session-heading");
    });
  });

  logoutButton.addEventListener("click", () => {
    run(async () => {
      const response = await api("/api/auth/logout", {});
      if (!response.ok && response.status !== 401 && response.status !== 403) {
        throw new Error("Logout failed");
      }
      showSession({ configured: false, user: null, csrf: "" });
      showSession(await readSession());
      if (session.user) {
        return (await loadAdmin(serviceError)) || byId("session-heading");
      }
      loginStatus.textContent = "로그아웃되었습니다.";
      return emailInput;
    });
  });

  byId("refresh-admin").addEventListener("click", () => {
    run(async () => (await loadAdmin("관리 정보를 새로고침했습니다.")) || byId("refresh-admin"));
  });

  byId("admin-form").addEventListener("submit", (event) => {
    event.preventDefault();
    if (!isAdmin()) {
      return;
    }
    const action = adminActionInput.value;
    if (!legacyAdmin() && action !== "add" && action !== "delete") return;
    run(async () => {
      const response = await api("/api/admin/users", {
        email: adminEmailInput.value.trim(),
        action
      });
      if (response.status === 401 || response.status === 403) {
        return recoverAdminSession();
      }
      if (!response.ok) {
        throw new Error("User update failed");
      }
      sessionStatus.textContent = "변경 사항을 저장했습니다.";
      return (await loadAdmin("변경 사항을 저장하고 관리 정보를 새로고침했습니다.")) || adminActionInput;
    });
  });

  run(async () => {
    showSession(await readSession());
    await loadAdmin("관리 정보를 불러왔습니다.");
  });
})();
