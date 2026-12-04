(() => {
  const connStatusEl = document.getElementById("connStatus");
  const roleBadgeEl = document.getElementById("roleBadge");
  const userIdInput = document.getElementById("userIdInput");
  const ttlInput = document.getElementById("ttlInput");
  const connectAnonBtn = document.getElementById("connectAnonBtn");
  const connectUserBtn = document.getElementById("connectUserBtn");
  const connectAdminBtn = document.getElementById("connectAdminBtn");
  const disconnectBtn = document.getElementById("disconnectBtn");

  const infoConnId = document.getElementById("infoConnId");
  const infoConnToken = document.getElementById("infoConnToken");
  const infoGen = document.getElementById("infoGen");
  const infoExp = document.getElementById("infoExp");

  const elevateAdminBtn = document.getElementById("elevateAdminBtn");
  const rotateUserBtn = document.getElementById("rotateUserBtn");
  const test400Btn = document.getElementById("test400Btn");
  const test403Btn = document.getElementById("test403Btn");
  const refreshOutput = document.getElementById("refreshOutput");

  const callPublicBtn = document.getElementById("callPublicBtn");
  const callWhoAmIBtn = document.getElementById("callWhoAmIBtn");
  const adminAlertInput = document.getElementById("adminAlertInput");
  const callAdminBtn = document.getElementById("callAdminBtn");
  const targetUserInput = document.getElementById("targetUserInput");
  const userMsgInput = document.getElementById("userMsgInput");
  const callNotifyBtn = document.getElementById("callNotifyBtn");
  const eventLog = document.getElementById("eventLog");

  let connected = false;
  let hasToken = false;
  let currentRole = "Anonymous";
  let currentGen = 0;
  let expiresUtcMs = 0;
  let expTimer = null;

  function logEvent(text, cls = "") {
    const div = document.createElement("div");
    div.className = `log-line ${cls}`.trim();
    const ts = new Date().toLocaleTimeString([], { hour12: false });
    div.textContent = `[${ts}] ${text}`;
    eventLog.prepend(div);
    while (eventLog.children.length > 80) {
      eventLog.lastChild.remove();
    }
  }

  function applyState(st) {
    connected = Boolean(st.connected);
    hasToken = Boolean(st.hasToken);
    currentRole = st.role || "Anonymous";
    currentGen = st.tokenGeneration || 0;
    expiresUtcMs = st.expiresUtcMs || 0;

    connStatusEl.textContent = connected
      ? `Connected (${st.role === "Anonymous" ? "anon" : st.userId || "user"})`
      : "Disconnected";
    connStatusEl.className = `pill ${connected ? "pill-ok" : "pill-muted"}`;

    roleBadgeEl.textContent = `Role: ${currentRole}${currentGen ? ` (gen ${currentGen})` : ""}`;
    if (currentRole === "Admin") {
      roleBadgeEl.className = "pill pill-admin";
    } else if (currentRole === "User") {
      roleBadgeEl.className = "pill pill-ok";
    } else {
      roleBadgeEl.className = "pill pill-muted";
    }

    infoConnId.textContent = st.connectionId || "—";
    infoConnToken.textContent = st.connectionToken || "—";
    infoGen.textContent = currentGen ? `gen=${currentGen}` : "—";
    if (!expiresUtcMs) infoExp.textContent = "—";

    const canRefresh = connected && hasToken;
    disconnectBtn.disabled = !connected;
    callPublicBtn.disabled = !connected;
    callWhoAmIBtn.disabled = !connected;
    callAdminBtn.disabled = !connected;
    callNotifyBtn.disabled = !connected;
    elevateAdminBtn.disabled = !canRefresh;
    rotateUserBtn.disabled = !canRefresh;
    test400Btn.disabled = !canRefresh;
    test403Btn.disabled = !canRefresh;
  }

  function startExpCountdown() {
    if (expTimer) clearInterval(expTimer);
    expTimer = setInterval(() => {
      if (!expiresUtcMs) {
        infoExp.textContent = "—";
        return;
      }
      const rem = Math.max(0, Math.round((expiresUtcMs - Date.now()) / 1000));
      infoExp.textContent = `${rem}s remaining`;
    }, 1000);
  }

  async function postJson(url, payload) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const body = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(body.error || `HTTP ${resp.status}`);
    return body;
  }

  async function connectAs(roleOrNull) {
    connStatusEl.textContent = "Connecting…";
    connStatusEl.className = "pill pill-warn";
    try {
      const state = await postJson("/api/connect", {
        role: roleOrNull,
        userId: userIdInput.value.trim() || "web-alice",
        ttlSeconds: Math.max(30, parseInt(ttlInput.value, 10) || 180),
      });
      applyState(state);
    } catch (err) {
      connStatusEl.textContent = "Failed";
      connStatusEl.className = "pill pill-err";
      logEvent(`Connect failed: ${err.message}`, "err");
    }
  }

  async function performRefresh(targetRole) {
    try {
      const res = await postJson("/api/refresh", {
        targetRole,
        ttlSeconds: Math.max(30, parseInt(ttlInput.value, 10) || 180),
      });
      refreshOutput.textContent = `POST /hubs/enterprise/refresh -> HTTP ${res.status}\n${res.body}`;
      if (res.state) applyState(res.state);
    } catch (err) {
      refreshOutput.textContent = `Refresh error: ${err.message}`;
      logEvent(`Refresh error: ${err.message}`, "err");
    }
  }

  connectAnonBtn.addEventListener("click", () => connectAs(null));
  connectUserBtn.addEventListener("click", () => connectAs("User"));
  connectAdminBtn.addEventListener("click", () => connectAs("Admin"));
  disconnectBtn.addEventListener("click", async () => {
    try {
      const state = await postJson("/api/disconnect", {});
      applyState(state);
    } catch (err) {
      logEvent(`Disconnect error: ${err.message}`, "err");
    }
  });

  elevateAdminBtn.addEventListener("click", () => performRefresh("Admin"));
  rotateUserBtn.addEventListener("click", () => performRefresh(currentRole === "Admin" ? "Admin" : "User"));

  test400Btn.addEventListener("click", async () => {
    try {
      const res = await postJson("/api/refresh/test-400", {});
      refreshOutput.textContent = `Query-only ?id= (no X-SignalR-Connection-Token) -> HTTP ${res.status}\n${res.body}`;
    } catch (err) {
      refreshOutput.textContent = `Test 400 error: ${err.message}`;
    }
  });

  test403Btn.addEventListener("click", async () => {
    try {
      const res = await postJson("/api/refresh/test-403", {});
      refreshOutput.textContent = `Cross-user JWT ('impostor-user') -> HTTP ${res.status}\n${res.body}`;
    } catch (err) {
      refreshOutput.textContent = `Test 403 error: ${err.message}`;
    }
  });

  callPublicBtn.addEventListener("click", () => postJson("/api/invoke/public-status", {}).catch(() => {}));
  callWhoAmIBtn.addEventListener("click", () => postJson("/api/invoke/who-am-i", {}).catch(() => {}));
  callAdminBtn.addEventListener("click", () =>
    postJson("/api/invoke/admin-alert", {
      message: adminAlertInput.value.trim() || "Live elevated Admin alert!",
    }).catch(() => {})
  );
  callNotifyBtn.addEventListener("click", () =>
    postJson("/api/invoke/notify-user", {
      targetUserId: targetUserInput.value.trim() || "bob",
      message: userMsgInput.value.trim() || "Hello!",
    }).catch(() => {})
  );

  function connectEvents() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "log") {
          logEvent(msg.text, msg.level || "");
        } else if (msg.type === "state") {
          applyState(msg);
        }
      } catch (_) {}
    };
  }

  async function boot() {
    startExpCountdown();
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      if (state.userId) userIdInput.value = state.userId;
      applyState(state);
      eventLog.innerHTML = "";
      for (const entry of state.events || []) {
        logEvent(entry.text, entry.level || "");
      }
      connectEvents();
    } catch (err) {
      connStatusEl.textContent = "Client UI Offline";
      connStatusEl.className = "pill pill-err";
      logEvent(`Failed to load /api/state: ${err}`, "err");
    }
  }

  boot();
})();
