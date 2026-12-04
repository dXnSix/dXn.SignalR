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

  let connection = null;
  let currentToken = null;
  let currentRole = "Anonymous";
  let currentUserId = "";
  let currentGen = 0;
  let expiresUtcMs = 0;
  let capturedConnectionToken = null;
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

  function updateControls() {
    const connected = connection && connection.state === signalR.HubConnectionState.Connected;
    const hasAuth = connected && Boolean(currentToken) && Boolean(capturedConnectionToken);
    disconnectBtn.disabled = !connected;
    callPublicBtn.disabled = !connected;
    callWhoAmIBtn.disabled = !connected;
    callAdminBtn.disabled = !connected;
    callNotifyBtn.disabled = !connected;
    elevateAdminBtn.disabled = !hasAuth;
    rotateUserBtn.disabled = !hasAuth;
    test400Btn.disabled = !hasAuth;
    test403Btn.disabled = !hasAuth;
  }

  function updateRoleBadge() {
    roleBadgeEl.textContent = `Role: ${currentRole}${currentGen ? ` (gen ${currentGen})` : ""}`;
    if (currentRole === "Admin") {
      roleBadgeEl.className = "pill pill-admin";
    } else if (currentRole === "User") {
      roleBadgeEl.className = "pill pill-ok";
    } else {
      roleBadgeEl.className = "pill pill-muted";
    }
    infoGen.textContent = currentGen ? `gen=${currentGen}` : "—";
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

  async function mintJwt(userId, role, generation) {
    const ttlSeconds = Math.max(30, parseInt(ttlInput.value, 10) || 180);
    const resp = await fetch("/auth/token", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ userId, role, generation, ttlSeconds }),
    });
    if (!resp.ok) {
      throw new Error(`POST /auth/token failed (${resp.status}): ${await resp.text()}`);
    }
    return resp.json();
  }

  class TokenCapturingHttpClient extends signalR.DefaultHttpClient {
    async send(request) {
      const response = await super.send(request);
      if (request.url && request.url.includes("/negotiate") && response.statusCode === 200 && response.content) {
        try {
          const body = JSON.parse(response.content);
          if (body.connectionToken) {
            capturedConnectionToken = body.connectionToken;
            infoConnToken.textContent = capturedConnectionToken;
          }
        } catch (_) {}
      }
      return response;
    }
  }

  async function disconnect() {
    if (connection) {
      try { await connection.stop(); } catch (_) {}
      connection = null;
    }
    currentToken = null;
    currentRole = "Anonymous";
    currentGen = 0;
    expiresUtcMs = 0;
    capturedConnectionToken = null;
    connStatusEl.textContent = "Disconnected";
    connStatusEl.className = "pill pill-muted";
    infoConnId.textContent = "—";
    infoConnToken.textContent = "—";
    infoExp.textContent = "—";
    updateRoleBadge();
    updateControls();
  }

  async function connectAs(roleOrNull) {
    await disconnect();
    currentUserId = userIdInput.value.trim() || "web-alice";
    connStatusEl.textContent = "Connecting…";
    connStatusEl.className = "pill pill-warn";

    try {
      if (roleOrNull) {
        currentGen = 1;
        const issued = await mintJwt(currentUserId, roleOrNull, currentGen);
        currentToken = issued.token;
        expiresUtcMs = issued.expiresUtcMs;
        currentRole = roleOrNull;
        logEvent(`Minted HS256 JWT for '${currentUserId}' (role=${roleOrNull}, gen=1)`, "ok");
      } else {
        currentRole = "Anonymous";
        logEvent("Connecting anonymously (no Bearer token)…", "warn");
      }

      const urlOptions = {
        httpClient: new TokenCapturingHttpClient(console),
      };
      if (currentToken) {
        urlOptions.accessTokenFactory = () => currentToken;
      }

      connection = new signalR.HubConnectionBuilder()
        .withUrl("/hubs/enterprise", urlOptions)
        .configureLogging(signalR.LogLevel.Warning)
        .build();
      connection.serverTimeoutInMilliseconds = 120000;

      connection.on("AuthRefreshed", (role, gen) => {
        currentRole = role;
        currentGen = parseInt(gen, 10) || currentGen;
        updateRoleBadge();
        logEvent(`Server pushed AuthRefreshed(role=${role}, gen=${gen}) on live WebSocket!`, "accent");
      });

      connection.on("AdminAlert", (admin, message) => {
        logEvent(`AdminAlert from '${admin}': ${message}`, "accent");
      });

      connection.on("UserNotification", (sender, message) => {
        logEvent(`UserNotification from '${sender}': ${message}`, "ok");
      });

      connection.onclose((err) => {
        connStatusEl.textContent = "Disconnected";
        connStatusEl.className = "pill pill-err";
        logEvent(`Connection closed${err ? `: ${err}` : ""}`, "err");
        updateControls();
      });

      await connection.start();
      connStatusEl.textContent = `Connected (${currentUserId || "anon"})`;
      connStatusEl.className = "pill pill-ok";
      infoConnId.textContent = connection.connectionId || "—";
      updateRoleBadge();
      updateControls();
      startExpCountdown();
      logEvent(`Connected to /hubs/enterprise (connectionId=${connection.connectionId})`, "ok");
    } catch (err) {
      connStatusEl.textContent = "Failed";
      connStatusEl.className = "pill pill-err";
      logEvent(`Connect failed: ${err}`, "err");
      updateControls();
    }
  }

  async function performRefresh(targetRole) {
    if (!capturedConnectionToken) return;
    const nextGen = currentGen + 1;
    try {
      const issued = await mintJwt(currentUserId, targetRole, nextGen);
      const resp = await fetch("/hubs/enterprise/refresh", {
        method: "POST",
        headers: {
          "X-SignalR-Connection-Token": capturedConnectionToken,
          Authorization: `Bearer ${issued.token}`,
        },
      });
      const text = await resp.text();
      refreshOutput.textContent = `POST /hubs/enterprise/refresh -> HTTP ${resp.status}\n${text}`;
      if (resp.ok) {
        currentToken = issued.token;
        expiresUtcMs = issued.expiresUtcMs;
        currentGen = nextGen;
        currentRole = targetRole;
        updateRoleBadge();
        logEvent(
          `POST /refresh succeeded (HTTP ${resp.status}) -> role=${targetRole}, gen=${nextGen} WITHOUT disconnecting!`,
          "accent"
        );
      } else {
        logEvent(`POST /refresh rejected (HTTP ${resp.status}): ${text}`, "err");
      }
    } catch (err) {
      refreshOutput.textContent = `Refresh error: ${err}`;
      logEvent(`Refresh error: ${err}`, "err");
    }
  }

  connectAnonBtn.addEventListener("click", () => connectAs(null));
  connectUserBtn.addEventListener("click", () => connectAs("User"));
  connectAdminBtn.addEventListener("click", () => connectAs("Admin"));
  disconnectBtn.addEventListener("click", disconnect);

  elevateAdminBtn.addEventListener("click", () => performRefresh("Admin"));
  rotateUserBtn.addEventListener("click", () => performRefresh(currentRole === "Admin" ? "Admin" : "User"));

  test400Btn.addEventListener("click", async () => {
    const resp = await fetch(`/hubs/enterprise/refresh?id=${encodeURIComponent(capturedConnectionToken)}`, {
      method: "POST",
      headers: { Authorization: `Bearer ${currentToken}` },
    });
    const text = await resp.text();
    refreshOutput.textContent = `Query-only ?id= (no X-SignalR-Connection-Token) -> HTTP ${resp.status}\n${text}`;
    logEvent(`Security test (missing header): HTTP ${resp.status} (expected 400)`, resp.status === 400 ? "ok" : "err");
  });

  test403Btn.addEventListener("click", async () => {
    const otherJwt = await mintJwt("impostor-user", "Admin", currentGen + 1);
    const resp = await fetch("/hubs/enterprise/refresh", {
      method: "POST",
      headers: {
        "X-SignalR-Connection-Token": capturedConnectionToken,
        Authorization: `Bearer ${otherJwt.token}`,
      },
    });
    const text = await resp.text();
    refreshOutput.textContent = `Cross-user JWT ('impostor-user' on '${currentUserId}' socket) -> HTTP ${resp.status}\n${text}`;
    logEvent(`Security test (cross-user JWT): HTTP ${resp.status} (expected 403)`, resp.status === 403 ? "ok" : "err");
  });

  callPublicBtn.addEventListener("click", async () => {
    try {
      const res = await connection.invoke("PublicStatus");
      logEvent(`PublicStatus => ${JSON.stringify(res)}`, "ok");
    } catch (err) {
      logEvent(`PublicStatus failed: ${err}`, "err");
    }
  });

  callWhoAmIBtn.addEventListener("click", async () => {
    try {
      const id = await connection.invoke("WhoAmI");
      currentRole = id.role;
      currentGen = id.tokenGeneration;
      updateRoleBadge();
      logEvent(`WhoAmI => ${JSON.stringify(id)}`, "ok");
    } catch (err) {
      logEvent(`WhoAmI denied: ${err}`, "err");
    }
  });

  callAdminBtn.addEventListener("click", async () => {
    const msg = adminAlertInput.value.trim() || "Admin broadcast!";
    try {
      await connection.invoke("BroadcastAdminAlert", msg);
      logEvent(`BroadcastAdminAlert succeeded!`, "accent");
    } catch (err) {
      logEvent(`BroadcastAdminAlert denied (Admin policy required): ${err}`, "err");
    }
  });

  callNotifyBtn.addEventListener("click", async () => {
    const target = targetUserInput.value.trim() || "bob";
    const msg = userMsgInput.value.trim() || "Hello!";
    try {
      await connection.invoke("NotifyUser", target, msg);
      logEvent(`NotifyUser('${target}', "${msg}") sent via Clients.User(...)`, "ok");
    } catch (err) {
      logEvent(`NotifyUser denied: ${err}`, "err");
    }
  });

  // Auto-connect as Reader (User) on page load so the user can immediately test Admin denial & POST /refresh elevation!
  connectAs("User");
})();
