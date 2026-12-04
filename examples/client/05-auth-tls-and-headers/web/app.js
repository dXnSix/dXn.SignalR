(() => {
  const connBadge = document.getElementById("conn-badge");
  const roleBadge = document.getElementById("role-badge");
  const roleUserBtn = document.getElementById("role-user-btn");
  const roleAdminBtn = document.getElementById("role-admin-btn");
  const roleServiceBtn = document.getElementById("role-service-btn");
  const rotateTokenBtn = document.getElementById("rotate-token-btn");
  const disconnectBtn = document.getElementById("disconnect-btn");
  const headerApp = document.getElementById("header-app");
  const headerCorr = document.getElementById("header-corr");
  const skipNegToggle = document.getElementById("skip-neg-toggle");
  const test401NoneBtn = document.getElementById("test-401-none-btn");
  const test401BadBtn = document.getElementById("test-401-bad-btn");
  const tlsSummary = document.getElementById("tls-summary");
  const whoamiBtn = document.getElementById("whoami-btn");
  const adminBtn = document.getElementById("admin-btn");
  const echoInput = document.getElementById("echo-input");
  const echoBtn = document.getElementById("echo-btn");
  const rpcResult = document.getElementById("rpc-result");
  const rustBadge = document.getElementById("rust-badge");
  const rustStatus = document.getElementById("rust-status");

  let auditLog = [];

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function showResult(title, payload) {
    const time = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    rpcResult.textContent = `// ${title} (${time})\n${JSON.stringify(payload, null, 2)}`;
  }

  function renderAudit() {
    if (auditLog.length === 0) {
      rustStatus.textContent = "No audit events yet.";
      return;
    }
    rustStatus.textContent = auditLog
      .slice(0, 8)
      .map((ev) => {
        const t = new Date(ev.timestampMs || Date.now()).toLocaleTimeString([], {
          hour: "2-digit",
          minute: "2-digit",
          second: "2-digit",
        });
        return `[${t}] ${ev.ok ? "OK" : "ERR"} ${ev.action}\n${JSON.stringify(ev.detail)}`;
      })
      .join("\n\n");
  }

  function applyState(state) {
    if (!state) return;
    const connected = Boolean(state.connected);
    disconnectBtn.disabled = !connected;
    rotateTokenBtn.disabled = !connected;
    whoamiBtn.disabled = !connected;
    adminBtn.disabled = !connected;
    echoBtn.disabled = !connected;

    if (connected) {
      setStatus(
        state.skipNegotiation ? "Connected (wss:// skip_negotiation)" : "Connected (HTTPS/WSS Bearer)",
        "ok"
      );
      roleBadge.textContent = `Role: ${state.role} (gen #${state.tokenGeneration})`;
      rustBadge.className = "badge badge-ok";
      rustBadge.innerHTML = `<span class="dot"></span>HTTPS/WSS Verified (rotations: ${state.rotations ?? 0})`;
    } else {
      setStatus("Disconnected", "idle");
      roleBadge.textContent = "Role: none";
      rustBadge.className = "badge badge-warn";
      rustBadge.innerHTML = `<span class="dot"></span>Disconnected`;
    }

    tlsSummary.textContent = JSON.stringify(
      {
        httpsEndpoint: state.httpsEndpoint,
        ephemeralCaBytes: state.caBytes,
        tlsVerifier: "tls-webpki-roots + with_additional_root_certificates_pem",
        skipNegotiation: state.skipNegotiation,
        connectionId: state.connectionId,
        tokenGeneration: state.tokenGeneration,
        rotations: state.rotations,
      },
      null,
      2
    );
  }

  async function postJson(url, body) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    return resp.json();
  }

  async function connectRole(role) {
    setStatus(`Connecting (${role})...`, "warn");
    const data = await postJson("/api/connect", {
      role,
      clientApp: headerApp.value.trim() || "dxn-security-demo",
      correlationId: headerCorr.value.trim() || "corr",
      skipNegotiation: skipNegToggle.checked,
    });
    if (data.ok) {
      applyState(data.state);
      showResult(`Connected over HTTPS/WSS as ${role}`, data.snapshot);
    } else {
      setStatus("Connect Error", "danger");
      showResult("HTTPS/WSS Connect Failed", data);
    }
  }

  roleUserBtn.addEventListener("click", () => connectRole("user"));
  roleAdminBtn.addEventListener("click", () => connectRole("admin"));
  roleServiceBtn.addEventListener("click", () => connectRole("service"));

  rotateTokenBtn.addEventListener("click", async () => {
    const data = await postJson("/api/rotate");
    if (data.ok) {
      applyState(data.state);
      showResult("Rotated Bearer Token via with_access_token_factory", data.snapshot);
    } else {
      showResult("Token Rotation Error", data);
    }
  });

  disconnectBtn.addEventListener("click", async () => {
    const data = await postJson("/api/disconnect");
    applyState(data.state);
  });

  test401NoneBtn.addEventListener("click", async () => {
    const data = await postJson("/api/probe-401", { badToken: false });
    showResult("Rust HTTPS 401 Probe (Missing Token)", data);
  });

  test401BadBtn.addEventListener("click", async () => {
    const data = await postJson("/api/probe-401", { badToken: true });
    showResult("Rust HTTPS 401 Probe (Invalid Token)", data);
  });

  whoamiBtn.addEventListener("click", async () => {
    const data = await postJson("/api/whoami");
    if (data.ok) {
      applyState(data.state);
      showResult("WhoAmI() over HTTPS/WSS", data.snapshot);
    } else {
      showResult("WhoAmI Error", data);
    }
  });

  echoBtn.addEventListener("click", async () => {
    const data = await postJson("/api/echo", { text: echoInput.value || "ping" });
    showResult("VerifyEcho() over HTTPS/WSS", data);
  });

  adminBtn.addEventListener("click", async () => {
    const data = await postJson("/api/admin", { command: "rotate-cluster-keys" });
    showResult(data.ok ? "AdminAction() — Authorized" : "AdminAction() — Denied (HubException)", data);
  });

  async function boot() {
    const resp = await fetch("/api/state");
    const state = await resp.json();
    applyState(state);
    auditLog = state.audit || [];
    renderAudit();
    if (state.lastSnapshot) {
      showResult("Active Rust HTTPS/WSS SecuritySnapshot", state.lastSnapshot);
    }

    const es = new EventSource("/events");
    es.addEventListener("status", (ev) => applyState(JSON.parse(ev.data)));
    es.addEventListener("audit", (ev) => {
      auditLog.unshift(JSON.parse(ev.data));
      if (auditLog.length > 30) auditLog.pop();
      renderAudit();
    });
  }

  boot();
})();
