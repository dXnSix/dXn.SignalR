(() => {
  const connBadge = document.getElementById("conn-badge");
  const roleBadge = document.getElementById("role-badge");
  const mintUserBtn = document.getElementById("mint-user-btn");
  const mintAdminBtn = document.getElementById("mint-admin-btn");
  const rotateTokenBtn = document.getElementById("rotate-token-btn");
  const tokenInput = document.getElementById("token-input");
  const jwtDecoded = document.getElementById("jwt-decoded");
  const headerApp = document.getElementById("header-app");
  const headerCorr = document.getElementById("header-corr");
  const skipNegToggle = document.getElementById("skip-neg-toggle");
  const connectBtn = document.getElementById("connect-btn");
  const disconnectBtn = document.getElementById("disconnect-btn");
  const test401NoneBtn = document.getElementById("test-401-none-btn");
  const test401BadBtn = document.getElementById("test-401-bad-btn");
  const whoamiBtn = document.getElementById("whoami-btn");
  const adminBtn = document.getElementById("admin-btn");
  const echoInput = document.getElementById("echo-input");
  const echoBtn = document.getElementById("echo-btn");
  const rpcResult = document.getElementById("rpc-result");
  const rustBadge = document.getElementById("rust-badge");
  const rustStatus = document.getElementById("rust-status");

  let connection = null;
  let currentRole = "user";
  let corrSeq = 1;

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function setConnectedUi(connected) {
    disconnectBtn.disabled = !connected;
    rotateTokenBtn.disabled = !connected;
    whoamiBtn.disabled = !connected;
    adminBtn.disabled = !connected;
    echoBtn.disabled = !connected;
  }

  function showResult(title, payload) {
    const time = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    rpcResult.textContent = `// ${title} (${time})\n${JSON.stringify(payload, null, 2)}`;
  }

  function decodeJwt(token) {
    const parts = token.split(".");
    if (parts.length !== 3) {
      jwtDecoded.textContent = "Not a 3-part JWT (raw bearer token).";
      return;
    }
    try {
      const decodePart = (b64url) => {
        const padded = b64url.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (b64url.length % 4)) % 4);
        return JSON.parse(atob(padded));
      };
      const decoded = {
        header: decodePart(parts[0]),
        payload: decodePart(parts[1]),
      };
      jwtDecoded.textContent = JSON.stringify(decoded, null, 2);
      roleBadge.textContent = `Role: ${decoded.payload.role || "user"} (gen #${decoded.payload.gen})`;
    } catch {
      jwtDecoded.textContent = "Unable to decode JWT payload.";
    }
  }

  async function mintToken(role) {
    currentRole = role;
    const resp = await fetch(`/api/token?role=${encodeURIComponent(role)}`, { method: "POST" });
    const data = await resp.json();
    tokenInput.value = data.token;
    decodeJwt(data.token);
    return data.token;
  }

  async function connectWithToken() {
    if (connection) {
      await connection.stop();
      connection = null;
    }

    const token = tokenInput.value.trim();
    if (!token) {
      showResult("Missing Token", { hint: "Click 'Mint User JWT' or 'Mint Admin JWT' first, or use 'Test No Token (Expect 401)'." });
      return;
    }

    const skipNeg = skipNegToggle.checked;
    const appHeader = headerApp.value.trim() || "browser-auth-workbench";
    const corrHeader = headerCorr.value.trim() || `corr-ui-${String(corrSeq++).padStart(4, "0")}`;
    const hubPath = skipNeg
      ? `/direct?client_app=${encodeURIComponent(appHeader)}&correlation_id=${encodeURIComponent(corrHeader)}`
      : "/secure";

    setStatus(skipNeg ? "Connecting (Direct WS)..." : "Connecting (Negotiated)...", "warn");

    const options = {
      accessTokenFactory: () => tokenInput.value.trim(),
      headers: {
        "X-Client-App": appHeader,
        "X-Correlation-Id": corrHeader,
      },
    };
    if (skipNeg) {
      options.skipNegotiation = true;
      options.transport = signalR.HttpTransportType.WebSockets;
    }

    connection = new signalR.HubConnectionBuilder()
      .withUrl(hubPath, options)
      .configureLogging(signalR.LogLevel.Information)
      .build();

    connection.onclose((err) => {
      setStatus("Disconnected", err ? "danger" : "idle");
      setConnectedUi(false);
    });

    try {
      await connection.start();
      setStatus(
        skipNeg ? "Connected (skipNegotiation WS)" : "Connected (Negotiated Bearer)",
        "ok"
      );
      setConnectedUi(true);
      const snapshot = await connection.invoke("WhoAmI");
      showResult("Connected + WhoAmI()", {
        mode: skipNeg ? "skipNegotiation (/direct)" : "negotiated (/secure)",
        connectionId: connection.connectionId || null,
        snapshot,
      });
    } catch (err) {
      setStatus("Auth / Connect Error", "danger");
      setConnectedUi(false);
      showResult("Connection Rejected", { error: err?.message || String(err) });
    }
  }

  async function testUnauthorized(withBadToken) {
    const headers = {};
    if (withBadToken) {
      headers.Authorization = "Bearer invalid-forged-token";
    }
    const resp = await fetch("/secure/negotiate?negotiateVersion=1", {
      method: "POST",
      headers,
    });
    let body = null;
    try {
      body = await resp.json();
    } catch {
      body = await resp.text();
    }
    showResult(
      withBadToken ? "Invalid Token Probe (/secure/negotiate)" : "No Token Probe (/secure/negotiate)",
      { httpStatus: resp.status, ok: resp.ok, body }
    );
  }

  async function pollRustStatus() {
    try {
      const resp = await fetch("/api/rust-status");
      const data = await resp.json();
      rustStatus.textContent = JSON.stringify(data, null, 2);
      if (data.connected) {
        rustBadge.className = "badge badge-ok";
        rustBadge.innerHTML = `<span class="dot"></span>Live HTTPS/WSS (gen #${data.tokenGeneration})`;
      } else {
        rustBadge.className = "badge badge-warn";
        rustBadge.innerHTML = `<span class="dot"></span>Waiting for Rust client`;
      }
    } catch (err) {
      rustStatus.textContent = `Failed to poll /api/rust-status: ${err}`;
    }
  }

  mintUserBtn.addEventListener("click", () => mintToken("user"));
  mintAdminBtn.addEventListener("click", () => mintToken("admin"));
  tokenInput.addEventListener("input", () => decodeJwt(tokenInput.value.trim()));

  rotateTokenBtn.addEventListener("click", async () => {
    corrSeq += 1;
    headerCorr.value = `corr-ui-${String(corrSeq).padStart(4, "0")}`;
    await mintToken(currentRole);
    await connectWithToken();
  });

  connectBtn.addEventListener("click", connectWithToken);
  disconnectBtn.addEventListener("click", async () => {
    if (connection) {
      await connection.stop();
      connection = null;
    }
  });

  test401NoneBtn.addEventListener("click", () => testUnauthorized(false));
  test401BadBtn.addEventListener("click", () => testUnauthorized(true));

  whoamiBtn.addEventListener("click", async () => {
    if (!connection) return;
    const snap = await connection.invoke("WhoAmI");
    showResult("WhoAmI()", snap);
  });

  echoBtn.addEventListener("click", async () => {
    if (!connection) return;
    const reply = await connection.invoke("VerifyEcho", echoInput.value || "ping");
    showResult("VerifyEcho()", { reply });
  });

  adminBtn.addEventListener("click", async () => {
    if (!connection) return;
    try {
      const res = await connection.invoke("AdminAction", "rotate-cluster-keys");
      showResult("AdminAction() — Allowed", { result: res });
    } catch (err) {
      showResult("AdminAction() — Denied by Role Check", { error: err?.message || String(err) });
    }
  });

  // Boot: mint a User JWT and connect automatically, plus poll the live Rust HTTPS/WSS client!
  (async () => {
    await mintToken("user");
    await connectWithToken();
    await pollRustStatus();
    setInterval(pollRustStatus, 3000);
  })();
})();
