(() => {
  const DEV_JWT_SECRET = "dxn-signalr-ex-05-jwt-hs256-secret-change-in-prod";

  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    uidPill: document.getElementById("uidPill"),
    probeDispatchBtn: document.getElementById("probeDispatchBtn"),
    probeAnonBtn: document.getElementById("probeAnonBtn"),
    probeExpiredBtn: document.getElementById("probeExpiredBtn"),
    probeSpoofBtn: document.getElementById("probeSpoofBtn"),
    probeOutput: document.getElementById("probeOutput"),
    subInput: document.getElementById("subInput"),
    roleInput: document.getElementById("roleInput"),
    ttlInput: document.getElementById("ttlInput"),
    jwtBox: document.getElementById("jwtBox"),
    mintValidBtn: document.getElementById("mintValidBtn"),
    mintExpiredBtn: document.getElementById("mintExpiredBtn"),
    connectBtn: document.getElementById("connectBtn"),
    disconnectBtn: document.getElementById("disconnectBtn"),
    merchantSubInput: document.getElementById("merchantSubInput"),
    subscribeMerchantBtn: document.getElementById("subscribeMerchantBtn"),
    whoAmIBtn: document.getElementById("whoAmIBtn"),
    profileJson: document.getElementById("profileJson"),
    orderIdInput: document.getElementById("orderIdInput"),
    customerIdInput: document.getElementById("customerIdInput"),
    webhookMerchantInput: document.getElementById("webhookMerchantInput"),
    orderStatusSelect: document.getElementById("orderStatusSelect"),
    webhookKeyInput: document.getElementById("webhookKeyInput"),
    fireWebhookBtn: document.getElementById("fireWebhookBtn"),
    fireBadKeyBtn: document.getElementById("fireBadKeyBtn"),
    webhookStatus: document.getElementById("webhookStatus"),
    alertFeed: document.getElementById("alertFeed"),
    clearFeedBtn: document.getElementById("clearFeedBtn"),
  };

  let connection = null;
  let seq = 9042;

  function nowStr() {
    return new Date().toLocaleTimeString([], { hour12: false });
  }

  function addAlert(title, body, kind = "") {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const t = document.createElement("span");
    t.className = "msg-title";
    t.textContent = title;
    const tm = document.createElement("span");
    tm.className = "mono";
    tm.textContent = nowStr();
    meta.append(t, tm);
    const p = document.createElement("div");
    p.textContent = body;
    div.append(meta, p);
    el.alertFeed.appendChild(div);
    el.alertFeed.scrollTop = el.alertFeed.scrollHeight;
  }

  function base64UrlEncode(bytes) {
    let bin = "";
    for (const b of bytes) bin += String.fromCharCode(b);
    return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
  }

  async function signHs256Jwt(claims, secret = DEV_JWT_SECRET) {
    const enc = new TextEncoder();
    const header = base64UrlEncode(enc.encode(JSON.stringify({ alg: "HS256", typ: "JWT" })));
    const payload = base64UrlEncode(enc.encode(JSON.stringify(claims)));
    const signingInput = `${header}.${payload}`;
    const key = await crypto.subtle.importKey(
      "raw",
      enc.encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"]
    );
    const sigBuf = await crypto.subtle.sign("HMAC", key, enc.encode(signingInput));
    const sig = base64UrlEncode(new Uint8Array(sigBuf));
    return `${signingInput}.${sig}`;
  }

  async function mintJwt(ttlSeconds) {
    const sub = el.subInput.value.trim() || "customer-42";
    const role = el.roleInput.value.trim() || "buyer";
    const exp = Math.floor(Date.now() / 1000) + ttlSeconds;
    const jwt = await signHs256Jwt({ sub, role, exp });
    el.jwtBox.value = jwt;
    return jwt;
  }

  function setConnected(state) {
    el.connBadge.className = `status-pill status-${state}`;
    el.connText.textContent =
      state === "connected" ? "Connected" : state === "connecting" ? "Connecting..." : "Disconnected";
    const ok = state === "connected";
    el.disconnectBtn.disabled = !ok;
    el.merchantSubInput.disabled = !ok;
    el.subscribeMerchantBtn.disabled = !ok;
    el.whoAmIBtn.disabled = !ok;
  }

  async function refreshWhoAmI() {
    if (!connection) return;
    const profile = await connection.invoke("WhoAmI");
    el.uidPill.textContent = `uid: ${profile.userId || "none"}`;
    el.profileJson.textContent = JSON.stringify(profile, null, 2);
    return profile;
  }

  async function connectWithJwt() {
    if (connection) {
      const old = connection;
      connection = null;
      await old.stop();
    }
    const jwt = el.jwtBox.value.trim();
    if (!jwt) {
      addAlert("Missing JWT", "Mint or paste an HS256 JWT before connecting.", "sec");
      return;
    }
    setConnected("connecting");

    const conn = new signalR.HubConnectionBuilder()
      .withUrl("/hubs/orders", {
        transport: signalR.HttpTransportType.WebSockets,
        accessTokenFactory: () => jwt,
      })
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    conn.on("OrderStatusChanged", (orderId, status) => {
      addAlert(
        "OrderStatusChanged (send_user -> uid:)",
        `Order ${orderId} transitioned to '${status}'`,
        "user-push"
      );
    });

    conn.on("MerchantOrderAlert", (orderId, customerId, status) => {
      addAlert(
        "MerchantOrderAlert (send_group -> merchant:)",
        `Order ${orderId} for customer '${customerId}' is now '${status}'`,
        "group-push"
      );
    });

    conn.onclose(() => {
      if (connection === conn) {
        connection = null;
        setConnected("disconnected");
        el.uidPill.textContent = "uid: —";
      }
    });

    try {
      await conn.start();
      connection = conn;
      setConnected("connected");
      const profile = await refreshWhoAmI();
      const merchant = el.merchantSubInput.value.trim() || "acme";
      const grp = await conn.invoke("SubscribeMerchant", merchant);
      addAlert(
        "Authenticated via Edge HS256 JWT",
        `Verified userId='${profile.userId}', role='${profile.role}', subscribed to group '${grp}'`,
        "user-push"
      );
    } catch (err) {
      setConnected("disconnected");
      el.profileJson.textContent = `Connection rejected by Edge Worker:\n${err.message || err}`;
      addAlert("Edge Auth Rejected", err.message || String(err), "sec");
    }
  }

  el.probeDispatchBtn.addEventListener("click", async () => {
    const resp = await fetch("/__dispatch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    });
    const text = await resp.text();
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent = `POST /__dispatch -> HTTP ${resp.status} ${resp.statusText}\nBody: ${text}`;
    addAlert(`Security Probe: /__dispatch -> HTTP ${resp.status}`, text, "sec");
  });

  el.probeAnonBtn.addEventListener("click", async () => {
    const resp = await fetch("/hubs/orders/negotiate?negotiateVersion=1", { method: "POST" });
    const text = await resp.text();
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent = `Unauthenticated POST /hubs/orders/negotiate -> HTTP ${resp.status} ${resp.statusText} (0 DO wake)\nBody: ${text}`;
    addAlert(`Security Probe: Unauthenticated /negotiate -> HTTP ${resp.status}`, text || "Unauthorized at Edge", "sec");
  });

  el.probeExpiredBtn.addEventListener("click", async () => {
    const expiredJwt = await signHs256Jwt({
      sub: el.subInput.value.trim() || "customer-42",
      role: "buyer",
      exp: Math.floor(Date.now() / 1000) - 60,
    });
    const resp = await fetch("/hubs/orders/negotiate?negotiateVersion=1", {
      method: "POST",
      headers: { Authorization: `Bearer ${expiredJwt}` },
    });
    const text = await resp.text();
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent = `Expired JWT POST /hubs/orders/negotiate -> HTTP ${resp.status} ${resp.statusText} (0 DO wake)\nBody: ${text}`;
    addAlert(`Security Probe: Expired JWT -> HTTP ${resp.status}`, text || "Expired token rejected at Edge", "sec");
  });

  el.probeSpoofBtn.addEventListener("click", async () => {
    const validJwt = await mintJwt(600);
    const resp = await fetch("/hubs/orders/negotiate?negotiateVersion=1", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${validJwt}`,
        "X-SignalR-User-Id": "spoofed-admin",
      },
    });
    const body = await resp.text();
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent =
      `POST /hubs/orders/negotiate with valid JWT + spoofed header "X-SignalR-User-Id: spoofed-admin" -> HTTP ${resp.status}\n` +
      `EdgeWorkerRouter stripped all client X-SignalR-* headers and signed token strictly for sub="${el.subInput.value.trim()}".\n` +
      `Negotiate payload: ${body}`;
    if (connection) await refreshWhoAmI();
  });

  el.mintValidBtn.addEventListener("click", async () => {
    const ttl = Math.max(30, Number(el.ttlInput.value) || 600);
    await mintJwt(ttl);
    addAlert("Minted Valid HS256 JWT", `sub=${el.subInput.value.trim()}, role=${el.roleInput.value.trim()}, ttl=${ttl}s`);
  });

  el.mintExpiredBtn.addEventListener("click", async () => {
    await mintJwt(-60);
    addAlert("Minted Expired HS256 JWT", "exp set to 60s in the past — connecting will fail with HTTP 401 at Edge", "sec");
  });

  el.connectBtn.addEventListener("click", connectWithJwt);
  el.disconnectBtn.addEventListener("click", async () => {
    if (!connection) return;
    const old = connection;
    connection = null;
    await old.stop();
    setConnected("disconnected");
  });

  el.whoAmIBtn.addEventListener("click", refreshWhoAmI);
  el.subscribeMerchantBtn.addEventListener("click", async () => {
    if (!connection) return;
    const m = el.merchantSubInput.value.trim();
    if (!m) return;
    const grp = await connection.invoke("SubscribeMerchant", m);
    addAlert("Subscribed Merchant Group", `Added to SQLite group '${grp}'`, "group-push");
  });

  async function fireWebhook(overrideKey = null) {
    const payload = {
      orderId: el.orderIdInput.value.trim() || `ORD-${seq}`,
      customerId: el.customerIdInput.value.trim() || "customer-42",
      merchant: el.webhookMerchantInput.value.trim() || "acme",
      status: el.orderStatusSelect.value,
    };
    const key = overrideKey !== null ? overrideKey : el.webhookKeyInput.value;
    const resp = await fetch("/webhooks/order-event", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Webhook-Key": key,
      },
      body: JSON.stringify(payload),
    });
    const text = await resp.text();
    el.webhookStatus.classList.remove("muted");
    el.webhookStatus.textContent = `POST /webhooks/order-event -> HTTP ${resp.status} (${text})\nPayload: ${JSON.stringify(payload)}`;
    if (resp.ok) {
      seq += 1;
      el.orderIdInput.value = `ORD-${seq}`;
    } else {
      addAlert(`Webhook Rejected (HTTP ${resp.status})`, text, "sec");
    }
  }

  el.fireWebhookBtn.addEventListener("click", () => fireWebhook(null));
  el.fireBadKeyBtn.addEventListener("click", () => fireWebhook("invalid-secret-key"));
  el.clearFeedBtn.addEventListener("click", () => { el.alertFeed.innerHTML = ""; });

  (async () => {
    await mintJwt(600);
    await connectWithJwt();
  })();
})();
