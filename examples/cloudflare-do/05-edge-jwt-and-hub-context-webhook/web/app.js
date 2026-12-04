(() => {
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

  let seq = 9042;

  function fmtTime(ms) {
    return new Date(ms || Date.now()).toLocaleTimeString([], { hour12: false });
  }

  function addAlert({ title, body, kind = "", timestampMs = null }) {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const t = document.createElement("span");
    t.className = "msg-title";
    t.textContent = title;
    const tm = document.createElement("span");
    tm.className = "mono";
    tm.textContent = fmtTime(timestampMs);
    meta.append(t, tm);
    const p = document.createElement("div");
    p.textContent = body;
    div.append(meta, p);
    el.alertFeed.appendChild(div);
    el.alertFeed.scrollTop = el.alertFeed.scrollHeight;
  }

  function applyState(snap) {
    const ok = Boolean(snap.connected);
    el.connBadge.className = `status-pill status-${ok ? "connected" : "disconnected"}`;
    el.connText.textContent = ok ? "Connected" : "Disconnected";
    el.disconnectBtn.disabled = !ok;
    el.merchantSubInput.disabled = !ok;
    el.subscribeMerchantBtn.disabled = !ok;
    el.whoAmIBtn.disabled = !ok;

    if (snap.activeJwt && !el.jwtBox.value) {
      el.jwtBox.value = snap.activeJwt;
    }
    if (snap.profile) {
      el.uidPill.textContent = `uid: ${snap.profile.userId || "none"}`;
      el.profileJson.textContent = JSON.stringify(snap.profile, null, 2);
    } else {
      el.uidPill.textContent = "uid: —";
    }
  }

  async function apiPost(path, payload = {}) {
    const resp = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
    return data;
  }

  async function loadInitialState() {
    const resp = await fetch("/api/state");
    if (!resp.ok) return;
    const snap = await resp.json();
    el.jwtBox.value = snap.activeJwt || "";
    applyState(snap);
    el.alertFeed.innerHTML = "";
    for (const a of snap.alerts || []) addAlert(a);
  }

  function startSse() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "state" && msg.snapshot) {
          applyState(msg.snapshot);
        } else if (msg.type === "alert" && msg.alert) {
          addAlert(msg.alert);
        }
      } catch (_) {}
    };
  }

  el.probeDispatchBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/probe/dispatch");
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent = `POST /__dispatch -> HTTP ${res.status}\nBody: ${res.body}`;
  });

  el.probeAnonBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/probe/anon");
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent = `Unauthenticated POST /hubs/orders/negotiate -> HTTP ${res.status} (0 DO wake)\nBody: ${res.body}`;
  });

  el.probeExpiredBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/probe/expired", {
      sub: el.subInput.value.trim() || "customer-42",
    });
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent = `Expired JWT POST /hubs/orders/negotiate -> HTTP ${res.status} (0 DO wake)\nBody: ${res.body}`;
  });

  el.probeSpoofBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/probe/spoof", {
      sub: el.subInput.value.trim() || "customer-42",
      role: el.roleInput.value.trim() || "buyer",
    });
    el.probeOutput.classList.remove("muted");
    el.probeOutput.textContent =
      `POST /hubs/orders/negotiate with valid JWT + spoofed header "X-SignalR-User-Id: spoofed-admin" -> HTTP ${res.status}\n` +
      `EdgeWorkerRouter stripped all client X-SignalR-* headers and signed token strictly for sub="${res.sub}".\n` +
      `Negotiate payload: ${res.body}`;
  });

  el.mintValidBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/jwt/mint", {
      sub: el.subInput.value.trim() || "customer-42",
      role: el.roleInput.value.trim() || "buyer",
      ttlSeconds: Math.max(30, Number(el.ttlInput.value) || 600),
    });
    el.jwtBox.value = res.jwt;
  });

  el.mintExpiredBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/jwt/mint", {
      sub: el.subInput.value.trim() || "customer-42",
      role: el.roleInput.value.trim() || "buyer",
      ttlSeconds: -60,
    });
    el.jwtBox.value = res.jwt;
  });

  el.connectBtn.addEventListener("click", async () => {
    el.connectBtn.disabled = true;
    try {
      const snap = await apiPost("/api/connect", {
        jwt: el.jwtBox.value.trim(),
        merchant: el.merchantSubInput.value.trim() || "acme",
      });
      applyState(snap);
    } catch (err) {
      el.profileJson.textContent = `Connection rejected by Edge Worker:\n${err.message || err}`;
    } finally {
      el.connectBtn.disabled = false;
    }
  });

  el.disconnectBtn.addEventListener("click", async () => {
    const snap = await apiPost("/api/disconnect");
    applyState(snap);
  });

  el.whoAmIBtn.addEventListener("click", async () => {
    const profile = await apiPost("/api/whoami");
    el.uidPill.textContent = `uid: ${profile.userId || "none"}`;
    el.profileJson.textContent = JSON.stringify(profile, null, 2);
  });

  el.subscribeMerchantBtn.addEventListener("click", async () => {
    const merchant = el.merchantSubInput.value.trim();
    if (!merchant) return;
    await apiPost("/api/subscribe-merchant", { merchant });
  });

  async function fireWebhook(overrideKey = null) {
    const res = await apiPost("/api/webhook/fire", {
      orderId: el.orderIdInput.value.trim() || `ORD-${seq}`,
      customerId: el.customerIdInput.value.trim() || "customer-42",
      merchant: el.webhookMerchantInput.value.trim() || "acme",
      status: el.orderStatusSelect.value,
      webhookKey: overrideKey !== null ? overrideKey : el.webhookKeyInput.value,
    });
    el.webhookStatus.classList.remove("muted");
    el.webhookStatus.textContent = `POST /webhooks/order-event -> HTTP ${res.status} (${res.body})\nPayload: ${JSON.stringify(res.payload)}`;
    if (res.status === 200) {
      seq += 1;
      el.orderIdInput.value = `ORD-${seq}`;
    }
  }

  el.fireWebhookBtn.addEventListener("click", () => fireWebhook(null));
  el.fireBadKeyBtn.addEventListener("click", () => fireWebhook("invalid-secret-key"));
  el.clearFeedBtn.addEventListener("click", () => { el.alertFeed.innerHTML = ""; });

  startSse();
  loadInitialState();
})();
