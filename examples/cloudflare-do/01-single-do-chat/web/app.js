(() => {
  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    protoPill: document.getElementById("protoPill"),
    kpiCid: document.getElementById("kpiCid"),
    kpiShard: document.getElementById("kpiShard"),
    kpiTags: document.getElementById("kpiTags"),
    kpiSockets: document.getElementById("kpiSockets"),
    kpiPing: document.getElementById("kpiPing"),
    usernameInput: document.getElementById("usernameInput"),
    protocolSelect: document.getElementById("protocolSelect"),
    connectBtn: document.getElementById("connectBtn"),
    disconnectBtn: document.getElementById("disconnectBtn"),
    refreshStatusBtn: document.getElementById("refreshStatusBtn"),
    pingBtn: document.getElementById("pingBtn"),
    chatFeed: document.getElementById("chatFeed"),
    chatForm: document.getElementById("chatForm"),
    chatInput: document.getElementById("chatInput"),
    sendChatBtn: document.getElementById("sendChatBtn"),
    echoForm: document.getElementById("echoForm"),
    echoInput: document.getElementById("echoInput"),
    echoBtn: document.getElementById("echoBtn"),
    echoResult: document.getElementById("echoResult"),
    statusJson: document.getElementById("statusJson"),
    eventLog: document.getElementById("eventLog"),
    clearLogBtn: document.getElementById("clearLogBtn"),
  };

  let isConnected = false;

  function fmtTime(ms) {
    return new Date(ms || Date.now()).toLocaleTimeString([], { hour12: false });
  }

  function addLog(msg, level = "", ts = null) {
    const line = document.createElement("div");
    line.className = `log-entry ${level}`;
    line.textContent = `[${fmtTime(ts)}] ${msg}`;
    el.eventLog.appendChild(line);
    el.eventLog.scrollTop = el.eventLog.scrollHeight;
  }

  function appendChat({ user, text, cid, kind = "normal", timestampMs = null }) {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const u = document.createElement("span");
    u.className = "msg-user";
    u.textContent = user;
    const right = document.createElement("span");
    right.className = "mono";
    right.textContent = cid ? `${cid} · ${fmtTime(timestampMs)}` : fmtTime(timestampMs);
    meta.append(u, right);

    const body = document.createElement("div");
    body.textContent = text;
    div.append(meta, body);
    el.chatFeed.appendChild(div);
    el.chatFeed.scrollTop = el.chatFeed.scrollHeight;
  }

  function applyState(snap) {
    isConnected = Boolean(snap.connected);
    const state = isConnected ? "connected" : "disconnected";
    el.connBadge.className = `status-pill status-${state}`;
    el.connText.textContent = isConnected ? "Connected" : "Disconnected";
    el.protoPill.textContent = `Protocol: ${snap.protocol === "msgpack" ? "MessagePack" : "JSON"}`;
    el.protocolSelect.value = snap.protocol || "json";

    el.kpiCid.textContent = snap.connectionId || "—";
    el.kpiShard.textContent = snap.shard || "chat-lobby";
    el.kpiTags.textContent = (snap.tags || []).length ? snap.tags.join(", ") : "—";
    el.kpiSockets.textContent = snap.liveWebsockets != null ? String(snap.liveWebsockets) : "—";
    if (snap.lastPingRttMs != null) {
      el.kpiPing.textContent = `${Number(snap.lastPingRttMs).toFixed(1)} ms`;
    }

    el.disconnectBtn.disabled = !isConnected;
    el.refreshStatusBtn.disabled = !isConnected;
    el.chatInput.disabled = !isConnected;
    el.sendChatBtn.disabled = !isConnected;
    el.echoInput.disabled = !isConnected;
    el.echoBtn.disabled = !isConnected;

    if (snap.whoAmI || snap.doStatus) {
      el.statusJson.textContent = JSON.stringify(
        {
          workerUrl: snap.workerUrl,
          peerConnectionId: snap.peerConnectionId,
          whoAmI: snap.whoAmI,
          doStatus: snap.doStatus,
        },
        null,
        2
      );
    }
  }

  async function apiPost(path, payload = {}) {
    const resp = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(data.error || `HTTP ${resp.status}`);
    }
    return data;
  }

  async function loadInitialState() {
    try {
      const resp = await fetch("/api/state");
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const snap = await resp.json();
      applyState(snap);
      el.chatFeed.innerHTML = "";
      for (const m of snap.messages || []) appendChat(m);
      el.eventLog.innerHTML = "";
      for (const l of snap.logs || []) addLog(l.message, l.level, l.timestampMs);
    } catch (err) {
      addLog(`Failed to load client state: ${err.message || err}`, "err");
    }
  }

  function startSse() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "state" && msg.snapshot) {
          applyState(msg.snapshot);
        } else if (msg.type === "message" && msg.message) {
          appendChat(msg.message);
        } else if (msg.type === "log" && msg.entry) {
          addLog(msg.entry.message, msg.entry.level, msg.entry.timestampMs);
        } else if (msg.type === "ping") {
          const formatted = `${Number(msg.rttMs).toFixed(1)} ms`;
          el.kpiPing.textContent = formatted;
          el.echoResult.classList.remove("muted");
          el.echoResult.textContent = `Edge Ping OK -> sent ${msg.frame}, received ${msg.frame} in ${formatted} (zero-wake WebSocketRequestResponsePair)`;
        }
      } catch (_) {}
    };
  }

  el.connectBtn.addEventListener("click", async () => {
    el.connectBtn.disabled = true;
    try {
      const snap = await apiPost("/api/connect", { protocol: el.protocolSelect.value });
      applyState(snap);
    } catch (err) {
      addLog(`Connect failed: ${err.message || err}`, "err");
    } finally {
      el.connectBtn.disabled = false;
    }
  });

  el.disconnectBtn.addEventListener("click", async () => {
    try {
      const snap = await apiPost("/api/disconnect");
      applyState(snap);
    } catch (err) {
      addLog(`Disconnect failed: ${err.message || err}`, "err");
    }
  });

  el.refreshStatusBtn.addEventListener("click", async () => {
    try {
      const res = await apiPost("/api/inspect");
      el.statusJson.textContent = JSON.stringify(res, null, 2);
    } catch (err) {
      addLog(`Inspect failed: ${err.message || err}`, "err");
    }
  });

  el.pingBtn.addEventListener("click", async () => {
    el.pingBtn.disabled = true;
    try {
      const res = await apiPost("/api/ping");
      const formatted = `${Number(res.rttMs).toFixed(1)} ms`;
      el.kpiPing.textContent = formatted;
      el.echoResult.classList.remove("muted");
      el.echoResult.textContent = `Edge Ping OK -> sent ${res.frame}, received ${res.frame} in ${formatted} (zero-wake WebSocketRequestResponsePair)`;
    } catch (err) {
      el.echoResult.textContent = `Ping probe failed: ${err.message || err}`;
      addLog(`Ping probe error: ${err.message || err}`, "err");
    } finally {
      el.pingBtn.disabled = false;
    }
  });

  el.clearLogBtn.addEventListener("click", () => { el.eventLog.innerHTML = ""; });

  el.chatForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!isConnected) return;
    const user = el.usernameInput.value.trim() || "rust-console";
    const text = el.chatInput.value.trim();
    if (!text) return;
    el.chatInput.value = "";
    try {
      await apiPost("/api/send", { user, text });
    } catch (err) {
      addLog(`SendMessage failed: ${err.message || err}`, "err");
    }
  });

  document.querySelectorAll(".chip[data-msg]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      if (!isConnected) {
        addLog("Connect first before sending a quick message.", "warn");
        return;
      }
      const user = el.usernameInput.value.trim() || "rust-console";
      const text = btn.getAttribute("data-msg");
      try {
        await apiPost("/api/send", { user, text });
      } catch (err) {
        addLog(`SendMessage failed: ${err.message || err}`, "err");
      }
    });
  });

  el.echoForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!isConnected) return;
    const text = el.echoInput.value;
    try {
      const res = await apiPost("/api/echo", { text });
      el.echoResult.classList.remove("muted");
      el.echoResult.textContent = `Echo(${JSON.stringify(text)}) -> ${JSON.stringify(res.echoed)} (${Number(res.latencyMs).toFixed(1)} ms via Rust ${res.protocol})`;
    } catch (err) {
      addLog(`Echo failed: ${err.message || err}`, "err");
    }
  });

  startSse();
  loadInitialState();
})();
