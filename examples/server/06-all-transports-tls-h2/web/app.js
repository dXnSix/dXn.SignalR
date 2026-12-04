(() => {
  const connStatusEl = document.getElementById("connStatus");
  const latencyBadgeEl = document.getElementById("latencyBadge");
  const transportBtns = Array.from(document.querySelectorAll("[data-transport]"));
  const protoBtns = Array.from(document.querySelectorAll("[data-proto]"));
  const stackBtns = Array.from(document.querySelectorAll("[data-stack]"));
  const protoMsgpackBtn = document.getElementById("protoMsgpackBtn");
  const stackTlsH2Btn = document.getElementById("stackTlsH2Btn");
  const statefulToggle = document.getElementById("statefulToggle");
  const reconnectBtn = document.getElementById("reconnectBtn");
  const transportHint = document.getElementById("transportHint");

  const statTransport = document.getElementById("statTransport");
  const statFormat = document.getElementById("statFormat");
  const statStateful = document.getElementById("statStateful");
  const statCounter = document.getElementById("statCounter");

  const echoForm = document.getElementById("echoForm");
  const echoInput = document.getElementById("echoInput");
  const incCounterBtn = document.getElementById("incCounterBtn");
  const inspectBtn = document.getElementById("inspectBtn");
  const broadcastForm = document.getElementById("broadcastForm");
  const broadcastInput = document.getElementById("broadcastInput");
  const eventLog = document.getElementById("eventLog");

  const refreshInfoBtn = document.getElementById("refreshInfoBtn");
  const infoHttp = document.getElementById("infoHttp");
  const infoHttps = document.getElementById("infoHttps");
  const infoAlpn = document.getElementById("infoAlpn");
  const infoConnId = document.getElementById("infoConnId");
  const infoCurrent = document.getElementById("infoCurrent");
  const infoTotals = document.getElementById("infoTotals");
  const infoCa = document.getElementById("infoCa");

  let selectedTransport = "WebSockets";
  let selectedProto = "json";
  let useTlsH2 = true;
  let tlsAvailable = true;

  function logLine(text, cls = "") {
    const div = document.createElement("div");
    div.className = `log-line ${cls}`.trim();
    const ts = new Date().toLocaleTimeString([], { hour12: false });
    div.textContent = `[${ts}] ${text}`;
    eventLog.prepend(div);
    while (eventLog.children.length > 70) {
      eventLog.lastChild.remove();
    }
  }

  function syncButtons() {
    transportBtns.forEach((b) => b.classList.toggle("active", b.dataset.transport === selectedTransport));
    if (selectedTransport === "ServerSentEvents" && selectedProto === "messagepack") {
      selectedProto = "json";
    }
    protoMsgpackBtn.disabled = selectedTransport === "ServerSentEvents";
    protoBtns.forEach((b) => b.classList.toggle("active", b.dataset.proto === selectedProto));

    stackTlsH2Btn.disabled = !tlsAvailable;
    if (!tlsAvailable) useTlsH2 = false;
    const activeStack = useTlsH2 ? "tls_h2" : "http1";
    stackBtns.forEach((b) => b.classList.toggle("active", b.dataset.stack === activeStack));

    if (selectedTransport === "ServerSentEvents") {
      transportHint.textContent =
        "Server-Sent Events (SSE) is text-only per the SignalR spec, so JSON protocol is automatically selected.";
    } else if (selectedTransport === "LongPolling") {
      transportHint.textContent =
        "Long Polling supports both JSON (Text) and MessagePack (Binary) over HTTP/1.1 or HTTPS/HTTP2, issuing DELETE on disconnect.";
    } else if (useTlsH2) {
      transportHint.textContent =
        "Rust dxn-signalr-client connects over rustls TLS + HTTP/2 Extended CONNECT (RFC 8441) WebSockets using the Aspire ephemeral CA!";
    } else {
      transportHint.textContent =
        "WebSockets over HTTP/1.1 Upgrade supports full-duplex JSON & MessagePack framing plus optional Stateful Reconnect.";
    }
  }

  function applyState(st) {
    if (typeof st.tlsAvailable === "boolean") {
      tlsAvailable = st.tlsAvailable;
    }
    selectedTransport = st.transport || selectedTransport;
    selectedProto = st.protocol || selectedProto;
    useTlsH2 = Boolean(st.useTlsH2);
    statefulToggle.checked = Boolean(st.statefulReconnect);
    syncButtons();

    const stackTag = useTlsH2 ? "TLS/H2" : "HTTP/1.1";
    connStatusEl.textContent = st.connected
      ? `Connected · ${selectedTransport} (${stackTag})`
      : "Disconnected";
    connStatusEl.className = `pill ${st.connected ? "pill-ok" : "pill-err"}`;

    if (st.details) {
      statTransport.textContent = `${st.details.transport} (${stackTag})`;
      statFormat.textContent = `${st.details.transferFormat} (${selectedProto.toUpperCase()})`;
      statStateful.textContent = st.details.statefulReconnect ? "Enabled (Sequence/Ack)" : "Disabled";
      infoConnId.textContent = st.details.connectionId || "—";
    }
    statCounter.textContent = String(st.counter ?? 0);
    if (typeof st.lastRttMs === "number") {
      latencyBadgeEl.textContent = `RTT: ${st.lastRttMs.toFixed(2)} ms`;
    }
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

  async function refreshServerInfo() {
    try {
      const resp = await fetch("/api/info");
      if (!resp.ok) return;
      const info = await resp.json();
      infoHttp.textContent = info.httpUrl || "—";
      infoHttps.textContent = info.httpsUrl ? `${info.httpsUrl} (TLS + HTTP/2)` : "Not configured";
      infoAlpn.textContent = (info.alpn || []).join(", ");
      infoCurrent.textContent = String(info.metrics?.currentConnections ?? 0);
      infoTotals.textContent = `${info.metrics?.totalStarted ?? 0} started / ${info.metrics?.totalStopped ?? 0} stopped`;
      infoCa.textContent = info.caPath || "—";
      infoCa.title = info.caPath || "";
    } catch (_) {}
  }

  async function reconnect() {
    syncButtons();
    connStatusEl.textContent = `Connecting (${selectedTransport})…`;
    connStatusEl.className = "pill pill-warn";
    try {
      const state = await postJson("/api/connect", {
        transport: selectedTransport,
        protocol: selectedProto,
        useTlsH2,
        statefulReconnect: statefulToggle.checked,
      });
      applyState(state);
      await refreshServerInfo();
    } catch (err) {
      connStatusEl.textContent = "Failed";
      connStatusEl.className = "pill pill-err";
      logLine(`Connect failed: ${err.message}`, "err");
    }
  }

  transportBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      selectedTransport = btn.dataset.transport;
      reconnect();
    });
  });

  protoBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      if (btn.disabled) return;
      selectedProto = btn.dataset.proto;
      reconnect();
    });
  });

  stackBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      if (btn.disabled) return;
      useTlsH2 = btn.dataset.stack === "tls_h2";
      reconnect();
    });
  });

  statefulToggle.addEventListener("change", reconnect);
  reconnectBtn.addEventListener("click", reconnect);
  refreshInfoBtn.addEventListener("click", refreshServerInfo);

  inspectBtn.addEventListener("click", async () => {
    try {
      await postJson("/api/inspect", {});
      await refreshServerInfo();
    } catch (err) {
      logLine(`InspectConnection failed: ${err.message}`, "err");
    }
  });

  echoForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const message = echoInput.value || "ping";
    try {
      await postJson("/api/echo", { message });
    } catch (err) {
      logLine(`Echo failed: ${err.message}`, "err");
    }
  });

  incCounterBtn.addEventListener("click", async () => {
    try {
      await postJson("/api/counter", {});
    } catch (err) {
      logLine(`IncrementCounter failed: ${err.message}`, "err");
    }
  });

  broadcastForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = broadcastInput.value.trim();
    if (!text) return;
    broadcastInput.value = "";
    try {
      await postJson("/api/broadcast", { text });
    } catch (err) {
      logLine(`BroadcastMessage failed: ${err.message}`, "err");
    }
  });

  function connectEvents() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "log") {
          logLine(msg.text, msg.level || "");
        } else if (msg.type === "state") {
          applyState(msg);
        }
      } catch (_) {}
    };
  }

  async function boot() {
    await refreshServerInfo();
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      applyState(state);
      eventLog.innerHTML = "";
      for (const entry of state.events || []) {
        logLine(entry.text, entry.level || "");
      }
      connectEvents();
    } catch (err) {
      connStatusEl.textContent = "Client UI Offline";
      connStatusEl.className = "pill pill-err";
      logLine(`Failed to load /api/state: ${err}`, "err");
    }
  }

  boot();
})();
