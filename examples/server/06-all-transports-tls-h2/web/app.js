(() => {
  const connStatusEl = document.getElementById("connStatus");
  const latencyBadgeEl = document.getElementById("latencyBadge");
  const transportBtns = Array.from(document.querySelectorAll("[data-transport]"));
  const protoBtns = Array.from(document.querySelectorAll("[data-proto]"));
  const protoMsgpackBtn = document.getElementById("protoMsgpackBtn");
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
  let connection = null;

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

    if (selectedTransport === "ServerSentEvents") {
      transportHint.textContent =
        "Server-Sent Events (SSE) is text-only per the SignalR spec, so JSON protocol is automatically selected.";
    } else if (selectedTransport === "LongPolling") {
      transportHint.textContent =
        "Long Polling supports both JSON (Text) and MessagePack (Binary), issuing HTTP GET/POST requests and DELETE on disconnect.";
    } else {
      transportHint.textContent =
        "WebSockets supports full-duplex JSON & MessagePack framing plus optional Stateful Reconnect (Sequence/Ack replay).";
    }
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

  async function inspectCurrent() {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const t0 = performance.now();
    const details = await connection.invoke("InspectConnection");
    const ms = (performance.now() - t0).toFixed(2);
    statTransport.textContent = details.transport;
    statFormat.textContent = `${details.transferFormat} (${selectedProto.toUpperCase()})`;
    statStateful.textContent = details.statefulReconnect ? "Enabled (Sequence/Ack)" : "Disabled";
    infoConnId.textContent = details.connectionId;
    latencyBadgeEl.textContent = `RTT: ${ms} ms`;
    logLine(
      `InspectConnection => transport=${details.transport}, format=${details.transferFormat}, stateful=${details.statefulReconnect} (${ms} ms)`,
      "ok"
    );
    await refreshServerInfo();
  }

  async function connect() {
    if (connection) {
      try { await connection.stop(); } catch (_) {}
      connection = null;
    }

    syncButtons();
    connStatusEl.textContent = `Connecting (${selectedTransport})…`;
    connStatusEl.className = "pill pill-warn";
    statCounter.textContent = "0";

    const transportMap = {
      WebSockets: signalR.HttpTransportType.WebSockets,
      ServerSentEvents: signalR.HttpTransportType.ServerSentEvents,
      LongPolling: signalR.HttpTransportType.LongPolling,
    };

    const builder = new signalR.HubConnectionBuilder()
      .withUrl("/hubs/transport", {
        transport: transportMap[selectedTransport],
      })
      .configureLogging(signalR.LogLevel.Warning);

    if (selectedProto === "messagepack") {
      builder.withHubProtocol(new signalR.protocols.msgpack.MessagePackHubProtocol());
    }
    if (statefulToggle.checked) {
      builder.withStatefulReconnect();
    }

    connection = builder.build();
    connection.serverTimeoutInMilliseconds = 120000;
    connection.on("Broadcast", (sender, text) => {
      logLine(`[Broadcast] ${sender}: ${text}`, "accent");
    });
    connection.onclose(() => {
      connStatusEl.textContent = "Disconnected";
      connStatusEl.className = "pill pill-err";
      refreshServerInfo();
    });

    try {
      const t0 = performance.now();
      await connection.start();
      const connectMs = Math.round(performance.now() - t0);
      connStatusEl.textContent = `Connected · ${selectedTransport}`;
      connStatusEl.className = "pill pill-ok";
      logLine(`Connected via ${selectedTransport} (${selectedProto.toUpperCase()}) in ${connectMs} ms`, "ok");
      await inspectCurrent();
    } catch (err) {
      connStatusEl.textContent = "Failed";
      connStatusEl.className = "pill pill-err";
      logLine(`Connect failed: ${err}`, "err");
    }
  }

  transportBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      selectedTransport = btn.dataset.transport;
      connect();
    });
  });

  protoBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      if (btn.disabled) return;
      selectedProto = btn.dataset.proto;
      connect();
    });
  });

  statefulToggle.addEventListener("change", connect);
  reconnectBtn.addEventListener("click", connect);
  refreshInfoBtn.addEventListener("click", refreshServerInfo);
  inspectBtn.addEventListener("click", inspectCurrent);

  echoForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const msg = echoInput.value || "ping";
    const t0 = performance.now();
    try {
      const echoed = await connection.invoke("Echo", msg);
      const ms = (performance.now() - t0).toFixed(2);
      latencyBadgeEl.textContent = `RTT: ${ms} ms`;
      logLine(`Echo("${echoed}") via ${selectedTransport} -> ${ms} ms`, "ok");
    } catch (err) {
      logLine(`Echo failed: ${err}`, "err");
    }
  });

  incCounterBtn.addEventListener("click", async () => {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      const val = await connection.invoke("IncrementCounter");
      statCounter.textContent = String(val);
      logLine(`IncrementCounter => ${val} (stored on HubCallerContext items)`, "ok");
    } catch (err) {
      logLine(`IncrementCounter failed: ${err}`, "err");
    }
  });

  broadcastForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const text = broadcastInput.value.trim();
    if (!text) return;
    broadcastInput.value = "";
    try {
      await connection.invoke("BroadcastMessage", `Browser (${selectedTransport})`, text);
    } catch (err) {
      logLine(`BroadcastMessage failed: ${err}`, "err");
    }
  });

  refreshServerInfo();
  connect();
})();
