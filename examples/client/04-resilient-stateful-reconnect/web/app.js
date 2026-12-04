(() => {
  const connBadge = document.getElementById("conn-badge");
  const idMatchBadge = document.getElementById("id-match-badge");
  const hubMode = document.getElementById("hub-mode");
  const connectBtn = document.getElementById("connect-btn");
  const disconnectBtn = document.getElementById("disconnect-btn");
  const connIdEl = document.getElementById("conn-id");
  const cntSent = document.getElementById("cnt-sent");
  const cntRecv = document.getElementById("cnt-recv");
  const cntDrops = document.getElementById("cnt-drops");
  const cntGaps = document.getElementById("cnt-gaps");
  const burstDropBtn = document.getElementById("burst-drop-btn");
  const dropOnlyBtn = document.getElementById("drop-only-btn");
  const pingBtn = document.getElementById("ping-btn");
  const msgForm = document.getElementById("msg-form");
  const msgInput = document.getElementById("msg-input");
  const sendMsgBtn = document.getElementById("send-msg-btn");
  const browserLog = document.getElementById("browser-log");
  const rustLog = document.getElementById("rust-log");
  const clearBrowserLog = document.getElementById("clear-browser-log");

  let connection = null;
  let initialConnId = null;
  let sentCount = 0;
  let recvCount = 0;
  let dropCount = 0;
  let pingSeq = 0;
  let burstCounter = 0;
  const batchExpected = new Map();

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function setControls(connected) {
    connectBtn.disabled = connected;
    disconnectBtn.disabled = !connected;
    hubMode.disabled = connected;
    burstDropBtn.disabled = !connected;
    dropOnlyBtn.disabled = !connected;
    pingBtn.disabled = !connected;
    msgInput.disabled = !connected;
    sendMsgBtn.disabled = !connected;
  }

  function ts() {
    return new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function addBrowserLog(text, kind = "accent") {
    const div = document.createElement("div");
    div.className = `log-item log-${kind}`;
    div.textContent = `[${ts()}] ${text}`;
    browserLog.prepend(div);
    while (browserLog.childElementCount > 80) browserLog.lastElementChild.remove();
  }

  function addRustLog(ev) {
    const div = document.createElement("div");
    div.className = "log-item log-purple";
    const t = ev.timestampMs
      ? new Date(ev.timestampMs).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" })
      : ts();
    div.textContent = `[${t}] [${ev.phase}] conn=${ev.connectionId} — ${ev.detail}`;
    rustLog.prepend(div);
    while (rustLog.childElementCount > 40) rustLog.lastElementChild.remove();
  }

  function recomputeGaps() {
    let gaps = 0;
    for (const entry of batchExpected.values()) {
      const missing = entry.expected - entry.seen.size;
      if (missing > 0 && Date.now() - entry.startedAt > 2500) {
        gaps += missing;
      }
    }
    cntGaps.textContent = String(gaps);
    cntGaps.className = gaps === 0 ? "ok-text" : "warn-text";
  }

  async function connect() {
    const mode = hubMode.value;
    const isStateful = mode === "resilient";
    setStatus(`Connecting to /${mode}...`, "warn");

    const builder = new signalR.HubConnectionBuilder()
      .withUrl(`/${mode}`)
      .withAutomaticReconnect([0, 250, 750, 1500, 3000])
      .configureLogging(signalR.LogLevel.Information);

    if (isStateful && typeof builder.withStatefulReconnect === "function") {
      builder.withStatefulReconnect({ bufferSize: 256 * 1024 });
    }

    connection = builder.build();

    connection.on("ServerEvent", (ev) => {
      recvCount += 1;
      cntRecv.textContent = String(recvCount);
      const tracker = batchExpected.get(ev.batch);
      if (tracker) {
        tracker.seen.add(ev.sequence);
      }
      addBrowserLog(`ServerEvent <- batch="${ev.batch}" seq=#${ev.sequence}`, "ok");
      recomputeGaps();
    });

    connection.on("RustClientLog", (ev) => {
      addRustLog(ev);
    });

    connection.onreconnecting((err) => {
      setStatus("Reconnecting...", "warn");
      addBrowserLog(`onreconnecting: ${err?.message || "transport interrupted"}`, "warn");
    });

    connection.onreconnected((newId) => {
      setStatus(`Connected (/${mode})`, "ok");
      connIdEl.textContent = newId || connection.connectionId || "—";
      const same = Boolean(initialConnId && newId === initialConnId);
      idMatchBadge.textContent = same
        ? "ID Continuity: IDENTICAL (Stateful)"
        : "ID Continuity: FRESH ID (Standard)";
      idMatchBadge.className = same ? "badge badge-ok" : "badge badge-warn";
      addBrowserLog(
        `onreconnected -> connectionId=${newId} (${same ? "SAME logical ID preserved!" : "NEW connection ID negotiated"})`,
        same ? "ok" : "warn"
      );
    });

    connection.onclose((err) => {
      setStatus("Disconnected", "idle");
      setControls(false);
      addBrowserLog(`onclose: ${err ? err.message : "clean stop"}`, err ? "danger" : "accent");
    });

    try {
      await connection.start();
      initialConnId = connection.connectionId;
      connIdEl.textContent = initialConnId || "—";
      setStatus(`Connected (/${mode})`, "ok");
      idMatchBadge.textContent = isStateful ? "ID Continuity: Stateful Armed" : "ID Continuity: Standard Mode";
      idMatchBadge.className = "badge badge-info";
      setControls(true);
      addBrowserLog(
        `Connected to /${mode} (stateful=${isStateful}, connectionId=${initialConnId})`,
        "ok"
      );

      const history = await connection.invoke("GetRustHistory");
      rustLog.innerHTML = "";
      for (const ev of history.slice().reverse()) {
        addRustLog(ev);
      }
    } catch (err) {
      setStatus("Error", "danger");
      addBrowserLog(`Connect failed: ${err}`, "danger");
      setControls(false);
    }
  }

  async function disconnect() {
    if (!connection) return;
    await connection.stop();
    connection = null;
    connIdEl.textContent = "—";
    setControls(false);
  }

  connectBtn.addEventListener("click", connect);
  disconnectBtn.addEventListener("click", disconnect);

  burstDropBtn.addEventListener("click", async () => {
    if (!connection) return;
    burstCounter += 1;
    dropCount += 1;
    cntDrops.textContent = String(dropCount);
    const batch = `fault-burst-${burstCounter}`;
    batchExpected.set(batch, { expected: 5, seen: new Set(), startedAt: Date.now() });

    addBrowserLog(`Scheduling 5 events (${batch}, 250ms apart) AND severing TCP socket...`, "danger");
    await connection.send("ScheduleNotifications", batch, 5, 250);
    await connection.send("SimulateNetworkDrop");
    setTimeout(recomputeGaps, 3500);
  });

  dropOnlyBtn.addEventListener("click", async () => {
    if (!connection) return;
    dropCount += 1;
    cntDrops.textContent = String(dropCount);
    addBrowserLog("Triggering SimulateNetworkDrop (server severs TCP socket without Close frame)...", "warn");
    await connection.send("SimulateNetworkDrop");
  });

  pingBtn.addEventListener("click", async () => {
    if (!connection) return;
    pingSeq += 1;
    sentCount += 1;
    cntSent.textContent = String(sentCount);
    const pong = await connection.invoke("Ping", pingSeq);
    const info = await connection.invoke("ConnectionInfo");
    connIdEl.textContent = info;
    addBrowserLog(`Ping(#${pingSeq}) -> Pong(#${pong}) on connectionId=${info}`, "accent");
  });

  msgForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection) return;
    const text = msgInput.value.trim();
    if (!text) return;
    sentCount += 1;
    cntSent.textContent = String(sentCount);
    try {
      const ev = await connection.invoke("SendMessage", text);
      addBrowserLog(`Sent message seq=#${ev.sequence}: "${text}"`, "accent");
    } catch (err) {
      addBrowserLog(`SendMessage error: ${err}`, "danger");
    }
  });

  clearBrowserLog.addEventListener("click", () => {
    browserLog.innerHTML = "";
  });

  connect();
})();
