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
  const pauseBtn = document.getElementById("pause-btn");
  const resumeBtn = document.getElementById("resume-btn");
  const burstDropBtn = document.getElementById("burst-drop-btn");
  const dropOnlyBtn = document.getElementById("drop-only-btn");
  const pingBtn = document.getElementById("ping-btn");
  const msgForm = document.getElementById("msg-form");
  const msgInput = document.getElementById("msg-input");
  const sendMsgBtn = document.getElementById("send-msg-btn");
  const browserLog = document.getElementById("browser-log");
  const rustLog = document.getElementById("rust-log");
  const clearBrowserLog = document.getElementById("clear-browser-log");

  const batchExpected = new Map();

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function ts(ms) {
    const d = ms ? new Date(ms) : new Date();
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function addLog(entry) {
    const div = document.createElement("div");
    div.className = `log-item log-${entry.kind || "accent"}`;
    div.textContent = `[${ts(entry.timestampMs)}] ${entry.text}`;
    browserLog.prepend(div);
    while (browserLog.childElementCount > 80) browserLog.lastElementChild.remove();
  }

  function addRustLog(ev) {
    const div = document.createElement("div");
    div.className = "log-item log-purple";
    div.textContent = `[${ts(ev.timestampMs)}] [${ev.phase}] conn=${ev.connectionId} — ${ev.detail}`;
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

  function applyState(state) {
    if (!state) return;
    if (state.mode) hubMode.value = state.mode;
    connIdEl.textContent = state.connectionId || "—";
    cntSent.textContent = String(state.sentCount ?? 0);
    cntRecv.textContent = String(state.recvCount ?? 0);
    cntDrops.textContent = String(state.dropCount ?? 0);

    const connected = Boolean(state.connected);
    const paused = Boolean(state.paused);
    const live = connected && !paused;

    if (paused) {
      setStatus(`Paused (/${state.mode})`, "warn");
    } else if (connected) {
      setStatus(`Connected (/${state.mode})`, "ok");
    } else {
      setStatus("Disconnected", "idle");
    }

    const cont = state.idContinuity || "—";
    idMatchBadge.textContent = `ID Continuity: ${cont}`;
    if (cont.includes("IDENTICAL")) idMatchBadge.className = "badge badge-ok";
    else if (cont.includes("FRESH")) idMatchBadge.className = "badge badge-warn";
    else idMatchBadge.className = "badge badge-info";

    connectBtn.disabled = connected;
    disconnectBtn.disabled = !connected;
    hubMode.disabled = connected;
    pauseBtn.disabled = !live;
    resumeBtn.disabled = !paused;
    burstDropBtn.disabled = !live;
    dropOnlyBtn.disabled = !live;
    pingBtn.disabled = !live;
    msgInput.disabled = !live;
    sendMsgBtn.disabled = !live;
  }

  async function postJson(url, body) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    return resp.json();
  }

  async function boot() {
    const resp = await fetch("/api/state");
    const state = await resp.json();
    applyState(state);
    browserLog.innerHTML = "";
    for (const entry of (state.logs || []).slice().reverse()) addLog(entry);
    rustLog.innerHTML = "";
    for (const ev of (state.rustCycles || []).slice().reverse()) addRustLog(ev);

    const es = new EventSource("/events");
    es.addEventListener("status", (ev) => applyState(JSON.parse(ev.data)));
    es.addEventListener("log", (ev) => addLog(JSON.parse(ev.data)));
    es.addEventListener("rust_cycle", (ev) => addRustLog(JSON.parse(ev.data)));
    es.addEventListener("server_event", (ev) => {
      const data = JSON.parse(ev.data);
      cntRecv.textContent = String(data.recvCount ?? 0);
      const tracker = batchExpected.get(data.batch);
      if (tracker) tracker.seen.add(data.sequence);
      recomputeGaps();
    });
    es.addEventListener("lifecycle", (ev) => {
      const data = JSON.parse(ev.data);
      if (data.status === "Reconnecting") setStatus("Reconnecting...", "warn");
      if (data.status === "Disconnected") setStatus("Disconnected", "idle");
    });
  }

  connectBtn.addEventListener("click", async () => {
    setStatus(`Connecting (/${hubMode.value})...`, "warn");
    const data = await postJson("/api/connect", { mode: hubMode.value });
    if (data.ok) applyState(data.state);
    else setStatus("Error", "danger");
  });

  disconnectBtn.addEventListener("click", async () => {
    const data = await postJson("/api/disconnect");
    if (data.state) applyState(data.state);
  });

  pauseBtn.addEventListener("click", async () => {
    const data = await postJson("/api/pause");
    if (data.ok) applyState(data.state);
  });

  resumeBtn.addEventListener("click", async () => {
    const data = await postJson("/api/resume");
    if (data.ok) applyState(data.state);
  });

  burstDropBtn.addEventListener("click", async () => {
    const data = await postJson("/api/burst-drop");
    if (data.ok && data.batch) {
      batchExpected.set(data.batch, { expected: data.expected || 5, seen: new Set(), startedAt: Date.now() });
      setTimeout(recomputeGaps, 3500);
    }
  });

  dropOnlyBtn.addEventListener("click", async () => {
    await postJson("/api/drop");
  });

  pingBtn.addEventListener("click", async () => {
    const data = await postJson("/api/ping");
    if (data.state) applyState(data.state);
  });

  msgForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = msgInput.value.trim();
    if (!text) return;
    const data = await postJson("/api/send", { text });
    if (data.state) applyState(data.state);
  });

  clearBrowserLog.addEventListener("click", () => {
    browserLog.innerHTML = "";
  });

  boot();
})();
