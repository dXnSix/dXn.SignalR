(() => {
  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    kpiSockets: document.getElementById("kpiSockets"),
    kpiTimers: document.getElementById("kpiTimers"),
    kpiOrphans: document.getElementById("kpiOrphans"),
    kpiGroups: document.getElementById("kpiGroups"),
    kpiPing: document.getElementById("kpiPing"),
    nameInput: document.getElementById("nameInput"),
    statusSelect: document.getElementById("statusSelect"),
    connectBtn: document.getElementById("connectBtn"),
    checkInBtn: document.getElementById("checkInBtn"),
    refreshBtn: document.getElementById("refreshBtn"),
    edgePingBtn: document.getElementById("edgePingBtn"),
    disconnectBtn: document.getElementById("disconnectBtn"),
    rosterList: document.getElementById("rosterList"),
    eventLog: document.getElementById("eventLog"),
    clearLogBtn: document.getElementById("clearLogBtn"),
    delayMsInput: document.getElementById("delayMsInput"),
    thresholdMsInput: document.getElementById("thresholdMsInput"),
    scheduleSweepBtn: document.getElementById("scheduleSweepBtn"),
    quickSweepBtn: document.getElementById("quickSweepBtn"),
    pingBox: document.getElementById("pingBox"),
    timersList: document.getElementById("timersList"),
    reportJson: document.getElementById("reportJson"),
  };

  function fmtTime(ms) {
    return new Date(ms || Date.now()).toLocaleTimeString([], { hour12: false });
  }

  function addLog(msg, level = "", ts = null) {
    const div = document.createElement("div");
    div.className = `log-entry ${level}`;
    div.textContent = `[${fmtTime(ts)}] ${msg}`;
    el.eventLog.appendChild(div);
    el.eventLog.scrollTop = el.eventLog.scrollHeight;
  }

  function renderReport(report) {
    if (!report) return;
    el.kpiSockets.textContent = String(report.liveWebsockets);
    el.kpiTimers.textContent = String(report.pendingMultiplexedTimers);
    el.kpiOrphans.textContent = String(report.coldStartOrphansCleaned);
    el.kpiGroups.textContent = String(report.coldStartEmptiedGroups);
    el.reportJson.textContent = JSON.stringify(report, null, 2);

    el.rosterList.innerHTML = "";
    const roster = report.roster || [];
    if (roster.length === 0) {
      el.rosterList.innerHTML = '<div class="hint">No checked-in members yet. Click CheckIn above!</div>';
    } else {
      for (const m of roster) {
        const row = document.createElement("div");
        row.className = "roster-row";
        const left = document.createElement("div");
        const name = document.createElement("div");
        name.className = "member-name";
        name.textContent = m.displayName;
        const meta = document.createElement("div");
        meta.className = "member-meta";
        meta.textContent = `cid:${m.connectionId} · lastSeen ${fmtTime(m.lastSeenMs)}`;
        left.append(name, meta);

        const tag = document.createElement("span");
        const cls =
          m.status === "online" ? "tag-online" : m.status === "idle" ? "tag-idle" : "tag-busy";
        tag.className = `presence-tag ${cls}`;
        tag.textContent = m.status;
        row.append(left, tag);
        el.rosterList.appendChild(row);
      }
    }

    el.timersList.innerHTML = "";
    const timers = report.timers || [];
    if (timers.length === 0) {
      el.timersList.innerHTML = '<div class="hint">No pending rows in SQLite signalr_timers.</div>';
    } else {
      for (const t of timers) {
        const row = document.createElement("div");
        row.className = "timer-row";
        const left = document.createElement("div");
        const id = document.createElement("div");
        id.className = "member-name mono";
        id.textContent = `${t.kind} (${t.timerId})`;
        const meta = document.createElement("div");
        meta.className = "member-meta";
        const delta = Math.max(0, t.fireAtMs - Date.now());
        meta.textContent = `fireAt=${fmtTime(t.fireAtMs)} (in ~${(delta / 1000).toFixed(1)}s)`;
        left.append(id, meta);
        row.appendChild(left);
        el.timersList.appendChild(row);
      }
    }
  }

  function applyState(snap) {
    const ok = Boolean(snap.connected);
    el.connBadge.className = `status-pill status-${ok ? "connected" : "disconnected"}`;
    el.connText.textContent = ok ? "Connected" : "Disconnected";
    el.checkInBtn.disabled = !ok;
    el.refreshBtn.disabled = !ok;
    el.disconnectBtn.disabled = !ok;
    el.scheduleSweepBtn.disabled = !ok;
    el.quickSweepBtn.disabled = !ok;
    if (snap.lastPingRttMs != null) {
      el.kpiPing.textContent = `${Number(snap.lastPingRttMs).toFixed(1)} ms`;
    }
    if (snap.report) {
      renderReport(snap.report);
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
    applyState(snap);
    el.eventLog.innerHTML = "";
    for (const l of snap.logs || []) addLog(l.message, l.level, l.timestampMs);
  }

  function startSse() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "state" && msg.snapshot) {
          applyState(msg.snapshot);
        } else if (msg.type === "log" && msg.entry) {
          addLog(msg.entry.message, msg.entry.level, msg.entry.timestampMs);
        } else if (msg.type === "ping") {
          const formatted = `${Number(msg.rttMs).toFixed(1)} ms`;
          el.kpiPing.textContent = formatted;
          el.pingBox.classList.remove("muted");
          el.pingBox.textContent = `Edge Auto-Response OK (${formatted}) -> ${msg.frame} replied at edge with 0 DO wake!`;
        }
      } catch (_) {}
    };
  }

  el.connectBtn.addEventListener("click", async () => {
    try {
      const snap = await apiPost("/api/connect", {
        displayName: el.nameInput.value.trim() || "alice-rust",
        status: el.statusSelect.value,
      });
      applyState(snap);
    } catch (err) {
      addLog(`Connect error: ${err.message || err}`, "err");
    }
  });

  el.checkInBtn.addEventListener("click", async () => {
    try {
      const report = await apiPost("/api/checkin", {
        displayName: el.nameInput.value.trim() || "alice-rust",
        status: el.statusSelect.value,
      });
      renderReport(report);
    } catch (err) {
      addLog(`CheckIn error: ${err.message || err}`, "err");
    }
  });

  el.refreshBtn.addEventListener("click", async () => {
    try {
      const report = await apiPost("/api/report");
      renderReport(report);
    } catch (err) {
      addLog(`Report error: ${err.message || err}`, "err");
    }
  });

  el.edgePingBtn.addEventListener("click", async () => {
    el.edgePingBtn.disabled = true;
    try {
      const res = await apiPost("/api/edge-ping");
      const formatted = `${Number(res.rttMs).toFixed(1)} ms`;
      el.kpiPing.textContent = formatted;
      el.pingBox.classList.remove("muted");
      el.pingBox.textContent = `Edge Auto-Response OK (${formatted}) -> ${res.frame} replied at edge with 0 DO wake!`;
    } catch (err) {
      el.pingBox.textContent = `Edge ping failed: ${err.message || err}`;
      addLog(`Edge ping error: ${err.message || err}`, "err");
    } finally {
      el.edgePingBtn.disabled = false;
    }
  });

  el.scheduleSweepBtn.addEventListener("click", async () => {
    try {
      const res = await apiPost("/api/sweep", {
        delayMs: Number(el.delayMsInput.value) || 2500,
        idleThresholdMs: Number(el.thresholdMsInput.value) || 1000,
      });
      renderReport(res.report);
    } catch (err) {
      addLog(`Schedule error: ${err.message || err}`, "err");
    }
  });

  el.quickSweepBtn.addEventListener("click", async () => {
    try {
      const res = await apiPost("/api/sweep", {
        delayMs: 1500,
        idleThresholdMs: 500,
      });
      renderReport(res.report);
    } catch (err) {
      addLog(`Quick sweep error: ${err.message || err}`, "err");
    }
  });

  el.disconnectBtn.addEventListener("click", async () => {
    const snap = await apiPost("/api/disconnect");
    applyState(snap);
  });

  el.clearLogBtn.addEventListener("click", () => { el.eventLog.innerHTML = ""; });

  startSse();
  loadInitialState();
})();
