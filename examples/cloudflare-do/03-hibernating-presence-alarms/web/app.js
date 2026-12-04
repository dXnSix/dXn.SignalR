(() => {
  const RECORD_SEP = "\x1e";
  const JSON_PING_FRAME = `{"type":6}${RECORD_SEP}`;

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

  let connection = null;

  function nowStr() {
    return new Date().toLocaleTimeString([], { hour12: false });
  }

  function addLog(msg, level = "") {
    const div = document.createElement("div");
    div.className = `log-entry ${level}`;
    div.textContent = `[${nowStr()}] ${msg}`;
    el.eventLog.appendChild(div);
    el.eventLog.scrollTop = el.eventLog.scrollHeight;
  }

  function setConnected(state) {
    el.connBadge.className = `status-pill status-${state}`;
    el.connText.textContent =
      state === "connected" ? "Connected" : state === "connecting" ? "Connecting..." : "Disconnected";
    const ok = state === "connected";
    el.checkInBtn.disabled = !ok;
    el.refreshBtn.disabled = !ok;
    el.disconnectBtn.disabled = !ok;
    el.scheduleSweepBtn.disabled = !ok;
    el.quickSweepBtn.disabled = !ok;
  }

  function renderReport(report) {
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
        const seen = new Date(m.lastSeenMs).toLocaleTimeString([], { hour12: false });
        meta.textContent = `cid:${m.connectionId} · lastSeen ${seen}`;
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
        meta.textContent = `fireAt=${new Date(t.fireAtMs).toLocaleTimeString([], { hour12: false })} (in ~${(delta / 1000).toFixed(1)}s)`;
        left.append(id, meta);
        row.appendChild(left);
        el.timersList.appendChild(row);
      }
    }
  }

  async function refreshReport() {
    if (!connection) return;
    const report = await connection.invoke("GetHibernationReport");
    renderReport(report);
  }

  async function connect() {
    setConnected("connecting");
    const conn = new signalR.HubConnectionBuilder()
      .withUrl("/hubs/presence", {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    conn.on("PresenceUpdated", (name, status, cid) => {
      addLog(`PresenceUpdated: ${name} -> '${status}' (cid=${cid})`, "ok");
      refreshReport().catch(() => {});
    });

    conn.on("PresenceSweepCompleted", (markedIdle, total) => {
      addLog(`DO ALARM FIRED: PresenceSweepCompleted -> markedIdle=${markedIdle}, rosterTotal=${total}`, "warn");
      refreshReport().catch(() => {});
    });

    conn.onclose(() => {
      setConnected("disconnected");
      addLog("Disconnected from PresenceHubDO.", "warn");
    });

    try {
      await conn.start();
      connection = conn;
      setConnected("connected");
      addLog("Connected to /hubs/presence (zero-wake JSON pings enabled).", "ok");
      await conn.send("CheckIn", el.nameInput.value.trim() || "browser-operator", el.statusSelect.value);
      await refreshReport();
    } catch (err) {
      setConnected("disconnected");
      addLog(`Connect error: ${err.message || err}`, "err");
    }
  }

  async function scheduleSweep(delayMs, thresholdMs) {
    if (!connection) return;
    const fireAt = await connection.invoke("SchedulePresenceSweep", delayMs, thresholdMs);
    addLog(`Scheduled custom presence_sweep in signalr_timers (delay=${delayMs}ms, idleThreshold=${thresholdMs}ms, fireAt=${fireAt})`, "ok");
    await refreshReport();
  }

  async function triggerEdgePing() {
    el.edgePingBtn.disabled = true;
    try {
      const negResp = await fetch("/hubs/presence/negotiate?negotiateVersion=1", { method: "POST" });
      if (!negResp.ok) throw new Error(`negotiate HTTP ${negResp.status}`);
      const neg = await negResp.json();
      const token = encodeURIComponent(neg.connectionToken || neg.connectionId);
      const wsProto = location.protocol === "https:" ? "wss:" : "ws:";
      const ws = new WebSocket(`${wsProto}//${location.host}/hubs/presence?id=${token}`);

      const rttMs = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => { ws.close(); reject(new Error("Ping timeout")); }, 5000);
        let t0 = 0;
        let handshaked = false;
        ws.onopen = () => ws.send(`{"protocol":"json","version":1}${RECORD_SEP}`);
        ws.onerror = () => { clearTimeout(timer); reject(new Error("WebSocket error")); };
        ws.onmessage = (ev) => {
          const data = String(ev.data || "");
          if (!handshaked) {
            handshaked = true;
            t0 = performance.now();
            ws.send(JSON_PING_FRAME);
            return;
          }
          if (data.includes('"type":6')) {
            const dt = performance.now() - t0;
            clearTimeout(timer);
            ws.close();
            resolve(dt);
          }
        };
      });

      const formatted = `${rttMs.toFixed(1)} ms`;
      el.kpiPing.textContent = formatted;
      el.pingBox.classList.remove("muted");
      el.pingBox.textContent = `Edge Auto-Response OK (${formatted}) -> {"type":6}\\x1e replied at edge with 0 DO wake!`;
      addLog(`Zero-wake edge JSON ping responded in ${formatted}`, "ok");
    } catch (err) {
      el.pingBox.textContent = `Edge ping failed: ${err.message || err}`;
      addLog(`Edge ping error: ${err.message || err}`, "err");
    } finally {
      el.edgePingBtn.disabled = false;
    }
  }

  el.checkInBtn.addEventListener("click", async () => {
    if (!connection) return;
    await connection.send("CheckIn", el.nameInput.value.trim() || "browser-operator", el.statusSelect.value);
    await refreshReport();
  });

  el.refreshBtn.addEventListener("click", refreshReport);
  el.edgePingBtn.addEventListener("click", triggerEdgePing);
  el.clearLogBtn.addEventListener("click", () => { el.eventLog.innerHTML = ""; });

  el.scheduleSweepBtn.addEventListener("click", () => {
    const delay = Number(el.delayMsInput.value) || 2500;
    const threshold = Number(el.thresholdMsInput.value) || 1000;
    scheduleSweep(delay, threshold).catch((e) => addLog(`Schedule error: ${e.message || e}`, "err"));
  });

  el.quickSweepBtn.addEventListener("click", () => {
    scheduleSweep(1500, 500).catch((e) => addLog(`Schedule error: ${e.message || e}`, "err"));
  });

  el.disconnectBtn.addEventListener("click", async () => {
    if (!connection) return;
    const old = connection;
    connection = null;
    await old.stop();
    setConnected("disconnected");
  });

  connect();
})();
