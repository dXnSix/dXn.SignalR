(() => {
  const statusPill = document.getElementById("status-pill");
  const btnReconnect = document.getElementById("btn-reconnect");
  const statChannel = document.getElementById("stat-channel");
  const statQueued = document.getElementById("stat-queued");
  const statAlerts = document.getElementById("stat-alerts");
  const statHeartbeats = document.getElementById("stat-heartbeats");
  const statSockets = document.getElementById("stat-sockets");
  const subscribeForm = document.getElementById("subscribe-form");
  const inputChannel = document.getElementById("input-channel");
  const delayedForm = document.getElementById("delayed-form");
  const delayedMsg = document.getElementById("delayed-msg");
  const delayedSec = document.getElementById("delayed-sec");
  const timestampForm = document.getElementById("timestamp-form");
  const tsMsg = document.getElementById("ts-msg");
  const tsSec = document.getElementById("ts-sec");
  const tsPreview = document.getElementById("ts-preview");
  const cronForm = document.getElementById("cron-form");
  const cronExpr = document.getElementById("cron-expr");
  const schedulesTbody = document.getElementById("schedules-tbody");
  const btnRefreshSchedules = document.getElementById("btn-refresh-schedules");
  const btnReloadHistory = document.getElementById("btn-reload-history");
  const eventsFeed = document.getElementById("events-feed");

  let connection = null;
  let activeChannel = "ops";

  function setStatus(state, label) {
    statusPill.textContent = label;
    statusPill.className = `status-pill status-${state}`;
  }

  function updateTimestampPreview() {
    const secs = Math.max(2, Number(tsSec.value || 5));
    const target = new Date(Date.now() + secs * 1000);
    tsPreview.textContent = `Target Date: ${target.toLocaleTimeString()} (${target.toISOString()})`;
  }

  function formatEpoch(epochSec) {
    if (!epochSec) return "—";
    const ms = epochSec > 1e12 ? epochSec : epochSec * 1000;
    const d = new Date(ms);
    const deltaSec = Math.round((ms - Date.now()) / 1000);
    const rel = deltaSec >= 0 ? `in ${deltaSec}s` : `${Math.abs(deltaSec)}s ago`;
    return `${d.toLocaleTimeString()} (${rel})`;
  }

  function renderSchedules(schedules) {
    schedulesTbody.replaceChildren();
    statQueued.textContent = String(schedules.length);

    if (schedules.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      td.className = "muted center";
      td.textContent = "No queued alarms. Schedule a delayed, Date, or cron alarm on the left.";
      tr.appendChild(td);
      schedulesTbody.appendChild(tr);
      return;
    }

    for (const s of schedules) {
      const tr = document.createElement("tr");

      const tdId = document.createElement("td");
      const idCode = document.createElement("code");
      idCode.textContent = s.id;
      tdId.appendChild(idCode);

      const tdType = document.createElement("td");
      const badge = document.createElement("span");
      badge.className = `mode-badge mode-${s.type}`;
      badge.textContent = s.type;
      tdType.appendChild(badge);

      const tdCb = document.createElement("td");
      const cbCode = document.createElement("code");
      cbCode.textContent = s.callback;
      tdCb.appendChild(cbCode);

      const tdTime = document.createElement("td");
      tdTime.textContent = formatEpoch(s.time);

      const tdCron = document.createElement("td");
      tdCron.textContent = s.cron || "—";

      const tdAction = document.createElement("td");
      const cancelBtn = document.createElement("button");
      cancelBtn.type = "button";
      cancelBtn.className = "btn btn-danger";
      cancelBtn.textContent = "Cancel";
      cancelBtn.addEventListener("click", async () => {
        if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
        await connection.invoke("CancelSchedule", s.id);
        await refreshSnapshot();
      });
      tdAction.appendChild(cancelBtn);

      tr.append(tdId, tdType, tdCb, tdTime, tdCron, tdAction);
      schedulesTbody.appendChild(tr);
    }
  }

  function prependEventCard(kindClass, titleText, metaText, bodyText) {
    const card = document.createElement("article");
    card.className = `event-card ${kindClass}`;

    const top = document.createElement("div");
    top.className = "event-top";

    const title = document.createElement("strong");
    title.textContent = titleText;

    const meta = document.createElement("span");
    meta.className = "muted";
    meta.textContent = metaText;

    top.append(title, meta);

    const msg = document.createElement("div");
    msg.className = "event-msg";
    msg.textContent = bodyText;

    card.append(top, msg);
    eventsFeed.prepend(card);
  }

  async function refreshSnapshot() {
    try {
      const res = await fetch("/schedules");
      if (!res.ok) return;
      const data = await res.json();
      statAlerts.textContent = String(data.counters?.alertsFired ?? 0);
      statHeartbeats.textContent = String(data.counters?.heartbeatsFired ?? 0);
      statSockets.textContent = String(data.activeSockets ?? 0);
      renderSchedules(Array.isArray(data.schedules) ? data.schedules : []);
    } catch {
      // ignore transient refresh failure
    }
  }

  async function loadFiredHistory() {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const rows = await connection.invoke("ListFiredAlerts", activeChannel);
    eventsFeed.replaceChildren();
    if (!Array.isArray(rows) || rows.length === 0) {
      const empty = document.createElement("div");
      empty.className = "muted small";
      empty.textContent = `No fired alerts yet for channel '${activeChannel}'. Schedule an alarm to see live SignalR pushes!`;
      eventsFeed.appendChild(empty);
      return;
    }
    for (const row of rows) {
      prependEventCard(
        row.kind === "scheduled" ? "event-scheduled" : "event-delayed",
        `AlertFired #${row.id} [${row.kind}] · #${row.channel}`,
        `${new Date(row.firedAt).toLocaleTimeString()} · schedule ${row.scheduleId}`,
        row.message,
      );
    }
  }

  async function subscribeChannel(channel) {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    activeChannel = channel.trim() || "ops";
    inputChannel.value = activeChannel;
    statChannel.textContent = activeChannel;
    await connection.invoke("Subscribe", activeChannel);
    await loadFiredHistory();
    await refreshSnapshot();
  }

  async function connectHub() {
    if (connection) {
      try {
        await connection.stop();
      } catch {
        // ignore
      }
    }

    setStatus("connecting", "Connecting…");
    connection = new signalR.HubConnectionBuilder()
      .withUrl("/alerts", {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    connection.on("AlertFired", (record) => {
      if (eventsFeed.firstElementChild && eventsFeed.firstElementChild.classList.contains("muted")) {
        eventsFeed.replaceChildren();
      }
      prependEventCard(
        record.kind === "scheduled" ? "event-scheduled" : "event-delayed",
        `LIVE AlertFired #${record.id} [${record.kind}] · #${record.channel}`,
        `${new Date(record.firedAt).toLocaleTimeString()} · schedule ${record.scheduleId}`,
        record.message,
      );
      refreshSnapshot();
    });

    connection.on("StatusHeartbeat", (hb) => {
      if (eventsFeed.firstElementChild && eventsFeed.firstElementChild.classList.contains("muted")) {
        eventsFeed.replaceChildren();
      }
      prependEventCard(
        "event-heartbeat",
        `LIVE StatusHeartbeat #${hb.sequence} [cron ${hb.cron}] · #${hb.channel}`,
        `${new Date(hb.emittedAt).toLocaleTimeString()} · ${hb.activeSockets} socket(s)`,
        `Recurring cron alarm '${hb.scheduleId}' woke AlertSchedulerActor and pushed heartbeat.`,
      );
      refreshSnapshot();
    });

    connection.onreconnecting(() => setStatus("connecting", "Reconnecting…"));
    connection.onreconnected(async () => {
      setStatus("connected", "Connected (WebSocket)");
      await subscribeChannel(activeChannel);
    });
    connection.onclose(() => setStatus("disconnected", "Disconnected"));

    try {
      await connection.start();
      setStatus("connected", "Connected (WebSocket)");
      await subscribeChannel(activeChannel);
    } catch (err) {
      setStatus("disconnected", `Failed: ${err.message}`);
    }
  }

  subscribeForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    await subscribeChannel(inputChannel.value);
  });

  document.querySelectorAll(".channel-chip").forEach((chip) => {
    chip.addEventListener("click", async () => {
      await subscribeChannel(chip.dataset.channel);
    });
  });

  document.querySelectorAll(".cron-chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      cronExpr.value = chip.dataset.cron;
    });
  });

  delayedForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const msg = delayedMsg.value.trim() || "Delayed alert";
    const sec = Math.max(2, Number(delayedSec.value || 3));
    await connection.invoke("ScheduleDelayedAlert", activeChannel, msg, sec);
    await refreshSnapshot();
  });

  timestampForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const msg = tsMsg.value.trim() || "Timestamp alert";
    const sec = Math.max(2, Number(tsSec.value || 5));
    await connection.invoke("ScheduleTimestampAlert", activeChannel, msg, sec);
    await refreshSnapshot();
  });

  cronForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const expr = cronExpr.value.trim() || "* * * * *";
    await connection.invoke("EnsureCronHeartbeat", activeChannel, expr);
    await refreshSnapshot();
  });

  btnReconnect.addEventListener("click", () => connectHub());
  btnRefreshSchedules.addEventListener("click", () => refreshSnapshot());
  btnReloadHistory.addEventListener("click", () => loadFiredHistory());
  tsSec.addEventListener("input", updateTimestampPreview);

  setInterval(updateTimestampPreview, 1000);
  setInterval(refreshSnapshot, 3000);
  updateTimestampPreview();
  refreshSnapshot();
  connectHub();
})();
