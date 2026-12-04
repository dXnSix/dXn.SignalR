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
        const res = await fetch("/api/schedule/cancel", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ id: s.id }),
        });
        if (res.ok) {
          const data = await res.json();
          if (data.snapshot) applySnapshot(data.snapshot);
        }
      });
      tdAction.appendChild(cancelBtn);

      tr.append(tdId, tdType, tdCb, tdTime, tdCron, tdAction);
      schedulesTbody.appendChild(tr);
    }
  }

  function applySnapshot(data) {
    if (!data || data.error) return;
    statAlerts.textContent = String(data.counters?.alertsFired ?? 0);
    statHeartbeats.textContent = String(data.counters?.heartbeatsFired ?? 0);
    statSockets.textContent = String(data.activeSockets ?? 0);
    renderSchedules(Array.isArray(data.schedules) ? data.schedules : []);
  }

  function prependEventCard(kindClass, titleText, metaText, bodyText) {
    if (eventsFeed.firstElementChild && eventsFeed.firstElementChild.classList.contains("muted")) {
      eventsFeed.replaceChildren();
    }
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

  function renderFiredHistory(rows) {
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

  async function refreshSnapshot() {
    try {
      const res = await fetch("/api/schedules");
      if (!res.ok) return;
      applySnapshot(await res.json());
    } catch {
      // ignore transient refresh failure
    }
  }

  async function loadFiredHistory() {
    try {
      const res = await fetch("/api/history");
      if (!res.ok) return;
      const data = await res.json();
      renderFiredHistory(data.firedAlerts ?? []);
    } catch {
      // ignore transient error
    }
  }

  async function subscribeChannel(channel) {
    activeChannel = channel.trim() || "ops";
    inputChannel.value = activeChannel;
    statChannel.textContent = activeChannel;
    const res = await fetch("/api/subscribe", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel: activeChannel }),
    });
    if (res.ok) {
      const data = await res.json();
      renderFiredHistory(data.firedAlerts ?? []);
      if (data.snapshot) applySnapshot(data.snapshot);
    }
  }

  async function loadInitialState() {
    setStatus("connecting", "Loading Rust Client State…");
    try {
      const res = await fetch("/api/state");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      activeChannel = data.activeChannel || "ops";
      inputChannel.value = activeChannel;
      statChannel.textContent = activeChannel;
      setStatus(
        data.connected ? "connected" : "disconnected",
        data.connected ? "Connected (Rust dxn-signalr-client)" : "Disconnected",
      );
      if (data.snapshot) applySnapshot(data.snapshot);
      renderFiredHistory(data.firedAlerts ?? []);
    } catch (err) {
      setStatus("disconnected", `Error: ${err.message}`);
    }
  }

  function startEventStream() {
    const es = new EventSource("/events");
    es.addEventListener("alert_fired", (ev) => {
      const parsed = JSON.parse(ev.data);
      const record = parsed.data;
      if (!record) return;
      prependEventCard(
        record.kind === "scheduled" ? "event-scheduled" : "event-delayed",
        `LIVE AlertFired #${record.id} [${record.kind}] · #${record.channel}`,
        `${new Date(record.firedAt).toLocaleTimeString()} · schedule ${record.scheduleId}`,
        record.message,
      );
      refreshSnapshot();
    });
    es.addEventListener("status_heartbeat", (ev) => {
      const parsed = JSON.parse(ev.data);
      const hb = parsed.data;
      if (!hb) return;
      prependEventCard(
        "event-heartbeat",
        `LIVE StatusHeartbeat #${hb.sequence} [cron ${hb.cron}] · #${hb.channel}`,
        `${new Date(hb.emittedAt).toLocaleTimeString()} · ${hb.activeSockets} socket(s)`,
        `Recurring cron alarm '${hb.scheduleId}' woke AlertSchedulerActor and pushed heartbeat to Rust client.`,
      );
      refreshSnapshot();
    });
    es.addEventListener("status", (ev) => {
      const parsed = JSON.parse(ev.data);
      const info = parsed.data;
      if (info) {
        setStatus(info.connected ? "connected" : "connecting", info.label || "Connected");
      }
    });
    es.onerror = () => setStatus("connecting", "Reconnecting SSE…");
    es.onopen = () => setStatus("connected", "Connected (Rust dxn-signalr-client)");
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
    const message = delayedMsg.value.trim() || "Delayed alert";
    const delaySeconds = Math.max(2, Number(delayedSec.value || 3));
    const res = await fetch("/api/schedule/delayed", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel: activeChannel, message, delaySeconds }),
    });
    if (res.ok) {
      const data = await res.json();
      if (data.snapshot) applySnapshot(data.snapshot);
    }
  });

  timestampForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const message = tsMsg.value.trim() || "Timestamp alert";
    const offsetSeconds = Math.max(2, Number(tsSec.value || 5));
    const res = await fetch("/api/schedule/timestamp", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel: activeChannel, message, offsetSeconds }),
    });
    if (res.ok) {
      const data = await res.json();
      if (data.snapshot) applySnapshot(data.snapshot);
    }
  });

  cronForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const cron = cronExpr.value.trim() || "* * * * *";
    const res = await fetch("/api/schedule/cron", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel: activeChannel, cron }),
    });
    if (res.ok) {
      const data = await res.json();
      if (data.snapshot) applySnapshot(data.snapshot);
    }
  });

  btnReconnect.addEventListener("click", async () => {
    setStatus("connecting", "Reconnecting Rust Client…");
    const res = await fetch("/api/reconnect", { method: "POST" });
    if (res.ok) {
      const data = await res.json();
      setStatus("connected", "Connected (Rust dxn-signalr-client)");
      renderFiredHistory(data.firedAlerts ?? []);
      if (data.snapshot) applySnapshot(data.snapshot);
    } else {
      setStatus("disconnected", "Reconnect Failed");
    }
  });

  btnRefreshSchedules.addEventListener("click", () => refreshSnapshot());
  btnReloadHistory.addEventListener("click", () => loadFiredHistory());
  tsSec.addEventListener("input", updateTimestampPreview);

  setInterval(updateTimestampPreview, 1000);
  setInterval(refreshSnapshot, 3000);
  updateTimestampPreview();
  loadInitialState();
  startEventStream();
})();
