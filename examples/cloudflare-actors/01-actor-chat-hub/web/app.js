(() => {
  const statusPill = document.getElementById("status-pill");
  const btnReconnect = document.getElementById("btn-reconnect");
  const joinForm = document.getElementById("join-form");
  const inputUser = document.getElementById("input-user");
  const inputRoom = document.getElementById("input-room");
  const currentRoomLabel = document.getElementById("current-room-label");
  const historyBadge = document.getElementById("history-badge");
  const messagesFeed = document.getElementById("messages-feed");
  const chatForm = document.getElementById("chat-form");
  const inputMessage = document.getElementById("input-message");
  const echoForm = document.getElementById("echo-form");
  const inputEcho = document.getElementById("input-echo");
  const echoResult = document.getElementById("echo-result");
  const btnRefreshStats = document.getElementById("btn-refresh-stats");
  const statMessages = document.getElementById("stat-messages");
  const statConnections = document.getElementById("stat-connections");
  const statSockets = document.getElementById("stat-sockets");
  const statPersisted = document.getElementById("stat-persisted");
  const statActor = document.getElementById("stat-actor");
  const statBackend = document.getElementById("stat-backend");
  const membersList = document.getElementById("members-list");
  const activityLog = document.getElementById("activity-log");
  const btnClearLog = document.getElementById("btn-clear-log");

  const PEER_BOTS = new Set(["bob"]);
  let activeRoom = "general";
  let activeUser = "alice";
  let renderedMessageCount = 0;
  let seenMessageIds = new Set();

  function setStatus(state, label) {
    statusPill.textContent = label;
    statusPill.className = `status-pill status-${state}`;
  }

  function logEvent(text) {
    const row = document.createElement("div");
    row.className = "log-line";
    const ts = document.createElement("span");
    ts.className = "log-ts";
    ts.textContent = new Date().toLocaleTimeString();
    row.appendChild(ts);
    row.appendChild(document.createTextNode(text));
    activityLog.appendChild(row);
    activityLog.scrollTop = activityLog.scrollHeight;
  }

  function updateHistoryBadge() {
    historyBadge.textContent = `${renderedMessageCount} message${renderedMessageCount === 1 ? "" : "s"}`;
  }

  function appendSystemNotice(text) {
    const item = document.createElement("div");
    item.className = "msg-item msg-system";
    item.textContent = text;
    messagesFeed.appendChild(item);
    messagesFeed.scrollTop = messagesFeed.scrollHeight;
  }

  function appendChatMessage(record) {
    if (!record || seenMessageIds.has(record.id)) return;
    seenMessageIds.add(record.id);

    const item = document.createElement("article");
    const isPeer = PEER_BOTS.has(record.sender);
    const isSelf = record.sender === activeUser;
    item.className = `msg-item${isPeer ? " msg-rust" : isSelf ? " msg-self" : ""}`;

    const meta = document.createElement("div");
    meta.className = "msg-meta";

    const senderSpan = document.createElement("span");
    senderSpan.className = "msg-sender";
    senderSpan.textContent = `#${record.id} · ${record.sender}`;
    if (isPeer) {
      const badge = document.createElement("span");
      badge.className = "tag-rust";
      badge.textContent = "Rust Peer";
      senderSpan.appendChild(badge);
    }

    const timeSpan = document.createElement("span");
    timeSpan.className = "msg-time";
    timeSpan.textContent = record.sentAt ? new Date(record.sentAt).toLocaleTimeString() : "";

    meta.appendChild(senderSpan);
    meta.appendChild(timeSpan);

    const body = document.createElement("div");
    body.className = "msg-body";
    body.textContent = record.body;

    item.appendChild(meta);
    item.appendChild(body);
    messagesFeed.appendChild(item);
    messagesFeed.scrollTop = messagesFeed.scrollHeight;
    renderedMessageCount += 1;
    updateHistoryBadge();
  }

  function renderStats(data) {
    if (!data || data.error) return;
    statMessages.textContent = String(data.totalMessages ?? 0);
    statConnections.textContent = String(data.totalConnections ?? 0);
    statSockets.textContent = String(data.activeSockets ?? 0);
    statPersisted.textContent = String(data.persistedMessages ?? data.totalMessages ?? 0);
    statActor.textContent = data.actorName ?? "default";

    membersList.replaceChildren();
    const members = Array.isArray(data.members) ? data.members : [];
    if (members.length === 0) {
      const empty = document.createElement("span");
      empty.className = "muted";
      empty.textContent = "No active room memberships yet.";
      membersList.appendChild(empty);
    } else {
      for (const m of members) {
        const pill = document.createElement("span");
        pill.className = `member-pill${PEER_BOTS.has(m.user) ? " rust-peer" : ""}`;
        pill.textContent = `${m.user} (#${m.room})`;
        membersList.appendChild(pill);
      }
    }
  }

  async function refreshStats() {
    try {
      const res = await fetch("/api/stats");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      renderStats(data);
    } catch (err) {
      logEvent(`GET /api/stats failed: ${err.message}`);
    }
  }

  function renderHistory(history) {
    messagesFeed.replaceChildren();
    renderedMessageCount = 0;
    seenMessageIds = new Set();
    if (Array.isArray(history) && history.length > 0) {
      appendSystemNotice(`Loaded ${history.length} persisted SQLite message(s) for #${activeRoom}.`);
      for (const row of history) {
        appendChatMessage(row);
      }
    } else {
      appendSystemNotice(`Joined #${activeRoom} as '${activeUser}'. Send a message to persist it in SQLite!`);
      updateHistoryBadge();
    }
  }

  async function joinCurrentRoom() {
    activeUser = inputUser.value.trim() || "alice";
    activeRoom = inputRoom.value.trim() || "general";
    currentRoomLabel.textContent = `#${activeRoom}`;

    try {
      const res = await fetch("/api/join", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ room: activeRoom, user: activeUser }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      renderHistory(data.history ?? []);
      if (data.stats) renderStats(data.stats);
    } catch (err) {
      logEvent(`JoinRoom error: ${err.message}`);
    }
  }

  async function loadInitialState() {
    setStatus("connecting", "Loading Rust Client State…");
    try {
      const res = await fetch("/api/state");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      activeRoom = data.activeRoom || "general";
      activeUser = data.activeUser || "alice";
      inputRoom.value = activeRoom;
      inputUser.value = activeUser;
      currentRoomLabel.textContent = `#${activeRoom}`;
      statBackend.textContent = data.signalrUrl || "—";

      setStatus(
        data.connected ? "connected" : "disconnected",
        data.connected ? "Connected (Rust dxn-signalr-client)" : "Disconnected",
      );

      renderHistory(data.messages ?? []);
      if (data.stats) renderStats(data.stats);

      activityLog.replaceChildren();
      for (const line of data.logs ?? []) {
        logEvent(line);
      }
    } catch (err) {
      setStatus("disconnected", "Client API Error");
      logEvent(`GET /api/state failed: ${err.message}`);
    }
  }

  function startEventStream() {
    const es = new EventSource("/events");
    es.addEventListener("message", (ev) => {
      const parsed = JSON.parse(ev.data);
      const record = parsed.data;
      if (record && record.room === activeRoom) {
        appendChatMessage(record);
      }
      refreshStats();
    });
    es.addEventListener("user_joined", (ev) => {
      const parsed = JSON.parse(ev.data);
      const info = parsed.data;
      if (info && info.room === activeRoom) {
        appendSystemNotice(`${info.user} joined #${info.room}`);
      }
      refreshStats();
    });
    es.addEventListener("status", (ev) => {
      const parsed = JSON.parse(ev.data);
      const info = parsed.data;
      if (info) {
        setStatus(info.connected ? "connected" : "connecting", info.label || "Connected");
      }
    });
    es.addEventListener("log", (ev) => {
      const parsed = JSON.parse(ev.data);
      if (parsed.data && parsed.data.text) {
        logEvent(parsed.data.text);
      }
    });
    es.onerror = () => {
      setStatus("connecting", "Reconnecting SSE…");
    };
    es.onopen = () => {
      setStatus("connected", "Connected (Rust dxn-signalr-client)");
    };
  }

  joinForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    await joinCurrentRoom();
  });

  document.querySelectorAll(".room-chip").forEach((chip) => {
    chip.addEventListener("click", async () => {
      inputRoom.value = chip.dataset.room;
      await joinCurrentRoom();
    });
  });

  document.querySelectorAll(".prompt-chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      inputMessage.value = chip.dataset.text;
      inputMessage.focus();
    });
  });

  chatForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = inputMessage.value.trim();
    if (!text) return;
    inputMessage.value = "";
    try {
      const res = await fetch("/api/send", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ room: activeRoom, user: activeUser, text }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      if (data.record && data.record.room === activeRoom) {
        appendChatMessage(data.record);
      }
      refreshStats();
    } catch (err) {
      logEvent(`SendToRoom error: ${err.message}`);
    }
  });

  echoForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const payload = inputEcho.value || "ping";
    try {
      const res = await fetch("/api/echo", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ payload }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      echoResult.textContent = `Echo("${data.reply}") via Rust client in ${Number(data.elapsedMs).toFixed(1)} ms`;
    } catch (err) {
      echoResult.textContent = `Error: ${err.message}`;
    }
  });

  btnReconnect.addEventListener("click", async () => {
    setStatus("connecting", "Reconnecting Rust Client…");
    try {
      const res = await fetch("/api/reconnect", { method: "POST" });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      setStatus("connected", "Connected (Rust dxn-signalr-client)");
      renderHistory(data.history ?? []);
      if (data.stats) renderStats(data.stats);
    } catch (err) {
      setStatus("disconnected", "Reconnect Failed");
      logEvent(`Reconnect error: ${err.message}`);
    }
  });

  btnRefreshStats.addEventListener("click", () => refreshStats());
  btnClearLog.addEventListener("click", () => activityLog.replaceChildren());

  loadInitialState();
  startEventStream();
})();
