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
  const membersList = document.getElementById("members-list");
  const activityLog = document.getElementById("activity-log");
  const btnClearLog = document.getElementById("btn-clear-log");

  const RUST_PEERS = new Set(["alice", "bob"]);
  let connection = null;
  let activeRoom = "general";
  let activeUser = "browser-user";
  let renderedMessageCount = 0;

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
    const item = document.createElement("article");
    const isRust = RUST_PEERS.has(record.sender);
    const isSelf = record.sender === activeUser;
    item.className = `msg-item${isRust ? " msg-rust" : isSelf ? " msg-self" : ""}`;

    const meta = document.createElement("div");
    meta.className = "msg-meta";

    const senderSpan = document.createElement("span");
    senderSpan.className = "msg-sender";
    senderSpan.textContent = `#${record.id} · ${record.sender}`;
    if (isRust) {
      const badge = document.createElement("span");
      badge.className = "tag-rust";
      badge.textContent = "Rust Client";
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

  async function refreshStats() {
    try {
      const res = await fetch("/stats");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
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
          pill.className = `member-pill${RUST_PEERS.has(m.user) ? " rust-peer" : ""}`;
          pill.textContent = `${m.user} (#${m.room})`;
          membersList.appendChild(pill);
        }
      }
    } catch (err) {
      logEvent(`GET /stats failed: ${err.message}`);
    }
  }

  async function joinCurrentRoom() {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) {
      return;
    }
    activeUser = inputUser.value.trim() || "browser-user";
    activeRoom = inputRoom.value.trim() || "general";
    currentRoomLabel.textContent = `#${activeRoom}`;

    try {
      const history = await connection.invoke("JoinRoom", activeRoom, activeUser);
      messagesFeed.replaceChildren();
      renderedMessageCount = 0;
      if (Array.isArray(history) && history.length > 0) {
        appendSystemNotice(`Loaded ${history.length} persisted SQLite message(s) for #${activeRoom}.`);
        for (const row of history) {
          appendChatMessage(row);
        }
      } else {
        appendSystemNotice(`Joined #${activeRoom} as '${activeUser}'. Send a message to persist it in SQLite!`);
        updateHistoryBadge();
      }
      logEvent(`JoinRoom('${activeRoom}', '${activeUser}') -> ${history?.length ?? 0} SQLite history rows`);
      await refreshStats();
    } catch (err) {
      logEvent(`JoinRoom error: ${err.message}`);
    }
  }

  async function connectHub() {
    if (connection) {
      try {
        await connection.stop();
      } catch {
        // ignore stop errors on reconnect
      }
    }

    setStatus("connecting", "Connecting…");
    logEvent("Negotiating SignalR WebSocket at /chat …");

    connection = new signalR.HubConnectionBuilder()
      .withUrl("/chat", {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    connection.on("ReceiveMessage", (record) => {
      if (record && record.room === activeRoom) {
        appendChatMessage(record);
      }
      logEvent(`ReceiveMessage [#${record?.id}] (${record?.room}) ${record?.sender}: ${record?.body}`);
      refreshStats();
    });

    connection.on("UserJoined", (room, user) => {
      if (room === activeRoom) {
        appendSystemNotice(`${user} joined #${room}`);
      }
      logEvent(`UserJoined -> room='${room}', user='${user}'`);
      refreshStats();
    });

    connection.onreconnecting(() => {
      setStatus("connecting", "Reconnecting…");
      logEvent("SignalR WebSocket reconnecting…");
    });

    connection.onreconnected(async () => {
      setStatus("connected", "Connected (WebSocket)");
      logEvent("SignalR WebSocket reconnected; re-joining room…");
      await joinCurrentRoom();
    });

    connection.onclose(() => {
      setStatus("disconnected", "Disconnected");
      logEvent("SignalR WebSocket closed.");
      refreshStats();
    });

    try {
      await connection.start();
      setStatus("connected", "Connected (WebSocket)");
      logEvent("SignalR handshake complete ({}\\x1e).");
      await joinCurrentRoom();
    } catch (err) {
      setStatus("disconnected", "Connection Failed");
      logEvent(`Connect failed: ${err.message}`);
    }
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
    if (!text || !connection || connection.state !== signalR.HubConnectionState.Connected) {
      return;
    }
    inputMessage.value = "";
    try {
      const record = await connection.invoke("SendToRoom", activeRoom, activeUser, text);
      logEvent(`SendToRoom persisted id=${record?.id} in #${activeRoom}`);
    } catch (err) {
      logEvent(`SendToRoom error: ${err.message}`);
    }
  });

  echoForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) {
      echoResult.textContent = "Connect to /chat first.";
      return;
    }
    const payload = inputEcho.value || "ping";
    const t0 = performance.now();
    try {
      const reply = await connection.invoke("Echo", payload);
      const elapsed = (performance.now() - t0).toFixed(1);
      echoResult.textContent = `Echo("${reply}") in ${elapsed} ms`;
      logEvent(`Echo('${payload}') -> '${reply}' (${elapsed} ms)`);
    } catch (err) {
      echoResult.textContent = `Error: ${err.message}`;
    }
  });

  btnReconnect.addEventListener("click", () => connectHub());
  btnRefreshStats.addEventListener("click", () => refreshStats());
  btnClearLog.addEventListener("click", () => activityLog.replaceChildren());

  refreshStats();
  connectHub();
})();
