(() => {
  const connBadge = document.getElementById("conn-badge");
  const connIdEl = document.getElementById("conn-id");
  const usernameInput = document.getElementById("username-input");
  const roomInput = document.getElementById("room-input");
  const connectBtn = document.getElementById("connect-btn");
  const disconnectBtn = document.getElementById("disconnect-btn");
  const subToggle = document.getElementById("sub-toggle");
  const subState = document.getElementById("sub-state");
  const activeRoomLabel = document.getElementById("active-room-label");
  const chatFeed = document.getElementById("chat-feed");
  const chatForm = document.getElementById("chat-form");
  const msgInput = document.getElementById("msg-input");
  const sendBtn = document.getElementById("send-btn");
  const invokeBtn = document.getElementById("invoke-btn");
  const historyBtn = document.getElementById("history-btn");
  const whoamiBtn = document.getElementById("whoami-btn");
  const statsBtn = document.getElementById("stats-btn");
  const hubExcBtn = document.getElementById("hub-exc-btn");
  const hubErrorBanner = document.getElementById("hub-error-banner");
  const hubErrorText = document.getElementById("hub-error-text");
  const statMessages = document.getElementById("stat-messages");
  const statConns = document.getElementById("stat-conns");
  const membersList = document.getElementById("members-list");
  const rpcOutput = document.getElementById("rpc-output");

  let connection = null;
  let currentRoom = "lobby";
  let currentUser = "browser-user";
  let subscribed = true;

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function setConnectedUi(isConnected) {
    connectBtn.disabled = isConnected;
    disconnectBtn.disabled = !isConnected;
    msgInput.disabled = !isConnected;
    sendBtn.disabled = !isConnected;
    invokeBtn.disabled = !isConnected;
    historyBtn.disabled = !isConnected;
    whoamiBtn.disabled = !isConnected;
    statsBtn.disabled = !isConnected;
    hubExcBtn.disabled = !isConnected;
    usernameInput.disabled = isConnected;
    roomInput.disabled = isConnected;
  }

  function formatTime(ms) {
    const d = ms ? new Date(ms) : new Date();
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function appendSystem(text) {
    const div = document.createElement("div");
    div.className = "msg msg-sys";
    div.textContent = `[${formatTime()}] ${text}`;
    chatFeed.appendChild(div);
    chatFeed.scrollTop = chatFeed.scrollHeight;
  }

  function appendMessage(msg) {
    const div = document.createElement("div");
    let cls = "msg";
    if (msg.sender === "rust-bot") cls += " msg-bot";
    else if (msg.sender === currentUser) cls += " msg-self";
    div.className = cls;

    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const senderSpan = document.createElement("span");
    senderSpan.className = "sender";
    senderSpan.textContent = msg.sender === "rust-bot" ? "rust-bot (Rust Client)" : msg.sender;
    const timeSpan = document.createElement("span");
    timeSpan.className = "muted";
    timeSpan.textContent = formatTime(msg.sentAtMs);
    meta.append(senderSpan, timeSpan);

    const body = document.createElement("div");
    body.className = "msg-text";
    body.textContent = msg.text;

    div.append(meta, body);
    chatFeed.appendChild(div);
    chatFeed.scrollTop = chatFeed.scrollHeight;
  }

  function showInspector(title, payload) {
    rpcOutput.textContent = `// ${title} (${formatTime()})\n${JSON.stringify(payload, null, 2)}`;
  }

  function showHubError(err) {
    hubErrorBanner.classList.remove("hidden");
    hubErrorText.textContent = err?.message || String(err);
    showInspector("HubException", { error: err?.message || String(err) });
  }

  function clearHubError() {
    hubErrorBanner.classList.add("hidden");
  }

  function handleReceiveMessage(msg) {
    appendMessage(msg);
    refreshStats().catch(() => {});
  }

  function applySubscription() {
    if (!connection) return;
    connection.off("ReceiveMessage", handleReceiveMessage);
    if (subscribed) {
      connection.on("ReceiveMessage", handleReceiveMessage);
      subState.textContent = "Registered (live updates ON)";
    } else {
      subState.textContent = "Unregistered (ReceiveMessage muted)";
    }
  }

  function renderStats(stats) {
    statMessages.textContent = String(stats.messageCount ?? 0);
    statConns.textContent = String(stats.activeConnections ?? 0);
    membersList.innerHTML = "";
    const members = stats.members || [];
    if (members.length === 0) {
      const span = document.createElement("span");
      span.className = "chip muted";
      span.textContent = "No members";
      membersList.appendChild(span);
      return;
    }
    for (const m of members) {
      const span = document.createElement("span");
      span.className = m === "rust-bot" ? "chip chip-bot" : "chip";
      span.textContent = m;
      membersList.appendChild(span);
    }
  }

  async function refreshStats() {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const stats = await connection.invoke("RoomStats", currentRoom);
    renderStats(stats);
    return stats;
  }

  async function connectAndJoin() {
    clearHubError();
    currentUser = usernameInput.value.trim() || "browser-user";
    currentRoom = roomInput.value.trim() || "lobby";
    activeRoomLabel.textContent = `#${currentRoom}`;

    setStatus("Connecting...", "warn");
    connection = new signalR.HubConnectionBuilder()
      .withUrl("/chat")
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Information)
      .build();

    connection.on("UserJoined", (user, room) => {
      appendSystem(`${user} joined #${room}`);
      refreshStats().catch(() => {});
    });

    connection.on("UserLeft", (user, room) => {
      appendSystem(`${user} left #${room}`);
      refreshStats().catch(() => {});
    });

    applySubscription();

    connection.onreconnecting(() => {
      setStatus("Reconnecting...", "warn");
      appendSystem("Transport interrupted — attempting automatic reconnect...");
    });

    connection.onreconnected(async (newId) => {
      setStatus("Connected", "ok");
      connIdEl.textContent = `conn: ${newId || "—"}`;
      appendSystem(`Reconnected (${newId}); rejoining #${currentRoom}...`);
      await connection.invoke("JoinRoom", currentRoom, currentUser);
      await refreshStats();
    });

    connection.onclose(() => {
      setStatus("Disconnected", "idle");
      connIdEl.textContent = "conn: —";
      setConnectedUi(false);
    });

    try {
      await connection.start();
      setStatus("Connected", "ok");
      connIdEl.textContent = `conn: ${connection.connectionId || "—"}`;
      setConnectedUi(true);

      const history = await connection.invoke("JoinRoom", currentRoom, currentUser);
      chatFeed.innerHTML = "";
      appendSystem(`Joined #${currentRoom} as ${currentUser} (${history.length} prior messages)`);
      for (const msg of history) {
        appendMessage(msg);
      }
      const stats = await refreshStats();
      showInspector("JoinRoom + RoomStats", { historyCount: history.length, stats });
      msgInput.focus();
    } catch (err) {
      setStatus("Error", "danger");
      showHubError(err);
      setConnectedUi(false);
    }
  }

  async function disconnect() {
    if (!connection) return;
    try {
      if (connection.state === signalR.HubConnectionState.Connected) {
        await connection.invoke("LeaveRoom", currentRoom, currentUser);
      }
      await connection.stop();
      appendSystem(`Left #${currentRoom} and disconnected cleanly.`);
    } catch (err) {
      showHubError(err);
    } finally {
      connection = null;
      setConnectedUi(false);
    }
  }

  async function sendChat(useInvoke) {
    if (!connection) return;
    const text = msgInput.value.trim();
    if (!text) return;
    clearHubError();
    try {
      if (useInvoke) {
        await connection.invoke("SendMessage", currentRoom, currentUser, text);
        showInspector("invoke('SendMessage')", { mode: "request/response", room: currentRoom, text });
      } else {
        await connection.send("SendMessage", currentRoom, currentUser, text);
        showInspector("send('SendMessage')", { mode: "fire-and-forget", room: currentRoom, text });
      }
      msgInput.value = "";
      msgInput.focus();
    } catch (err) {
      showHubError(err);
    }
  }

  connectBtn.addEventListener("click", connectAndJoin);
  disconnectBtn.addEventListener("click", disconnect);

  chatForm.addEventListener("submit", (e) => {
    e.preventDefault();
    sendChat(false);
  });

  invokeBtn.addEventListener("click", () => sendChat(true));

  subToggle.addEventListener("change", () => {
    subscribed = subToggle.checked;
    applySubscription();
    appendSystem(
      subscribed
        ? "Re-registered ReceiveMessage callback (live updates resumed)."
        : "Unregistered ReceiveMessage callback (incoming messages ignored until re-enabled)."
    );
  });

  historyBtn.addEventListener("click", async () => {
    if (!connection) return;
    clearHubError();
    const history = await connection.invoke("GetHistory", currentRoom);
    chatFeed.innerHTML = "";
    for (const msg of history) appendMessage(msg);
    showInspector("GetHistory", { room: currentRoom, count: history.length });
  });

  whoamiBtn.addEventListener("click", async () => {
    if (!connection) return;
    clearHubError();
    const info = await connection.invoke("WhoAmI");
    showInspector("WhoAmI", info);
  });

  statsBtn.addEventListener("click", async () => {
    if (!connection) return;
    clearHubError();
    const stats = await refreshStats();
    showInspector("RoomStats", stats);
  });

  hubExcBtn.addEventListener("click", async () => {
    if (!connection) return;
    try {
      await connection.invoke(
        "SendMessage",
        currentRoom,
        currentUser,
        "Testing server moderation with a forbidden keyword"
      );
    } catch (err) {
      showHubError(err);
    }
  });

  // Auto-connect on load so clicking the Aspire Dashboard link works immediately.
  connectAndJoin();
})();
