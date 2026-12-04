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

  let currentUser = "rust-user";
  let currentRoom = "lobby";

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
    senderSpan.textContent = msg.sender === "rust-bot" ? "rust-bot (Rust Peer)" : msg.sender;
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

  function showHubError(payload) {
    hubErrorBanner.classList.remove("hidden");
    hubErrorText.textContent = payload?.serverMessage || payload?.error || String(payload);
    showInspector("HubException (ErrorKind::Hub)", payload);
  }

  function clearHubError() {
    hubErrorBanner.classList.add("hidden");
  }

  function renderStats(stats) {
    if (!stats) return;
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

  function applyStatus(status) {
    if (status.username) {
      currentUser = status.username;
      usernameInput.value = status.username;
    }
    if (status.room) {
      currentRoom = status.room;
      roomInput.value = status.room;
      activeRoomLabel.textContent = `#${status.room}`;
    }
    if (typeof status.subscribed === "boolean") {
      subToggle.checked = status.subscribed;
      subState.textContent = status.subscribed
        ? "Registered (live updates ON)"
        : "Unregistered (ReceiveMessage muted)";
    }
    if (status.connected) {
      setStatus("Connected (Rust Client)", "ok");
      connIdEl.textContent = `conn: ${status.connectionId || "—"}`;
      setConnectedUi(true);
    } else {
      setStatus("Disconnected", "idle");
      connIdEl.textContent = "conn: —";
      setConnectedUi(false);
    }
  }

  async function postJson(url, body) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: body === undefined ? "{}" : JSON.stringify(body),
    });
    return resp.json();
  }

  async function refreshStats() {
    const data = await postJson("/api/stats");
    if (data.ok && data.result) {
      renderStats(data.result);
      return data.result;
    }
    return null;
  }

  async function loadInitialState() {
    const resp = await fetch("/api/state");
    const state = await resp.json();
    applyStatus(state);
    chatFeed.innerHTML = "";
    for (const msg of state.messages || []) {
      appendMessage(msg);
    }
    if (state.stats) {
      renderStats(state.stats);
    }
    showInspector("Rust dxn-signalr-client State", {
      connected: state.connected,
      connectionId: state.connectionId,
      serverUrl: state.serverUrl,
      room: state.room,
      username: state.username,
    });
  }

  function connectSse() {
    const es = new EventSource("/events");
    es.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data);
      appendMessage(msg);
      refreshStats().catch(() => {});
    });
    es.addEventListener("system", (ev) => {
      const data = JSON.parse(ev.data);
      appendSystem(data.text);
      refreshStats().catch(() => {});
    });
    es.addEventListener("status", (ev) => {
      applyStatus(JSON.parse(ev.data));
    });
    es.addEventListener("stats", (ev) => {
      renderStats(JSON.parse(ev.data));
    });
  }

  connectBtn.addEventListener("click", async () => {
    clearHubError();
    setStatus("Connecting...", "warn");
    const data = await postJson("/api/connect", {
      username: usernameInput.value.trim() || "rust-user",
      room: roomInput.value.trim() || "lobby",
    });
    if (!data.ok) {
      setStatus("Error", "danger");
      showHubError(data);
      return;
    }
    applyStatus(data.status);
    chatFeed.innerHTML = "";
    appendSystem(`Joined #${currentRoom} as ${currentUser} via Rust dxn-signalr-client`);
    for (const msg of data.history || []) appendMessage(msg);
    renderStats(data.stats);
    showInspector("JoinRoom + RoomStats", { historyCount: (data.history || []).length, stats: data.stats });
    msgInput.focus();
  });

  disconnectBtn.addEventListener("click", async () => {
    clearHubError();
    const data = await postJson("/api/disconnect");
    if (data.status) applyStatus(data.status);
  });

  async function sendChat(mode) {
    const text = msgInput.value.trim();
    if (!text) return;
    clearHubError();
    const data = await postJson("/api/send", { text, mode });
    if (!data.ok) {
      showHubError(data);
      return;
    }
    showInspector(`Rust ${data.mode}`, data);
    msgInput.value = "";
    msgInput.focus();
  }

  chatForm.addEventListener("submit", (e) => {
    e.preventDefault();
    sendChat("send");
  });

  invokeBtn.addEventListener("click", () => sendChat("invoke"));

  subToggle.addEventListener("change", async () => {
    const enabled = subToggle.checked;
    const data = await postJson("/api/subscription", { enabled });
    subState.textContent = data.subscribed
      ? "Registered (live updates ON)"
      : "Unregistered (ReceiveMessage muted)";
    showInspector("ReceiveMessage Callback", data);
  });

  historyBtn.addEventListener("click", async () => {
    clearHubError();
    const data = await postJson("/api/history");
    if (!data.ok) return showHubError(data);
    chatFeed.innerHTML = "";
    for (const msg of data.messages || []) appendMessage(msg);
    showInspector("GetHistory (Rust invoke_with_args)", { room: data.room, count: data.messages.length });
  });

  whoamiBtn.addEventListener("click", async () => {
    clearHubError();
    const data = await postJson("/api/whoami");
    if (!data.ok) return showHubError(data);
    showInspector("WhoAmI (Rust invoke)", data.result);
  });

  statsBtn.addEventListener("click", async () => {
    clearHubError();
    const stats = await refreshStats();
    if (stats) showInspector("RoomStats (Rust invoke_with_args)", stats);
  });

  hubExcBtn.addEventListener("click", async () => {
    const data = await postJson("/api/hub-exception");
    showHubError(data);
  });

  connectSse();
  loadInitialState();
})();
