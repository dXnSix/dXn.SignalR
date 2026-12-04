(() => {
  const DEFAULT_ROOMS = ["rust-room", "general", "ops"];

  const connStatusEl = document.getElementById("connStatus");
  const connIdEl = document.getElementById("connId");
  const usernameInput = document.getElementById("usernameInput");
  const applyNameBtn = document.getElementById("applyNameBtn");
  const roomListEl = document.getElementById("roomList");
  const refreshRoomsBtn = document.getElementById("refreshRoomsBtn");
  const customRoomForm = document.getElementById("customRoomForm");
  const customRoomInput = document.getElementById("customRoomInput");
  const announceForm = document.getElementById("announceForm");
  const announceInput = document.getElementById("announceInput");
  const excludeSelfCheck = document.getElementById("excludeSelfCheck");
  const activeRoomTitle = document.getElementById("activeRoomTitle");
  const activeRoomMeta = document.getElementById("activeRoomMeta");
  const leaveRoomBtn = document.getElementById("leaveRoomBtn");
  const chatFeed = document.getElementById("chatFeed");
  const messageForm = document.getElementById("messageForm");
  const messageInput = document.getElementById("messageInput");
  const sendBtn = document.getElementById("sendBtn");

  let connectionId = "";
  let currentRoom = null;
  let displayName = usernameInput.value.trim() || "BrowserUser";
  const roomCounts = new Map(DEFAULT_ROOMS.map((r) => [r, 0]));

  const connection = new signalR.HubConnectionBuilder()
    .withUrl("/hubs/chat")
    .withAutomaticReconnect()
    .configureLogging(signalR.LogLevel.Information)
    .build();
  connection.serverTimeoutInMilliseconds = 120000;

  function setStatus(label, cls) {
    connStatusEl.textContent = label;
    connStatusEl.className = `pill ${cls}`;
  }

  function nowTime() {
    return new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function appendEvent(kind, sender, text, tag = "") {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    if (kind === "msg-notice") {
      div.textContent = `[${nowTime()}] ${text}`;
    } else {
      const meta = document.createElement("div");
      meta.className = "msg-meta";
      const who = document.createElement("span");
      who.className = "msg-sender";
      who.textContent = tag ? `${sender} · ${tag}` : sender;
      const ts = document.createElement("span");
      ts.textContent = nowTime();
      meta.append(who, ts);

      const body = document.createElement("div");
      body.textContent = text;
      div.append(meta, body);
    }
    chatFeed.appendChild(div);
    chatFeed.scrollTop = chatFeed.scrollHeight;
  }

  function renderRooms() {
    roomListEl.innerHTML = "";
    const names = Array.from(new Set([...DEFAULT_ROOMS, ...roomCounts.keys()])).sort();
    for (const room of names) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = `room-item${room === currentRoom ? " active" : ""}`;
      const label = document.createElement("span");
      label.textContent = `#${room}`;
      const count = document.createElement("span");
      count.className = "room-count";
      count.textContent = `${roomCounts.get(room) ?? 0} online`;
      btn.append(label, count);
      btn.addEventListener("click", () => joinRoom(room));
      roomListEl.appendChild(btn);
    }
  }

  async function refreshRooms() {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      const rooms = await connection.invoke("GetRooms");
      for (const r of DEFAULT_ROOMS) roomCounts.set(r, 0);
      for (const info of rooms) {
        roomCounts.set(info.name, info.memberCount);
      }
      renderRooms();
      if (currentRoom) {
        const count = roomCounts.get(currentRoom) ?? 0;
        activeRoomMeta.textContent = `Joined as ${displayName} · ${count} member(s) online`;
      }
    } catch (err) {
      appendEvent("msg-notice", "", `Failed to load rooms: ${err}`);
    }
  }

  function updateComposerState() {
    const ready = connection.state === signalR.HubConnectionState.Connected && Boolean(currentRoom);
    messageInput.disabled = !ready;
    sendBtn.disabled = !ready;
    leaveRoomBtn.disabled = !ready;
    messageInput.placeholder = currentRoom
      ? `Message #${currentRoom} (routed via others_in_group)…`
      : "Join a room to send messages…";
  }

  async function joinRoom(roomName) {
    const clean = roomName.trim().replace(/^#/, "");
    if (!clean || connection.state !== signalR.HubConnectionState.Connected) return;
    if (currentRoom && currentRoom !== clean) {
      await leaveCurrentRoom();
    }
    if (currentRoom === clean) return;

    try {
      const res = await connection.invoke("JoinRoom", clean, displayName);
      currentRoom = res.room;
      roomCounts.set(res.room, res.memberCount);
      activeRoomTitle.textContent = `#${res.room}`;
      activeRoomMeta.textContent = `Joined as ${displayName} · ${res.memberCount} member(s) online`;
      updateComposerState();
      await refreshRooms();
    } catch (err) {
      appendEvent("msg-notice", "", `JoinRoom failed: ${err}`);
    }
  }

  async function leaveCurrentRoom() {
    if (!currentRoom || connection.state !== signalR.HubConnectionState.Connected) return;
    const leaving = currentRoom;
    try {
      await connection.invoke("LeaveRoom", leaving, displayName);
      currentRoom = null;
      activeRoomTitle.textContent = "No room selected";
      activeRoomMeta.textContent = "Click any room in the sidebar to join";
      updateComposerState();
      await refreshRooms();
    } catch (err) {
      appendEvent("msg-notice", "", `LeaveRoom failed: ${err}`);
    }
  }

  connection.on("UserJoined", (room, user) => {
    appendEvent("msg-notice", "", `${user} joined #${room}`);
    refreshRooms();
  });

  connection.on("UserLeft", (room, user) => {
    appendEvent("msg-notice", "", `${user} left #${room}`);
    refreshRooms();
  });

  connection.on("ReceiveMessage", (room, user, text) => {
    const isRustPeer = user.includes("Rust");
    appendEvent(isRustPeer ? "msg-rust" : "msg-peer", user, text, `#${room}`);
  });

  connection.on("RoomNotice", (text) => {
    appendEvent("msg-notice", "", `Caller notice: ${text}`);
  });

  connection.on("SystemAnnouncement", (text) => {
    appendEvent("msg-system", "System Announcement", text, "all_except");
  });

  connection.onreconnecting(() => {
    setStatus("Reconnecting…", "pill-warn");
    updateComposerState();
  });

  connection.onreconnected(async () => {
    setStatus("Connected", "pill-ok");
    connectionId = await connection.invoke("WhoAmI");
    connIdEl.textContent = connectionId;
    if (currentRoom) {
      const target = currentRoom;
      currentRoom = null;
      await joinRoom(target);
    }
    await refreshRooms();
  });

  connection.onclose(() => {
    setStatus("Disconnected", "pill-err");
    updateComposerState();
  });

  applyNameBtn.addEventListener("click", () => {
    const next = usernameInput.value.trim();
    if (!next) return;
    displayName = next;
    appendEvent("msg-notice", "", `Display name updated to "${displayName}"`);
    if (currentRoom) {
      const count = roomCounts.get(currentRoom) ?? 0;
      activeRoomMeta.textContent = `Joined as ${displayName} · ${count} member(s) online`;
    }
  });

  refreshRoomsBtn.addEventListener("click", refreshRooms);
  leaveRoomBtn.addEventListener("click", leaveCurrentRoom);

  customRoomForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const room = customRoomInput.value.trim();
    if (!room) return;
    customRoomInput.value = "";
    await joinRoom(room);
  });

  messageForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = messageInput.value.trim();
    if (!text || !currentRoom) return;
    messageInput.value = "";
    appendEvent("msg-self", displayName, text, `#${currentRoom}`);
    try {
      await connection.invoke("SendToRoom", currentRoom, displayName, text);
    } catch (err) {
      appendEvent("msg-notice", "", `SendToRoom failed: ${err}`);
    }
  });

  announceForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = announceInput.value.trim();
    if (!text || connection.state !== signalR.HubConnectionState.Connected) return;
    announceInput.value = "";
    const excludedId = excludeSelfCheck.checked ? connectionId : "";
    try {
      await connection.invoke("BroadcastExcept", excludedId, text);
      if (excludeSelfCheck.checked) {
        appendEvent("msg-notice", "", `Sent BroadcastExcept excluding your own connection (${excludedId}).`);
      }
    } catch (err) {
      appendEvent("msg-notice", "", `BroadcastExcept failed: ${err}`);
    }
  });

  async function boot() {
    renderRooms();
    try {
      await connection.start();
      setStatus("Connected", "pill-ok");
      connectionId = await connection.invoke("WhoAmI");
      connIdEl.textContent = connectionId;
      await joinRoom("rust-room");
    } catch (err) {
      setStatus("Connection Failed", "pill-err");
      appendEvent("msg-notice", "", `Could not connect to /hubs/chat: ${err}`);
    }
  }

  boot();
})();
