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

  let connected = false;
  let connectionId = "";
  let currentRoom = null;
  let displayName = usernameInput.value.trim() || "RustWebUser";
  const roomCounts = new Map(DEFAULT_ROOMS.map((r) => [r, 0]));

  function setStatus(label, cls) {
    connStatusEl.textContent = label;
    connStatusEl.className = `pill ${cls}`;
  }

  function formatTime(ms) {
    const d = ms ? new Date(ms) : new Date();
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function appendEntry(entry) {
    const div = document.createElement("div");
    div.className = `msg ${entry.kind}`;
    if (entry.kind === "msg-notice") {
      div.textContent = `[${formatTime(entry.timestampMs)}] ${entry.text}`;
    } else {
      const meta = document.createElement("div");
      meta.className = "msg-meta";
      const who = document.createElement("span");
      who.className = "msg-sender";
      who.textContent = entry.tag ? `${entry.sender} · ${entry.tag}` : entry.sender;
      const ts = document.createElement("span");
      ts.textContent = formatTime(entry.timestampMs);
      meta.append(who, ts);

      const body = document.createElement("div");
      body.textContent = entry.text;
      div.append(meta, body);
    }
    chatFeed.appendChild(div);
    chatFeed.scrollTop = chatFeed.scrollHeight;
  }

  function appendNotice(text) {
    appendEntry({ kind: "msg-notice", sender: "", text, tag: "", timestampMs: Date.now() });
  }

  function applyRooms(rooms) {
    for (const r of DEFAULT_ROOMS) roomCounts.set(r, 0);
    for (const info of rooms || []) {
      roomCounts.set(info.name, info.memberCount);
    }
    renderRooms();
    updateRoomHeader();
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

  function updateRoomHeader() {
    if (currentRoom) {
      const count = roomCounts.get(currentRoom) ?? 0;
      activeRoomTitle.textContent = `#${currentRoom}`;
      activeRoomMeta.textContent = `Joined as ${displayName} · ${count} member(s) online`;
    } else {
      activeRoomTitle.textContent = "No room selected";
      activeRoomMeta.textContent = "Click any room in the sidebar to join";
    }
    const ready = connected && Boolean(currentRoom);
    messageInput.disabled = !ready;
    sendBtn.disabled = !ready;
    leaveRoomBtn.disabled = !ready;
    messageInput.placeholder = currentRoom
      ? `Message #${currentRoom} (sent via Rust dxn-signalr-client)…`
      : "Join a room to send messages…";
  }

  async function postJson(url, payload) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const body = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(body.error || `HTTP ${resp.status}`);
    }
    return body;
  }

  async function refreshRooms() {
    try {
      const resp = await fetch("/api/rooms");
      const data = await resp.json();
      if (resp.ok) applyRooms(data.rooms);
    } catch (err) {
      appendNotice(`Failed to refresh rooms: ${err}`);
    }
  }

  async function joinRoom(roomName) {
    const clean = roomName.trim().replace(/^#/, "");
    if (!clean) return;
    try {
      const res = await postJson("/api/rooms/join", { room: clean });
      currentRoom = res.join ? res.join.room : clean;
      if (res.rooms) applyRooms(res.rooms);
      updateRoomHeader();
      renderRooms();
    } catch (err) {
      appendNotice(`JoinRoom failed: ${err.message}`);
    }
  }

  async function leaveCurrentRoom() {
    if (!currentRoom) return;
    try {
      const res = await postJson("/api/rooms/leave", {});
      currentRoom = null;
      if (res.rooms) applyRooms(res.rooms);
      updateRoomHeader();
      renderRooms();
    } catch (err) {
      appendNotice(`LeaveRoom failed: ${err.message}`);
    }
  }

  applyNameBtn.addEventListener("click", async () => {
    const next = usernameInput.value.trim();
    if (!next) return;
    try {
      const res = await postJson("/api/name", { displayName: next });
      displayName = res.displayName;
      updateRoomHeader();
    } catch (err) {
      appendNotice(`Rename failed: ${err.message}`);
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
    try {
      await postJson("/api/messages", { text });
    } catch (err) {
      appendNotice(`SendToRoom failed: ${err.message}`);
    }
  });

  announceForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = announceInput.value.trim();
    if (!text) return;
    announceInput.value = "";
    try {
      await postJson("/api/announce", {
        text,
        excludeSelf: excludeSelfCheck.checked,
      });
    } catch (err) {
      appendNotice(`BroadcastExcept failed: ${err.message}`);
    }
  });

  function connectEvents() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "chat" && msg.entry) {
          appendEntry(msg.entry);
        } else if (msg.type === "rooms") {
          applyRooms(msg.rooms);
        } else if (msg.type === "state") {
          connected = Boolean(msg.connected);
          connectionId = msg.connectionId || "";
          displayName = msg.displayName || displayName;
          currentRoom = msg.currentRoom || null;
          connIdEl.textContent = connectionId || "—";
          usernameInput.value = displayName;
          setStatus(connected ? "Connected (Rust Client)" : "Disconnected", connected ? "pill-ok" : "pill-err");
          renderRooms();
          updateRoomHeader();
        }
      } catch (_) {}
    };
    es.onerror = () => {
      setStatus("Reconnecting SSE…", "pill-warn");
    };
  }

  async function boot() {
    renderRooms();
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      connected = Boolean(state.connected);
      connectionId = state.connectionId || "";
      displayName = state.displayName || "RustWebUser";
      currentRoom = state.currentRoom || null;
      connIdEl.textContent = connectionId || "—";
      usernameInput.value = displayName;
      setStatus(connected ? "Connected (Rust Client)" : "Disconnected", connected ? "pill-ok" : "pill-err");
      chatFeed.innerHTML = "";
      for (const entry of state.history || []) {
        appendEntry(entry);
      }
      applyRooms(state.rooms || []);
      connectEvents();
    } catch (err) {
      setStatus("Client UI Offline", "pill-err");
      appendNotice(`Failed to load /api/state: ${err}`);
    }
  }

  boot();
})();
