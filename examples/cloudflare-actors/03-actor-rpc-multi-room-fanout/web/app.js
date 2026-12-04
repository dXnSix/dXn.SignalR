(() => {
  const statusPill = document.getElementById("status-pill");
  const currentRoomPill = document.getElementById("current-room-pill");
  const connectForm = document.getElementById("connect-form");
  const inputUser = document.getElementById("input-user");
  const inputRoom = document.getElementById("input-room");
  const directoryTbody = document.getElementById("directory-tbody");
  const btnRefreshDir = document.getElementById("btn-refresh-dir");
  const announceForm = document.getElementById("announce-form");
  const announceText = document.getElementById("announce-text");
  const announceResult = document.getElementById("announce-result");
  const whisperForm = document.getElementById("whisper-form");
  const whisperTarget = document.getElementById("whisper-target");
  const whisperText = document.getElementById("whisper-text");
  const whisperResult = document.getElementById("whisper-result");
  const eventsFeed = document.getElementById("events-feed");
  const btnClearEvents = document.getElementById("btn-clear-events");

  let activeRoom = "gamma";
  let activeUser = "rust-console";

  function setStatus(state, label) {
    statusPill.textContent = label;
    statusPill.className = `status-pill status-${state}`;
  }

  function prependEvent(kindClass, badgeText, badgeClass, metaText, bodyText) {
    const card = document.createElement("article");
    card.className = `event-card ${kindClass}`;

    const top = document.createElement("div");
    top.className = "event-top";

    const badge = document.createElement("span");
    badge.className = `route-badge ${badgeClass}`;
    badge.textContent = badgeText;

    const meta = document.createElement("span");
    meta.className = "muted";
    meta.textContent = metaText;

    top.append(badge, meta);

    const body = document.createElement("div");
    body.className = "event-body";
    body.textContent = bodyText;

    card.append(top, body);
    eventsFeed.prepend(card);
  }

  function renderUiEvent(evt) {
    if (!evt || !evt.event) return;
    if (evt.event === "global_announcement") {
      const ann = evt.data;
      prependEvent(
        "event-global",
        `GLOBAL · ${ann.fromRoom} → ALL ROOMS`,
        "",
        `${ann.sender} · ${new Date(ann.deliveredAt).toLocaleTimeString()}`,
        ann.text,
      );
    } else if (evt.event === "room_whisper") {
      const w = evt.data;
      prependEvent(
        "event-whisper",
        `WHISPER · ${w.fromRoom} → ${w.targetRoom}`,
        "whisper",
        `${w.sender} · ${new Date(w.sentAt).toLocaleTimeString()}`,
        w.text,
      );
    } else if (evt.event === "identified") {
      const info = evt.data;
      prependEvent(
        "event-system",
        `IDENTIFIED · /rooms/${info.room_id}`,
        "",
        new Date().toLocaleTimeString(),
        `Rust client joined RoomActor("${info.room_id}") as '${info.user}' (${info.member_count} member(s) in room).`,
      );
    }
  }

  function renderDirectory(rooms) {
    directoryTbody.replaceChildren();
    if (!Array.isArray(rooms) || rooms.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 3;
      td.className = "muted center";
      td.textContent = "No active rooms registered yet.";
      tr.appendChild(td);
      directoryTbody.appendChild(tr);
      return;
    }

    for (const r of rooms) {
      const tr = document.createElement("tr");

      const tdRoom = document.createElement("td");
      const code = document.createElement("code");
      code.textContent = r.roomId + (r.roomId === activeRoom ? " (you)" : "");
      tdRoom.appendChild(code);

      const tdCount = document.createElement("td");
      tdCount.textContent = `${r.memberCount} socket${r.memberCount === 1 ? "" : "s"}`;

      const tdActions = document.createElement("td");
      const pair = document.createElement("div");
      pair.className = "action-pair";

      const joinBtn = document.createElement("button");
      joinBtn.type = "button";
      joinBtn.className = "btn-mini";
      joinBtn.textContent = "Switch";
      joinBtn.addEventListener("click", () => {
        inputRoom.value = r.roomId;
        connectToRoom(r.roomId, inputUser.value.trim() || "rust-console");
      });

      const whisperBtn = document.createElement("button");
      whisperBtn.type = "button";
      whisperBtn.className = "btn-mini";
      whisperBtn.textContent = "Whisper";
      whisperBtn.addEventListener("click", () => {
        whisperTarget.value = r.roomId;
        whisperText.focus();
      });

      pair.append(joinBtn, whisperBtn);
      tdActions.appendChild(pair);

      tr.append(tdRoom, tdCount, tdActions);
      directoryTbody.appendChild(tr);
    }
  }

  async function refreshDirectory() {
    try {
      const res = await fetch("/api/directory");
      if (!res.ok) return;
      const data = await res.json();
      renderDirectory(data.rooms ?? []);
    } catch {
      // ignore transient errors
    }
  }

  async function connectToRoom(room, user) {
    activeRoom = room.trim() || "gamma";
    activeUser = user.trim() || "rust-console";
    inputRoom.value = activeRoom;
    inputUser.value = activeUser;
    currentRoomPill.textContent = `/rooms/${activeRoom}`;
    setStatus("connecting", `Switching Rust client to /rooms/${activeRoom}…`);

    try {
      const res = await fetch("/api/connect", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ room: activeRoom, user: activeUser }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      activeRoom = data.roomId;
      activeUser = data.user;
      currentRoomPill.textContent = `/rooms/${activeRoom}`;
      setStatus("connected", `Connected · /rooms/${activeRoom} (Rust)`);
      renderDirectory(data.directory ?? []);
    } catch (err) {
      setStatus("disconnected", `Error: ${err.message}`);
    }
  }

  async function loadInitialState() {
    setStatus("connecting", "Loading Rust Client State…");
    try {
      const res = await fetch("/api/state");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      activeRoom = data.activeRoom || "gamma";
      activeUser = data.activeUser || "rust-console";
      inputRoom.value = activeRoom;
      inputUser.value = activeUser;
      currentRoomPill.textContent = `/rooms/${activeRoom}`;
      setStatus(
        data.connected ? "connected" : "disconnected",
        data.connected ? `Connected · /rooms/${activeRoom} (Rust)` : "Disconnected",
      );
      renderDirectory(data.directory ?? []);
      eventsFeed.replaceChildren();
      for (const evt of data.recentEvents ?? []) {
        renderUiEvent(evt);
      }
    } catch (err) {
      setStatus("disconnected", `Error: ${err.message}`);
    }
  }

  function startEventStream() {
    const es = new EventSource("/events");
    es.addEventListener("global_announcement", (ev) => {
      renderUiEvent(JSON.parse(ev.data));
      refreshDirectory();
    });
    es.addEventListener("room_whisper", (ev) => {
      renderUiEvent(JSON.parse(ev.data));
    });
    es.addEventListener("identified", (ev) => {
      renderUiEvent(JSON.parse(ev.data));
      refreshDirectory();
    });
    es.addEventListener("status", (ev) => {
      const parsed = JSON.parse(ev.data);
      const info = parsed.data;
      if (info) {
        setStatus(info.connected ? "connected" : "connecting", info.label || "Connected");
      }
    });
    es.onerror = () => setStatus("connecting", "Reconnecting SSE…");
    es.onopen = () => setStatus("connected", `Connected · /rooms/${activeRoom} (Rust)`);
  }

  connectForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    await connectToRoom(inputRoom.value, inputUser.value);
  });

  document.querySelectorAll(".room-chip").forEach((chip) => {
    chip.addEventListener("click", async () => {
      await connectToRoom(chip.dataset.room, inputUser.value);
    });
  });

  document.querySelectorAll(".target-chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      whisperTarget.value = chip.dataset.target;
    });
  });

  announceForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = announceText.value.trim();
    if (!text) return;
    try {
      const res = await fetch("/api/announce", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ text }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      announceResult.textContent = `DirectoryActor RPC fan-out (via Rust client): ${data.roomsReached} room(s) reached, ${data.socketsDelivered} socket(s) delivered.`;
      await refreshDirectory();
    } catch (err) {
      announceResult.textContent = `Error: ${err.message}`;
    }
  });

  whisperForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const targetRoom = whisperTarget.value.trim();
    const text = whisperText.value.trim();
    if (!targetRoom || !text) return;
    try {
      const res = await fetch("/api/whisper", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ targetRoom, text }),
      });
      const ack = await res.json();
      if (!res.ok) throw new Error(ack.error || `HTTP ${res.status}`);
      whisperResult.textContent = `RoomActor.get("${ack.targetRoom}") delivered to ${ack.delivered} socket(s) via Rust client.`;
    } catch (err) {
      whisperResult.textContent = `Error: ${err.message}`;
    }
  });

  btnRefreshDir.addEventListener("click", () => refreshDirectory());
  btnClearEvents.addEventListener("click", () => eventsFeed.replaceChildren());

  setInterval(refreshDirectory, 4000);
  loadInitialState();
  startEventStream();
})();
