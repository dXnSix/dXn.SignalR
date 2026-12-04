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

  let connection = null;
  let activeRoom = "gamma";
  let activeUser = "browser-ops";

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
        connectToRoom(r.roomId, inputUser.value.trim() || "browser-ops");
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
      const res = await fetch("/directory");
      if (!res.ok) return;
      const data = await res.json();
      renderDirectory(data.rooms ?? []);
    } catch {
      // ignore transient errors
    }
  }

  async function connectToRoom(room, user) {
    activeRoom = room.trim() || "gamma";
    activeUser = user.trim() || "browser-ops";
    inputRoom.value = activeRoom;
    inputUser.value = activeUser;
    currentRoomPill.textContent = `/rooms/${activeRoom}`;

    if (connection) {
      try {
        await connection.stop();
      } catch {
        // ignore
      }
    }

    setStatus("connecting", `Connecting /rooms/${activeRoom}…`);
    connection = new signalR.HubConnectionBuilder()
      .withUrl(`/rooms/${encodeURIComponent(activeRoom)}`, {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    connection.on("GlobalAnnouncement", (ann) => {
      prependEvent(
        "event-global",
        `GLOBAL · ${ann.fromRoom} → ALL ROOMS`,
        "",
        `${ann.sender} · ${new Date(ann.deliveredAt).toLocaleTimeString()}`,
        ann.text,
      );
      refreshDirectory();
    });

    connection.on("RoomWhisper", (w) => {
      prependEvent(
        "event-whisper",
        `WHISPER · ${w.fromRoom} → ${w.targetRoom}`,
        "whisper",
        `${w.sender} · ${new Date(w.sentAt).toLocaleTimeString()}`,
        w.text,
      );
    });

    connection.onreconnecting(() => setStatus("connecting", "Reconnecting…"));
    connection.onreconnected(async () => {
      setStatus("connected", `Connected · /rooms/${activeRoom}`);
      const identified = await connection.invoke("Identify", activeUser);
      renderDirectory(identified.directory ?? []);
    });
    connection.onclose(() => setStatus("disconnected", "Disconnected"));

    try {
      await connection.start();
      const identified = await connection.invoke("Identify", activeUser);
      setStatus("connected", `Connected · /rooms/${activeRoom}`);
      renderDirectory(identified.directory ?? []);
      prependEvent(
        "event-system",
        `IDENTIFIED · /rooms/${identified.roomId}`,
        "",
        new Date().toLocaleTimeString(),
        `Joined RoomActor("${identified.roomId}") as '${identified.user}' (${identified.memberCount} member(s) in room).`,
      );
    } catch (err) {
      setStatus("disconnected", `Error: ${err.message}`);
    }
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
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const text = announceText.value.trim();
    if (!text) return;
    try {
      const res = await connection.invoke("AnnounceGlobally", text);
      announceResult.textContent = `DirectoryActor RPC fan-out: ${res.roomsReached} room(s) reached, ${res.socketsDelivered} socket(s) delivered.`;
      await refreshDirectory();
    } catch (err) {
      announceResult.textContent = `Error: ${err.message}`;
    }
  });

  whisperForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const target = whisperTarget.value.trim();
    const text = whisperText.value.trim();
    if (!target || !text) return;
    try {
      const ack = await connection.invoke("WhisperRoom", target, text);
      whisperResult.textContent = `RoomActor.get("${ack.targetRoom}") delivered to ${ack.delivered} socket(s).`;
    } catch (err) {
      whisperResult.textContent = `Error: ${err.message}`;
    }
  });

  btnRefreshDir.addEventListener("click", () => refreshDirectory());
  btnClearEvents.addEventListener("click", () => eventsFeed.replaceChildren());

  setInterval(refreshDirectory, 4000);
  refreshDirectory();
  connectToRoom(activeRoom, activeUser);
})();
