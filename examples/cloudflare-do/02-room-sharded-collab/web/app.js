(() => {
  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    roomPill: document.getElementById("roomPill"),
    kpiShard: document.getElementById("kpiShard"),
    kpiCid: document.getElementById("kpiCid"),
    kpiGroups: document.getElementById("kpiGroups"),
    kpiSpill: document.getElementById("kpiSpill"),
    kpiThreshold: document.getElementById("kpiThreshold"),
    roomInput: document.getElementById("roomInput"),
    authorInput: document.getElementById("authorInput"),
    switchRoomBtn: document.getElementById("switchRoomBtn"),
    disconnectBtn: document.getElementById("disconnectBtn"),
    inspectBtn: document.getElementById("inspectBtn"),
    channelInput: document.getElementById("channelInput"),
    joinChannelBtn: document.getElementById("joinChannelBtn"),
    leaveChannelBtn: document.getElementById("leaveChannelBtn"),
    joinedPills: document.getElementById("joinedPills"),
    boardFeed: document.getElementById("boardFeed"),
    publishForm: document.getElementById("publishForm"),
    updateInput: document.getElementById("updateInput"),
    publishBtn: document.getElementById("publishBtn"),
    spillBadge: document.getElementById("spillBadge"),
    presetSmallBtn: document.getElementById("presetSmallBtn"),
    presetMediumBtn: document.getElementById("presetMediumBtn"),
    presetHugeBtn: document.getElementById("presetHugeBtn"),
    draftKeyInput: document.getElementById("draftKeyInput"),
    draftContentInput: document.getElementById("draftContentInput"),
    draftByteCount: document.getElementById("draftByteCount"),
    saveDraftBtn: document.getElementById("saveDraftBtn"),
    loadDraftBtn: document.getElementById("loadDraftBtn"),
    draftResult: document.getElementById("draftResult"),
    storageJson: document.getElementById("storageJson"),
  };

  let connection = null;
  let activeRoom = "design";

  function nowStr() {
    return new Date().toLocaleTimeString([], { hour12: false });
  }

  function updateByteCount() {
    const bytes = new TextEncoder().encode(el.draftContentInput.value).length;
    el.draftByteCount.textContent = `${bytes.toLocaleString()} B`;
  }

  function addFeedItem(title, body, sys = false) {
    const div = document.createElement("div");
    div.className = `msg${sys ? " sys" : ""}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const left = document.createElement("span");
    left.className = "msg-user";
    left.textContent = title;
    const right = document.createElement("span");
    right.className = "mono";
    right.textContent = `DO:${activeRoom} · ${nowStr()}`;
    meta.append(left, right);
    const p = document.createElement("div");
    p.textContent = body;
    div.append(meta, p);
    el.boardFeed.appendChild(div);
    el.boardFeed.scrollTop = el.boardFeed.scrollHeight;
  }

  function setConnectedUI(connected, connecting = false) {
    const state = connected ? "connected" : connecting ? "connecting" : "disconnected";
    el.connBadge.className = `status-pill status-${state}`;
    el.connText.textContent = connected ? "Connected" : connecting ? "Connecting..." : "Disconnected";
    for (const node of [
      el.disconnectBtn,
      el.inspectBtn,
      el.channelInput,
      el.joinChannelBtn,
      el.leaveChannelBtn,
      el.updateInput,
      el.publishBtn,
      el.presetSmallBtn,
      el.presetMediumBtn,
      el.presetHugeBtn,
      el.draftKeyInput,
      el.draftContentInput,
      el.saveDraftBtn,
      el.loadDraftBtn,
    ]) {
      node.disabled = !connected;
    }
  }

  function renderStorage(report) {
    el.kpiShard.textContent = report.roomShard;
    el.roomPill.textContent = `DO Shard: ${report.roomShard}`;
    el.kpiCid.textContent = report.connectionId;
    el.kpiGroups.textContent = String((report.joinedChannels || []).length);
    if (report.spillThresholdBytes) {
      el.kpiThreshold.textContent = `${report.spillThresholdBytes.toLocaleString()} B (CF max 16 KiB)`;
    }
    const spilled = report.spilledItemKeys || [];
    if (spilled.length > 0) {
      el.kpiSpill.textContent = `SQLite Spill (${spilled.length} key${spilled.length > 1 ? "s" : ""})`;
      el.spillBadge.className = "spill-badge spill-sqlite";
      el.spillBadge.textContent = `Spilled to SQLite (${spilled.join(", ")})`;
    } else {
      el.kpiSpill.textContent = `Inline Attachment (${report.inMemoryItemCount} items)`;
      el.spillBadge.className = "spill-badge spill-inline";
      el.spillBadge.textContent = "Inline Attachment";
    }

    el.joinedPills.innerHTML = "";
    for (const ch of report.joinedChannels || []) {
      const pill = document.createElement("span");
      pill.className = "group-pill";
      pill.textContent = `#${ch}`;
      el.joinedPills.appendChild(pill);
    }
    if ((report.joinedChannels || []).length === 0) {
      const hint = document.createElement("span");
      hint.className = "hint";
      hint.textContent = "No channels joined yet in this room DO.";
      el.joinedPills.appendChild(hint);
    }

    el.storageJson.textContent = JSON.stringify(report, null, 2);
  }

  async function inspectStorage() {
    if (!connection) return;
    const report = await connection.invoke("InspectStorage");
    renderStorage(report);
    return report;
  }

  async function connectToRoom(roomName) {
    const cleanRoom = (roomName || "design").trim().replace(/[^a-zA-Z0-9_-]/g, "-") || "design";
    el.roomInput.value = cleanRoom;
    activeRoom = cleanRoom;

    if (connection) {
      const old = connection;
      connection = null;
      await old.stop();
    }

    setConnectedUI(false, true);
    el.boardFeed.innerHTML = "";
    addFeedItem("Router", `Connecting to isolated Durable Object at /hubs/rooms/${cleanRoom}...`, true);

    const conn = new signalR.HubConnectionBuilder()
      .withUrl(`/hubs/rooms/${encodeURIComponent(cleanRoom)}`, {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    conn.on("ChannelUpdate", (channel, author, update) => {
      addFeedItem(`#${channel} · ${author}`, update, false);
    });

    conn.onclose(() => {
      if (connection === conn) {
        connection = null;
        setConnectedUI(false, false);
      }
    });

    try {
      await conn.start();
      connection = conn;
      setConnectedUI(true, false);
      const shard = await conn.invoke("RoomInfo");
      addFeedItem("Connected", `Landed on Durable Object shard '${shard}'. Auto-joining #whiteboard...`, true);
      await conn.invoke("JoinChannel", el.channelInput.value.trim() || "whiteboard");
      await inspectStorage();
    } catch (err) {
      setConnectedUI(false, false);
      addFeedItem("Error", `Connection failed: ${err.message || err}`, true);
    }
  }

  el.switchRoomBtn.addEventListener("click", () => connectToRoom(el.roomInput.value));
  document.querySelectorAll(".room-chip").forEach((btn) => {
    btn.addEventListener("click", () => connectToRoom(btn.getAttribute("data-room")));
  });

  el.disconnectBtn.addEventListener("click", async () => {
    if (!connection) return;
    const old = connection;
    connection = null;
    await old.stop();
    setConnectedUI(false, false);
    addFeedItem("Disconnected", "Closed WebSocket connection.", true);
  });

  el.inspectBtn.addEventListener("click", inspectStorage);

  el.joinChannelBtn.addEventListener("click", async () => {
    if (!connection) return;
    const ch = el.channelInput.value.trim();
    if (!ch) return;
    await connection.invoke("JoinChannel", ch);
    addFeedItem("SQLite Groups", `Joined #${ch} in room DO '${activeRoom}'`, true);
    await inspectStorage();
  });

  el.leaveChannelBtn.addEventListener("click", async () => {
    if (!connection) return;
    const ch = el.channelInput.value.trim();
    if (!ch) return;
    await connection.invoke("LeaveChannel", ch);
    addFeedItem("SQLite Groups", `Left #${ch} in room DO '${activeRoom}'`, true);
    await inspectStorage();
  });

  el.publishForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection) return;
    const ch = el.channelInput.value.trim() || "whiteboard";
    const author = el.authorInput.value.trim() || "web-designer";
    const text = el.updateInput.value.trim();
    if (!text) return;
    el.updateInput.value = "";
    await connection.send("PublishToChannel", ch, author, text);
  });

  el.presetSmallBtn.addEventListener("click", () => {
    el.draftKeyInput.value = "sticky-note";
    el.draftContentInput.value = "Small inline note stored in WebSocket attachment.";
    updateByteCount();
  });

  el.presetMediumBtn.addEventListener("click", () => {
    el.draftKeyInput.value = "architecture-spec";
    el.draftContentInput.value = "design-doc-block-".repeat(250);
    updateByteCount();
  });

  el.presetHugeBtn.addEventListener("click", () => {
    el.draftKeyInput.value = "oversized-18k-canvas";
    el.draftContentInput.value = "canvas-vector-node-".repeat(980);
    updateByteCount();
  });

  el.draftContentInput.addEventListener("input", updateByteCount);

  el.saveDraftBtn.addEventListener("click", async () => {
    if (!connection) return;
    const key = el.draftKeyInput.value.trim() || "draft";
    const content = el.draftContentInput.value;
    const res = await connection.invoke("SaveDraft", key, content);
    const report = await inspectStorage();
    const isSpilled = (report.spilledItemKeys || []).includes(key);
    el.draftResult.classList.remove("muted");
    el.draftResult.textContent = isSpilled
      ? `Saved '${res.key}' (${res.bytes.toLocaleString()} B) -> SPILLED to SQLite table signalr_connection_items!`
      : `Saved '${res.key}' (${res.bytes.toLocaleString()} B) -> kept INLINE inside ConnectionSnapshot WebSocket attachment.`;
  });

  el.loadDraftBtn.addEventListener("click", async () => {
    if (!connection) return;
    const key = el.draftKeyInput.value.trim() || "draft";
    const loaded = await connection.invoke("LoadDraft", key);
    el.draftResult.classList.remove("muted");
    if (loaded === null || loaded === undefined) {
      el.draftResult.textContent = `LoadDraft('${key}') -> not found in current connection Items.`;
    } else {
      const preview = loaded.length > 120 ? `${loaded.slice(0, 120)}...` : loaded;
      el.draftResult.textContent = `LoadDraft('${key}') rehydrated ${loaded.length.toLocaleString()} chars intact:\n${preview}`;
    }
  });

  el.presetSmallBtn.disabled = false;
  el.draftContentInput.value = "Small inline note stored in WebSocket attachment.";
  updateByteCount();
  connectToRoom("design");
})();
