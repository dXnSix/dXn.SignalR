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

  let isConnected = false;

  function fmtTime(ms) {
    return new Date(ms || Date.now()).toLocaleTimeString([], { hour12: false });
  }

  function updateByteCount() {
    const bytes = new TextEncoder().encode(el.draftContentInput.value).length;
    el.draftByteCount.textContent = `${bytes.toLocaleString()} B`;
  }

  function addFeedItem({ title, body, room, sys = false, timestampMs = null }) {
    const div = document.createElement("div");
    div.className = `msg${sys ? " sys" : ""}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const left = document.createElement("span");
    left.className = "msg-user";
    left.textContent = title;
    const right = document.createElement("span");
    right.className = "mono";
    right.textContent = `DO:${room || "—"} · ${fmtTime(timestampMs)}`;
    meta.append(left, right);
    const p = document.createElement("div");
    p.textContent = body;
    div.append(meta, p);
    el.boardFeed.appendChild(div);
    el.boardFeed.scrollTop = el.boardFeed.scrollHeight;
  }

  function renderStorage(report) {
    if (!report) return;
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

  function applyState(snap) {
    isConnected = Boolean(snap.connected);
    el.connBadge.className = `status-pill status-${isConnected ? "connected" : "disconnected"}`;
    el.connText.textContent = isConnected ? "Connected" : "Disconnected";
    if (snap.activeRoom) {
      el.roomInput.value = snap.activeRoom;
      el.roomPill.textContent = `DO Shard: ${snap.activeRoom}`;
    }
    for (const node of [
      el.disconnectBtn,
      el.inspectBtn,
      el.channelInput,
      el.joinChannelBtn,
      el.leaveChannelBtn,
      el.updateInput,
      el.publishBtn,
      el.draftKeyInput,
      el.draftContentInput,
      el.saveDraftBtn,
      el.loadDraftBtn,
    ]) {
      node.disabled = !isConnected;
    }
    if (snap.storage) {
      renderStorage(snap.storage);
    }
  }

  async function apiPost(path, payload = {}) {
    const resp = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
    return data;
  }

  async function loadInitialState() {
    const resp = await fetch("/api/state");
    if (!resp.ok) return;
    const snap = await resp.json();
    applyState(snap);
    el.boardFeed.innerHTML = "";
    for (const item of snap.feed || []) addFeedItem(item);
  }

  function startSse() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "state" && msg.snapshot) {
          applyState(msg.snapshot);
        } else if (msg.type === "feed" && msg.item) {
          addFeedItem(msg.item);
        }
      } catch (_) {}
    };
  }

  async function switchRoom(room) {
    el.switchRoomBtn.disabled = true;
    try {
      const snap = await apiPost("/api/connect", {
        room: room || "design",
        channel: el.channelInput.value.trim() || "whiteboard",
      });
      el.boardFeed.innerHTML = "";
      for (const item of snap.feed || []) addFeedItem(item);
      applyState(snap);
    } catch (err) {
      addFeedItem({ title: "Error", body: err.message || String(err), room, sys: true });
    } finally {
      el.switchRoomBtn.disabled = false;
    }
  }

  el.switchRoomBtn.addEventListener("click", () => switchRoom(el.roomInput.value));
  document.querySelectorAll(".room-chip").forEach((btn) => {
    btn.addEventListener("click", () => switchRoom(btn.getAttribute("data-room")));
  });

  el.disconnectBtn.addEventListener("click", async () => {
    const snap = await apiPost("/api/disconnect");
    applyState(snap);
  });

  el.inspectBtn.addEventListener("click", async () => {
    const report = await apiPost("/api/inspect");
    renderStorage(report);
  });

  el.joinChannelBtn.addEventListener("click", async () => {
    const ch = el.channelInput.value.trim();
    if (!ch) return;
    const report = await apiPost("/api/channel/join", { channel: ch });
    renderStorage(report);
  });

  el.leaveChannelBtn.addEventListener("click", async () => {
    const ch = el.channelInput.value.trim();
    if (!ch) return;
    const report = await apiPost("/api/channel/leave", { channel: ch });
    renderStorage(report);
  });

  el.publishForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!isConnected) return;
    const channel = el.channelInput.value.trim() || "whiteboard";
    const author = el.authorInput.value.trim() || "rust-designer";
    const update = el.updateInput.value.trim();
    if (!update) return;
    el.updateInput.value = "";
    await apiPost("/api/channel/publish", { channel, author, update });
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
    const key = el.draftKeyInput.value.trim() || "draft";
    const content = el.draftContentInput.value;
    const res = await apiPost("/api/draft/save", { key, content });
    renderStorage(res.storage);
    el.draftResult.classList.remove("muted");
    el.draftResult.textContent = res.spilled
      ? `Saved '${res.saved.key}' (${res.saved.bytes.toLocaleString()} B) -> SPILLED to SQLite table signalr_connection_items!`
      : `Saved '${res.saved.key}' (${res.saved.bytes.toLocaleString()} B) -> kept INLINE inside ConnectionSnapshot WebSocket attachment.`;
  });

  el.loadDraftBtn.addEventListener("click", async () => {
    const key = el.draftKeyInput.value.trim() || "draft";
    const res = await apiPost("/api/draft/load", { key });
    el.draftResult.classList.remove("muted");
    if (res.content === null || res.content === undefined) {
      el.draftResult.textContent = `LoadDraft('${key}') -> not found in current connection Items.`;
    } else {
      const preview = res.content.length > 120 ? `${res.content.slice(0, 120)}...` : res.content;
      el.draftResult.textContent = `LoadDraft('${key}') rehydrated ${res.content.length.toLocaleString()} chars intact:\n${preview}`;
    }
  });

  el.draftContentInput.value = "Small inline note stored in WebSocket attachment.";
  updateByteCount();
  startSse();
  loadInitialState();
})();
