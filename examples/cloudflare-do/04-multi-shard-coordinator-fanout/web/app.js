(() => {
  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    shardPill: document.getElementById("shardPill"),
    kpiShard: document.getElementById("kpiShard"),
    kpiUser: document.getElementById("kpiUser"),
    kpiCid: document.getElementById("kpiCid"),
    kpiShardCount: document.getElementById("kpiShardCount"),
    kpiConnCount: document.getElementById("kpiConnCount"),
    userIdInput: document.getElementById("userIdInput"),
    shardSelect: document.getElementById("shardSelect"),
    connectBtn: document.getElementById("connectBtn"),
    disconnectBtn: document.getElementById("disconnectBtn"),
    refreshDirBtn: document.getElementById("refreshDirBtn"),
    shardGrid: document.getElementById("shardGrid"),
    globalForm: document.getElementById("globalForm"),
    globalMsgInput: document.getElementById("globalMsgInput"),
    globalSendBtn: document.getElementById("globalSendBtn"),
    groupNameInput: document.getElementById("groupNameInput"),
    joinGroupBtn: document.getElementById("joinGroupBtn"),
    groupMsgInput: document.getElementById("groupMsgInput"),
    sendGroupBtn: document.getElementById("sendGroupBtn"),
    userForm: document.getElementById("userForm"),
    targetUserInput: document.getElementById("targetUserInput"),
    userMsgInput: document.getElementById("userMsgInput"),
    sendUserBtn: document.getElementById("sendUserBtn"),
    announceForm: document.getElementById("announceForm"),
    announceTitleInput: document.getElementById("announceTitleInput"),
    announceBodyInput: document.getElementById("announceBodyInput"),
    announceBtn: document.getElementById("announceBtn"),
    invokeForm: document.getElementById("invokeForm"),
    peerCidInput: document.getElementById("peerCidInput"),
    peerQuestionInput: document.getElementById("peerQuestionInput"),
    askPeerBtn: document.getElementById("askPeerBtn"),
    invokeResult: document.getElementById("invokeResult"),
    eventFeed: document.getElementById("eventFeed"),
    clearFeedBtn: document.getElementById("clearFeedBtn"),
  };

  let isConnected = false;
  let myIdentity = null;

  function fmtTime(ms) {
    return new Date(ms || Date.now()).toLocaleTimeString([], { hour12: false });
  }

  function addEvent({ title, body, kind = "", timestampMs = null }) {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const t = document.createElement("span");
    t.className = "msg-title";
    t.textContent = title;
    const tm = document.createElement("span");
    tm.className = "mono";
    tm.textContent = fmtTime(timestampMs);
    meta.append(t, tm);
    const p = document.createElement("div");
    p.textContent = body;
    div.append(meta, p);
    el.eventFeed.appendChild(div);
    el.eventFeed.scrollTop = el.eventFeed.scrollHeight;
  }

  function renderDirectory(dir) {
    if (!dir) return;
    el.kpiShardCount.textContent = String((dir.registeredShards || []).length);
    el.kpiConnCount.textContent = String((dir.connections || []).length);

    const shardNames = Array.from(
      new Set([...(dir.poolShards || []), ...(dir.registeredShards || [])])
    ).sort();

    el.shardGrid.innerHTML = "";
    let suggestedPeer = null;

    for (const shard of shardNames) {
      const box = document.createElement("div");
      const isMine = myIdentity && myIdentity.shardId === shard;
      box.className = `shard-box${isMine ? " mine" : ""}`;

      const conns = (dir.connections || []).filter((c) => c.shardId === shard);
      const groups = (dir.groupShards || []).filter((g) => g.shardId === shard);

      const head = document.createElement("div");
      head.className = "shard-head";
      const name = document.createElement("span");
      name.className = "shard-name";
      name.textContent = isMine ? `${shard} (YOUR SHARD)` : shard;
      const count = document.createElement("span");
      count.className = "hint mono";
      count.textContent = `${conns.length} conn${conns.length === 1 ? "" : "s"}`;
      head.append(name, count);
      box.appendChild(head);

      if (groups.length > 0) {
        const gRow = document.createElement("div");
        gRow.className = "shard-groups";
        for (const g of groups) {
          const chip = document.createElement("span");
          chip.className = "grp-chip";
          chip.textContent = `#${g.groupName}`;
          gRow.appendChild(chip);
        }
        box.appendChild(gRow);
      }

      if (conns.length === 0) {
        const empty = document.createElement("div");
        empty.className = "hint";
        empty.textContent = "Idle shard (0 active connections)";
        box.appendChild(empty);
      } else {
        for (const c of conns) {
          const isSelf = myIdentity && myIdentity.connectionId === c.connectionId;
          if (!isSelf && !suggestedPeer && (!myIdentity || c.shardId !== myIdentity.shardId)) {
            suggestedPeer = c.connectionId;
          }
          const row = document.createElement("div");
          row.className = "conn-row";
          const info = document.createElement("div");
          info.className = "conn-info";
          const u = document.createElement("span");
          u.className = "conn-user";
          u.textContent = `${c.userId || "anonymous"}${isSelf ? " (you)" : ""}`;
          const cid = document.createElement("span");
          cid.className = "conn-cid";
          cid.textContent = c.connectionId;
          info.append(u, cid);

          const askBtn = document.createElement("button");
          askBtn.type = "button";
          askBtn.className = "btn btn-accent btn-xs";
          askBtn.textContent = "Ask Peer";
          askBtn.disabled = !isConnected;
          askBtn.addEventListener("click", () => {
            el.peerCidInput.value = c.connectionId;
            invokePeer(c.connectionId, el.peerQuestionInput.value.trim() || "Approve cross-shard request?");
          });

          row.append(info, askBtn);
          box.appendChild(row);
        }
      }

      el.shardGrid.appendChild(box);
    }

    if (!el.peerCidInput.value && suggestedPeer) {
      el.peerCidInput.value = suggestedPeer;
    }
  }

  function applyState(snap) {
    isConnected = Boolean(snap.connected);
    myIdentity = snap.identity || null;
    el.connBadge.className = `status-pill status-${isConnected ? "connected" : "disconnected"}`;
    el.connText.textContent = isConnected ? "Connected" : "Disconnected";
    el.shardPill.textContent = myIdentity ? `My Shard: ${myIdentity.shardId}` : "My Shard: —";
    el.kpiShard.textContent = myIdentity ? myIdentity.shardId : "—";
    el.kpiUser.textContent = myIdentity ? (myIdentity.userId || "anonymous") : "—";
    el.kpiCid.textContent = myIdentity ? myIdentity.connectionId : "—";

    for (const node of [
      el.disconnectBtn,
      el.globalMsgInput,
      el.globalSendBtn,
      el.groupNameInput,
      el.joinGroupBtn,
      el.groupMsgInput,
      el.sendGroupBtn,
      el.targetUserInput,
      el.userMsgInput,
      el.sendUserBtn,
      el.peerCidInput,
      el.peerQuestionInput,
      el.askPeerBtn,
    ]) {
      node.disabled = !isConnected;
    }
    if (snap.directory) {
      renderDirectory(snap.directory);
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

  async function refreshDirectory() {
    try {
      const resp = await fetch("/api/directory");
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const dir = await resp.json();
      renderDirectory(dir);
    } catch (err) {
      addEvent({ title: "Directory Error", body: err.message || String(err), kind: "announce" });
    }
  }

  async function invokePeer(targetCid, question) {
    if (!isConnected || !targetCid) return;
    el.invokeResult.classList.remove("muted");
    el.invokeResult.textContent = `Invoking ApproveQuestion on ${targetCid} across shards via Rust dxn-signalr-client...`;
    try {
      const res = await apiPost("/api/ask-peer", { targetCid, question });
      el.invokeResult.textContent = `Cross-Shard InvokeAsync OK (${Number(res.latencyMs).toFixed(1)} ms) -> ${JSON.stringify(res.answer)}`;
    } catch (err) {
      el.invokeResult.textContent = `InvokeAsync failed: ${err.message || err}`;
      addEvent({ title: "InvokeAsync Error", body: err.message || String(err), kind: "announce" });
    }
  }

  async function loadInitialState() {
    const resp = await fetch("/api/state");
    if (!resp.ok) return;
    const snap = await resp.json();
    applyState(snap);
    el.eventFeed.innerHTML = "";
    for (const ev of snap.events || []) addEvent(ev);
  }

  function startSse() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "state" && msg.snapshot) {
          applyState(msg.snapshot);
        } else if (msg.type === "feed" && msg.event) {
          addEvent(msg.event);
        }
      } catch (_) {}
    };
  }

  el.connectBtn.addEventListener("click", async () => {
    el.connectBtn.disabled = true;
    try {
      const snap = await apiPost("/api/connect", {
        userId: el.userIdInput.value.trim() || "rust-ops",
        shard: el.shardSelect.value,
      });
      applyState(snap);
    } catch (err) {
      addEvent({ title: "Connect Failed", body: err.message || String(err), kind: "announce" });
    } finally {
      el.connectBtn.disabled = false;
    }
  });

  el.disconnectBtn.addEventListener("click", async () => {
    const snap = await apiPost("/api/disconnect");
    applyState(snap);
  });

  el.refreshDirBtn.addEventListener("click", refreshDirectory);
  el.clearFeedBtn.addEventListener("click", () => { el.eventFeed.innerHTML = ""; });

  el.globalForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const message = el.globalMsgInput.value.trim();
    if (!message) return;
    await apiPost("/api/broadcast", { message });
  });

  el.joinGroupBtn.addEventListener("click", async () => {
    const group = el.groupNameInput.value.trim();
    if (!group) return;
    const res = await apiPost("/api/group/join", { group });
    if (res.directory) renderDirectory(res.directory);
  });

  el.sendGroupBtn.addEventListener("click", async () => {
    const group = el.groupNameInput.value.trim() || "ops";
    const message = el.groupMsgInput.value.trim();
    if (!message) return;
    await apiPost("/api/group/send", { group, message });
  });

  el.userForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const targetUser = el.targetUserInput.value.trim();
    const message = el.userMsgInput.value.trim();
    if (!targetUser || !message) return;
    await apiPost("/api/user/send", { targetUser, message });
  });

  el.announceForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const title = el.announceTitleInput.value.trim() || "Announcement";
    const body = el.announceBodyInput.value.trim() || "Global fan-out";
    try {
      await apiPost("/api/announce", { title, body });
    } catch (err) {
      addEvent({ title: "Announce Failed", body: err.message || String(err), kind: "announce" });
    }
  });

  el.invokeForm.addEventListener("submit", (e) => {
    e.preventDefault();
    const cid = el.peerCidInput.value.trim();
    const q = el.peerQuestionInput.value.trim() || "Approve cross-shard action?";
    invokePeer(cid, q);
  });

  startSse();
  loadInitialState();
})();
