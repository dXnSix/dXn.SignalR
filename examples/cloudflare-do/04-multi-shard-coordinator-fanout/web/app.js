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

  let connection = null;
  let myIdentity = null;

  function nowStr() {
    return new Date().toLocaleTimeString([], { hour12: false });
  }

  function addEvent(title, body, kind = "") {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const t = document.createElement("span");
    t.className = "msg-title";
    t.textContent = title;
    const tm = document.createElement("span");
    tm.className = "mono";
    tm.textContent = nowStr();
    meta.append(t, tm);
    const p = document.createElement("div");
    p.textContent = body;
    div.append(meta, p);
    el.eventFeed.appendChild(div);
    el.eventFeed.scrollTop = el.eventFeed.scrollHeight;
  }

  function setConnected(state) {
    el.connBadge.className = `status-pill status-${state}`;
    el.connText.textContent =
      state === "connected" ? "Connected" : state === "connecting" ? "Connecting..." : "Disconnected";
    const ok = state === "connected";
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
      node.disabled = !ok;
    }
  }

  async function refreshDirectory() {
    try {
      const resp = await fetch("/api/directory");
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const dir = await resp.json();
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
            askBtn.disabled = !connection;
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
    } catch (err) {
      addEvent("Directory Error", err.message || String(err), "announce");
    }
  }

  async function invokePeer(targetCid, question) {
    if (!connection || !targetCid) return;
    el.invokeResult.classList.remove("muted");
    el.invokeResult.textContent = `Invoking ApproveQuestion on ${targetCid} across shards...`;
    const t0 = performance.now();
    try {
      const answer = await connection.invoke("AskPeerClient", targetCid, question);
      const dt = (performance.now() - t0).toFixed(1);
      el.invokeResult.textContent = `Cross-Shard InvokeAsync OK (${dt} ms) -> ${JSON.stringify(answer)}`;
      addEvent(`InvokeAsync Result (${dt} ms)`, `${targetCid} replied: ${answer}`, "invoke");
    } catch (err) {
      el.invokeResult.textContent = `InvokeAsync failed: ${err.message || err}`;
      addEvent("InvokeAsync Error", err.message || String(err), "announce");
    }
  }

  async function connect() {
    if (connection) {
      const old = connection;
      connection = null;
      await old.stop();
    }
    setConnected("connecting");
    const uid = el.userIdInput.value.trim() || "browser-ops";
    const shard = el.shardSelect.value;
    const params = new URLSearchParams();
    params.set("access_token", `user:${uid}`);
    if (shard) params.set("shard", shard);

    const conn = new signalR.HubConnectionBuilder()
      .withUrl(`/hubs/global?${params.toString()}`, {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    conn.on("GlobalBroadcast", (sender, message) => {
      addEvent(`GlobalBroadcast (from ${sender})`, message);
    });
    conn.on("GroupBroadcast", (group, message) => {
      addEvent(`GroupBroadcast (#${group})`, message);
    });
    conn.on("UserDirect", (message) => {
      addEvent("UserDirect (uid: targeted)", message, "direct");
    });
    conn.on("SystemAnnouncement", (title, body) => {
      addEvent(`SystemAnnouncement · ${title}`, body, "announce");
    });
    conn.on("ApproveQuestion", (prompt) => {
      const shardId = myIdentity ? myIdentity.shardId : "unknown";
      const reply = `approved-by-${uid} (browser on ${shardId}): ${prompt}`;
      addEvent("Incoming InvokeAsync (ApproveQuestion)", `Prompt: "${prompt}" -> Auto-replied: "${reply}"`, "invoke");
      return reply;
    });

    conn.onclose(() => {
      if (connection === conn) {
        connection = null;
        myIdentity = null;
        setConnected("disconnected");
        el.shardPill.textContent = "My Shard: —";
        refreshDirectory();
      }
    });

    try {
      await conn.start();
      connection = conn;
      setConnected("connected");
      myIdentity = await conn.invoke("ShardIdentity");
      el.kpiShard.textContent = myIdentity.shardId;
      el.shardPill.textContent = `My Shard: ${myIdentity.shardId}`;
      el.kpiUser.textContent = myIdentity.userId || "anonymous";
      el.kpiCid.textContent = myIdentity.connectionId;
      addEvent("Connected", `Assigned to DO shard '${myIdentity.shardId}' as user '${myIdentity.userId}' (${myIdentity.connectionId})`);
      await conn.invoke("JoinGlobalGroup", "ops");
      await refreshDirectory();
    } catch (err) {
      setConnected("disconnected");
      addEvent("Connect Failed", err.message || String(err), "announce");
    }
  }

  el.connectBtn.addEventListener("click", connect);
  el.disconnectBtn.addEventListener("click", async () => {
    if (!connection) return;
    const old = connection;
    connection = null;
    myIdentity = null;
    await old.stop();
    setConnected("disconnected");
    await refreshDirectory();
  });
  el.refreshDirBtn.addEventListener("click", refreshDirectory);
  el.clearFeedBtn.addEventListener("click", () => { el.eventFeed.innerHTML = ""; });

  el.globalForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection) return;
    const msg = el.globalMsgInput.value.trim();
    if (!msg) return;
    await connection.send("BroadcastGlobal", msg);
  });

  el.joinGroupBtn.addEventListener("click", async () => {
    if (!connection) return;
    const g = el.groupNameInput.value.trim();
    if (!g) return;
    await connection.invoke("JoinGlobalGroup", g);
    addEvent("Coordinator Group", `Joined global group #${g} on shard ${myIdentity.shardId}`);
    await refreshDirectory();
  });

  el.sendGroupBtn.addEventListener("click", async () => {
    if (!connection) return;
    const g = el.groupNameInput.value.trim() || "ops";
    const msg = el.groupMsgInput.value.trim();
    if (!msg) return;
    await connection.send("SendGlobalGroup", g, msg);
  });

  el.userForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection) return;
    const target = el.targetUserInput.value.trim();
    const msg = el.userMsgInput.value.trim();
    if (!target || !msg) return;
    await connection.send("SendUserDirect", target, msg);
    addEvent(`Sent UserDirect -> ${target}`, msg, "direct");
  });

  el.announceForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const title = el.announceTitleInput.value.trim() || "Announcement";
    const body = el.announceBodyInput.value.trim() || "Global fan-out";
    const resp = await fetch("/admin/announce", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ title, body }),
    });
    if (!resp.ok) {
      addEvent("Announce Failed", `HTTP ${resp.status}`, "announce");
    }
  });

  el.invokeForm.addEventListener("submit", (e) => {
    e.preventDefault();
    const cid = el.peerCidInput.value.trim();
    const q = el.peerQuestionInput.value.trim() || "Approve cross-shard action?";
    invokePeer(cid, q);
  });

  connect();
})();
