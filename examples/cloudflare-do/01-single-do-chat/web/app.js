(() => {
  const RECORD_SEP = "\x1e";
  const JSON_PING_FRAME = `{"type":6}${RECORD_SEP}`;

  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    protoPill: document.getElementById("protoPill"),
    kpiCid: document.getElementById("kpiCid"),
    kpiShard: document.getElementById("kpiShard"),
    kpiTags: document.getElementById("kpiTags"),
    kpiSockets: document.getElementById("kpiSockets"),
    kpiPing: document.getElementById("kpiPing"),
    usernameInput: document.getElementById("usernameInput"),
    protocolSelect: document.getElementById("protocolSelect"),
    connectBtn: document.getElementById("connectBtn"),
    disconnectBtn: document.getElementById("disconnectBtn"),
    refreshStatusBtn: document.getElementById("refreshStatusBtn"),
    pingBtn: document.getElementById("pingBtn"),
    chatFeed: document.getElementById("chatFeed"),
    chatForm: document.getElementById("chatForm"),
    chatInput: document.getElementById("chatInput"),
    sendChatBtn: document.getElementById("sendChatBtn"),
    echoForm: document.getElementById("echoForm"),
    echoInput: document.getElementById("echoInput"),
    echoBtn: document.getElementById("echoBtn"),
    echoResult: document.getElementById("echoResult"),
    statusJson: document.getElementById("statusJson"),
    eventLog: document.getElementById("eventLog"),
    clearLogBtn: document.getElementById("clearLogBtn"),
  };

  let connection = null;
  let activeProtocol = "json";
  let currentCid = null;

  function timeNow() {
    return new Date().toLocaleTimeString([], { hour12: false });
  }

  function addLog(msg, level = "") {
    const line = document.createElement("div");
    line.className = `log-entry ${level}`;
    line.textContent = `[${timeNow()}] ${msg}`;
    el.eventLog.appendChild(line);
    el.eventLog.scrollTop = el.eventLog.scrollHeight;
  }

  function appendChat({ user, text, cid, kind = "normal" }) {
    const div = document.createElement("div");
    div.className = `msg ${kind}`;
    const meta = document.createElement("div");
    meta.className = "msg-meta";
    const u = document.createElement("span");
    u.className = "msg-user";
    u.textContent = user;
    const right = document.createElement("span");
    right.className = "mono";
    right.textContent = cid ? `${cid} · ${timeNow()}` : timeNow();
    meta.append(u, right);

    const body = document.createElement("div");
    body.textContent = text;
    div.append(meta, body);
    el.chatFeed.appendChild(div);
    el.chatFeed.scrollTop = el.chatFeed.scrollHeight;
  }

  function setState(state) {
    el.connBadge.className = `status-pill status-${state}`;
    const connected = state === "connected";
    el.connText.textContent =
      state === "connected" ? "Connected" : state === "connecting" ? "Connecting..." : "Disconnected";
    el.connectBtn.disabled = state !== "disconnected";
    el.disconnectBtn.disabled = !connected;
    el.refreshStatusBtn.disabled = !connected;
    el.chatInput.disabled = !connected;
    el.sendChatBtn.disabled = !connected;
    el.echoInput.disabled = !connected;
    el.echoBtn.disabled = !connected;
    el.protocolSelect.disabled = state !== "disconnected";
  }

  async function refreshInspector() {
    if (!connection) return;
    try {
      const [who, status] = await Promise.all([
        connection.invoke("WhoAmI"),
        connection.invoke("DoStatus"),
      ]);
      currentCid = who.connectionId;
      el.kpiCid.textContent = who.connectionId;
      el.kpiShard.textContent = status.shard;
      el.kpiTags.textContent = (status.tags || []).join(", ");
      el.kpiSockets.textContent = String(status.liveWebSockets);
      el.statusJson.textContent = JSON.stringify({ whoAmI: who, doStatus: status }, null, 2);
      addLog(`Refreshed WhoAmI & DoStatus (liveWebSockets=${status.liveWebSockets})`, "ok");
    } catch (err) {
      addLog(`Inspector error: ${err.message || err}`, "err");
    }
  }

  async function connect() {
    activeProtocol = el.protocolSelect.value;
    setState("connecting");
    el.protoPill.textContent = `Protocol: ${activeProtocol === "msgpack" ? "MessagePack" : "JSON"}`;
    addLog(`Negotiating /hubs/chat over WebSockets (${activeProtocol})...`);

    const builder = new signalR.HubConnectionBuilder()
      .withUrl("/hubs/chat", {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning);

    if (activeProtocol === "msgpack") {
      builder.withHubProtocol(new signalR.protocols.msgpack.MessagePackHubProtocol());
    }

    connection = builder.build();

    connection.on("SystemNotice", (msg) => {
      appendChat({ user: "SignalRHubDO (OnConnected)", text: msg, kind: "system" });
      addLog(`SystemNotice: ${msg}`, "ok");
    });

    connection.on("ReceiveMessage", (user, text, cid) => {
      const isSelf = cid && currentCid && cid === currentCid;
      appendChat({ user, text, cid, kind: isSelf ? "self" : "normal" });
    });

    connection.onclose((err) => {
      setState("disconnected");
      el.kpiCid.textContent = "—";
      el.kpiTags.textContent = "—";
      addLog(err ? `Closed with error: ${err.message}` : "Disconnected cleanly.", err ? "err" : "warn");
      connection = null;
    });

    try {
      await connection.start();
      setState("connected");
      addLog(`Connected to SignalRHubDO (${activeProtocol})`, "ok");
      await refreshInspector();
    } catch (err) {
      setState("disconnected");
      addLog(`Connect failed: ${err.message || err}`, "err");
      connection = null;
    }
  }

  async function disconnect() {
    if (!connection) return;
    const conn = connection;
    connection = null;
    await conn.stop();
    setState("disconnected");
  }

  // Sends a genuine SignalR JSON Ping frame (`{"type":6}\x1e`) over a negotiated WebSocket
  // to directly measure Cloudflare's zero-wake edge auto-response pair.
  async function sendManualEdgePing() {
    el.pingBtn.disabled = true;
    try {
      const negResp = await fetch("/hubs/chat/negotiate?negotiateVersion=1", { method: "POST" });
      if (!negResp.ok) throw new Error(`negotiate HTTP ${negResp.status}`);
      const neg = await negResp.json();
      const token = encodeURIComponent(neg.connectionToken || neg.connectionId);
      const wsProto = location.protocol === "https:" ? "wss:" : "ws:";
      const ws = new WebSocket(`${wsProto}//${location.host}/hubs/chat?id=${token}`);

      const rttMs = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          ws.close();
          reject(new Error("Ping timeout"));
        }, 5000);

        let pingStart = 0;
        let handshaked = false;

        ws.onopen = () => {
          ws.send(`{"protocol":"json","version":1}${RECORD_SEP}`);
        };
        ws.onerror = () => {
          clearTimeout(timer);
          reject(new Error("WebSocket error during ping probe"));
        };
        ws.onmessage = (ev) => {
          const data = String(ev.data || "");
          if (!handshaked) {
            handshaked = true;
            pingStart = performance.now();
            ws.send(JSON_PING_FRAME);
            return;
          }
          if (data.includes('"type":6')) {
            const elapsed = performance.now() - pingStart;
            clearTimeout(timer);
            ws.close();
            resolve(elapsed);
          }
        };
      });

      const formatted = `${rttMs.toFixed(1)} ms`;
      el.kpiPing.textContent = formatted;
      el.echoResult.textContent = `Edge Ping OK -> sent {"type":6}\\x1e, received {"type":6}\\x1e in ${formatted} (zero-wake WebSocketRequestResponsePair)`;
      el.echoResult.classList.remove("muted");
      addLog(`Manual SignalR JSON ping ponged at edge in ${formatted}`, "ok");
    } catch (err) {
      el.echoResult.textContent = `Ping probe failed: ${err.message || err}`;
      addLog(`Ping probe error: ${err.message || err}`, "err");
    } finally {
      el.pingBtn.disabled = false;
    }
  }

  el.connectBtn.addEventListener("click", connect);
  el.disconnectBtn.addEventListener("click", disconnect);
  el.refreshStatusBtn.addEventListener("click", refreshInspector);
  el.pingBtn.addEventListener("click", sendManualEdgePing);
  el.clearLogBtn.addEventListener("click", () => { el.eventLog.innerHTML = ""; });

  el.chatForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection) return;
    const user = el.usernameInput.value.trim() || "browser-user";
    const text = el.chatInput.value.trim();
    if (!text) return;
    el.chatInput.value = "";
    try {
      await connection.send("SendMessage", user, text);
    } catch (err) {
      addLog(`SendMessage failed: ${err.message || err}`, "err");
    }
  });

  document.querySelectorAll(".chip[data-msg]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      if (!connection) {
        addLog("Connect first before sending a quick message.", "warn");
        return;
      }
      const user = el.usernameInput.value.trim() || "browser-user";
      const text = btn.getAttribute("data-msg");
      await connection.send("SendMessage", user, text);
    });
  });

  el.echoForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!connection) return;
    const payload = el.echoInput.value;
    const t0 = performance.now();
    try {
      const echoed = await connection.invoke("Echo", payload);
      const dt = (performance.now() - t0).toFixed(1);
      el.echoResult.textContent = `Echo(${JSON.stringify(payload)}) -> ${JSON.stringify(echoed)} (${dt} ms via ${activeProtocol})`;
      el.echoResult.classList.remove("muted");
      addLog(`Echo RPC returned in ${dt} ms`, "ok");
    } catch (err) {
      addLog(`Echo failed: ${err.message || err}`, "err");
    }
  });

  // Auto-connect on load for immediate live interaction.
  connect();
})();
