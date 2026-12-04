import init, {
  connect_dashboard,
  disconnect_dashboard,
  fetch_snapshot,
  send_broadcast,
  send_ping,
} from "/pkg/dashboard_client.js";

const protoJsonBtn = document.getElementById("proto-json-btn");
const protoMsgpackBtn = document.getElementById("proto-msgpack-btn");
const connectBtn = document.getElementById("connect-btn");
const disconnectBtn = document.getElementById("disconnect-btn");
const snapshotBtn = document.getElementById("snapshot-btn");
const pingForm = document.getElementById("ping-form");
const pingInput = document.getElementById("ping-input");
const broadcastForm = document.getElementById("broadcast-form");
const senderInput = document.getElementById("sender-input");
const broadcastInput = document.getElementById("broadcast-input");
const clearFeedBtn = document.getElementById("clear-feed-btn");
const eventFeed = document.getElementById("event-feed");
const statusEl = document.getElementById("connection-status");
const backendUrlEl = document.getElementById("backend-url");

let selectedProtocol = "json";
let signalrBaseUrl = window.location.origin;

function setSelectedProtocol(proto) {
  selectedProtocol = proto;
  protoJsonBtn.classList.toggle("active", proto === "json");
  protoMsgpackBtn.classList.toggle("active", proto === "messagepack");
}

async function connectCurrent() {
  try {
    await connect_dashboard(signalrBaseUrl, selectedProtocol);
  } catch (err) {
    statusEl.textContent = `Error: ${err}`;
    statusEl.className = "badge badge-danger";
    console.error("connect_dashboard failed:", err);
  }
}

async function boot() {
  try {
    const cfgResp = await fetch("/config.json");
    if (cfgResp.ok) {
      const cfg = await cfgResp.json();
      if (cfg.signalrUrl) {
        signalrBaseUrl = cfg.signalrUrl;
      }
    }
    if (backendUrlEl) {
      backendUrlEl.textContent = `${signalrBaseUrl}/dashboard`;
    }

    await init("/pkg/dashboard_client_bg.wasm");

    protoJsonBtn.addEventListener("click", async () => {
      setSelectedProtocol("json");
      await connectCurrent();
    });

    protoMsgpackBtn.addEventListener("click", async () => {
      setSelectedProtocol("messagepack");
      await connectCurrent();
    });

    connectBtn.addEventListener("click", connectCurrent);

    disconnectBtn.addEventListener("click", async () => {
      try {
        await disconnect_dashboard();
      } catch (err) {
        console.error("disconnect_dashboard failed:", err);
      }
    });

    snapshotBtn.addEventListener("click", async () => {
      try {
        await fetch_snapshot();
      } catch (err) {
        console.error("fetch_snapshot failed:", err);
      }
    });

    pingForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      try {
        await send_ping(pingInput.value.trim() || "ping");
      } catch (err) {
        console.error("send_ping failed:", err);
      }
    });

    broadcastForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      try {
        const sender = senderInput.value.trim() || "wasm-tab";
        const text = broadcastInput.value.trim();
        if (!text) return;
        await send_broadcast(sender, text);
        broadcastInput.value = "";
      } catch (err) {
        console.error("send_broadcast failed:", err);
      }
    });

    clearFeedBtn.addEventListener("click", () => {
      eventFeed.innerHTML = "";
    });

    await connectCurrent();
  } catch (err) {
    statusEl.textContent = `WASM init failed: ${err}`;
    statusEl.className = "badge badge-danger";
    console.error("WASM boot error:", err);
  }
}

boot();
