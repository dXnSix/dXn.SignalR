import init, {
  connect_dashboard,
  disconnect_dashboard,
  send_ping,
} from "/pkg/dashboard_client.js";

const protocolSelect = document.getElementById("protocol-select");
const connectBtn = document.getElementById("connect-btn");
const disconnectBtn = document.getElementById("disconnect-btn");
const pingInput = document.getElementById("ping-input");
const pingBtn = document.getElementById("ping-btn");
const statusEl = document.getElementById("connection-status");

async function connectCurrent() {
  const protocol = protocolSelect.value;
  try {
    await connect_dashboard(window.location.origin, protocol);
  } catch (err) {
    statusEl.textContent = `Error: ${err}`;
    console.error("connect_dashboard failed:", err);
  }
}

async function boot() {
  try {
    await init("/pkg/dashboard_client_bg.wasm");
    connectBtn.addEventListener("click", connectCurrent);
    disconnectBtn.addEventListener("click", async () => {
      await disconnect_dashboard();
    });
    pingBtn.addEventListener("click", async () => {
      try {
        await send_ping(pingInput.value || "ping");
      } catch (err) {
        console.error("send_ping failed:", err);
      }
    });
    await connectCurrent();
  } catch (err) {
    statusEl.textContent = `WASM init failed: ${err}`;
    console.error("WASM boot error:", err);
  }
}

boot();
