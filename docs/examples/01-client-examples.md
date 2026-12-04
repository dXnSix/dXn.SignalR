# Client Examples (`dxn-signalr-client`)

Six self-contained, full-stack interactive client applications under [`examples/client/`](../../examples/client/) demonstrate every major capability of `dxn-signalr-client`—from basic JSON chat RPC to MessagePack telemetry, bidirectional streaming, stateful reconnect, custom TLS/auth, and browser WebAssembly.

Every example pairs a live interactive dark-mode web frontend served directly at `GET /` (using local vendored `@microsoft/signalr` assets for `01`–`05` and compiled Rust `dxn-signalr-client` WebAssembly for `06`, with zero external CDNs), a companion Rust Tokio SignalR server (`dxn-signalr-server` + `dxn-signalr-server-tokio`), an always-running Rust `dxn-signalr-client` companion app (`01`–`05`) that stays **Running** (green) in the Aspire Dashboard, and a .NET Aspire 17.0.1 AppHost (`apphost/AppHost.csproj`) so you can launch the full stack with a single command (`aspire run`) and zero hardcoded ports.

## Prerequisites

- **Rust 1.97+** with Cargo (`rustup show`)
- **.NET 10 SDK** and the **Aspire CLI** (`aspire --version`)
- **Node.js + pnpm** (used automatically by Aspire only if `tools-node/node_modules` has not been installed yet)
- **WebAssembly target** (required for Example 06):

```bash
rustup target add wasm32-unknown-unknown
```

> All 6 AppHosts share `artifacts-temp/examples-target` for native Cargo builds (and `artifacts-temp/examples-wasm-target` for Example 06) so shared workspace crates compile once and subsequent examples start quickly. Native clients (`01`–`05`) stay **Running** continuously by default under `aspire run` and also accept `--once` for a quick non-interactive smoke pass.

## Example Matrix

| # | Directory | Protocol / Target | Interactive Web UI (`GET /`) + Live Rust Client |
|---|---|---|---|
| 01 | [`01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/) | JSON · Native Tokio | **Live Multi-User Chat Room** — display name/room selector, live chat with always-running `rust-bot`, `WhoAmI`/`RoomStats`, callback subscription toggle, `HubException` trigger |
| 02 | [`02-messagepack-telemetry`](../../examples/client/02-messagepack-telemetry/) | MessagePack · Native Tokio | **Live MessagePack Telemetry Dashboard** — `MessagePackHubProtocol`, live CPU sparkline updated every 2s by the Rust MessagePack sensor, `IngestBatch`, `SetAlertThreshold` slider, live alerts feed |
| 03 | [`03-streaming-and-uploads`](../../examples/client/03-streaming-and-uploads/) | JSON · Native Tokio | **Streaming & Approval Console** — Start/Cancel live `PriceTick` stream, chunked `UploadReadings` progress bar, interactive `ApproveOrder` `ClientResult` popup or route to the live Rust risk worker |
| 04 | [`04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/) | JSON · Native Tokio | **Reconnect & Fault-Injection Workbench** — `/resilient` vs `/standard` toggle, Force TCP Drop + 5-event replay burst with zero gaps, live `ConnectionId` continuity badge, plus live Rust `pause()`/`resume()` feed |
| 05 | [`05-auth-tls-and-headers`](../../examples/client/05-auth-tls-and-headers/) | JSON · HTTPS/WSS Native | **Auth, JWT Rotation & Custom Headers Workbench** — Mint User/Admin JWTs, test 401 rejection, custom headers & `skipNegotiation` toggle, `AdminAction` role enforcement, plus live Rust HTTPS/WSS client status |
| 06 | [`06-browser-wasm-dashboard`](../../examples/client/06-browser-wasm-dashboard/) | JSON & MessagePack · Browser WASM | **Rust WASM Live Dashboard** — compiled `dxn-signalr-client` WebAssembly (`cdylib`, zero Tokio), JSON/MessagePack live toggle, `GetSnapshot`/`Ping`/`BroadcastMessage`, live DOM updates via `web-sys` |

## Shared Aspire Orchestration Pattern

Each example folder follows the same layout:

```text
examples/client/<nn-name>/
├── aspire.config.json        # Points Aspire CLI at apphost/AppHost.csproj
├── README.md                 # Quick-start summary and browser walkthrough
├── apphost/
│   ├── AppHost.csproj        # Aspire.Hosting.AppHost 17.0.1
│   └── src/AppHost.cs        # Dynamic endpoint, vendor, and build graph wiring
├── server/                   # Companion Rust Tokio SignalR hub + UI at / + GET /health
├── client/                   # Always-running dxn-signalr-client app (native bin or WASM cdylib)
└── web/ (or www/ in 06)      # Tailored interactive dark-mode browser frontend
```

When you run `aspire run`:

1. Aspire ensures local vendored SignalR browser assets exist in `tools-node/node_modules` (running `pnpm install --frozen-lockfile` only if absent) and executes `cargo build` resources into `artifacts-temp/examples-target`.
2. Aspire starts the companion server with an ephemeral port injected through `PORT` (and `HTTPS_PORT` in Example 05), passing `WEB_ROOT` and `SIGNALR_VENDOR_DIR`, and waits for `GET /health` to pass.
3. Aspire launches the Rust client (`01`–`05`) with `SIGNALR_URL` (or `SIGNALR_HTTPS_URL` + `SIGNALR_CA_PATH`), which performs a startup self-check and then stays **Running** continuously interacting with the hub and browser UI until stopped.

---

## 01 — Live Multi-User SignalR Chat Room

**Directory:** [`examples/client/01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/)

### Run

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `chat-server`: hosts `ChatHub` at `/chat`, `GET /health`, and the interactive **Live Multi-User Chat Room** UI at `/`.
- `chat-client`: runs a startup self-check (`JoinRoom`, `WhoAmI`, `RoomStats`, `HubException`, `unregister`, `LeaveRoom`), then keeps `rust-bot` connected live in `#lobby` (stays **Running** in Aspire Dashboard).

Click the `chat-server` HTTP URL in the Aspire Dashboard to open the chat UI:
- Pick a display name and room, send fire-and-forget (`send`) or RPC (`invoke`) messages, and chat live with `rust-bot` (try `/stats`, `/ping`, `/whoami`, or `/help`).
- Toggle **ReceiveMessage Subscription** off/on to test dynamic callback unregistration.
- Click **Trigger HubException ("forbidden")**, **Invoke WhoAmI**, and **Invoke RoomStats** to inspect structured hub responses and moderation errors.

### Key Client Patterns

- **Connecting (`SignalRClient::connect_with`)**: [`client/src/main.rs`](../../examples/client/01-basic-chat-cli/client/src/main.rs) parses `SIGNALR_URL` and configures `unsecure()` / `secure()` and `with_port(...)`.
- **Typed & low-level callbacks (`register` / `register_typed`)**: registers `UserJoined` and `ReceiveMessage` handlers and detaches them cleanly via `CallbackHandler::unregister`.
- **Structured hub errors (`ErrorKind::Hub`)**: server moderation throws `HubException`, matched with `err.kind() == ErrorKind::Hub` and `err.server_message()`.

---

## 02 — Live MessagePack Telemetry Dashboard

**Directory:** [`examples/client/02-messagepack-telemetry`](../../examples/client/02-messagepack-telemetry/)

### Run

```bash
cd examples/client/02-messagepack-telemetry
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `telemetry-server`: hosts `TelemetryHub` at `/telemetry` (JSON + binary MessagePack) and serves the live **MessagePack Telemetry Dashboard** at `/`.
- `telemetry-client`: runs an initial 103-sample binary MessagePack throughput pass (`protocol == "messagepack"`), then streams live `TelemetrySample` payloads every 2 seconds (stays **Running** in Aspire Dashboard).

Click the `telemetry-server` HTTP URL in the Aspire Dashboard:
- The browser connects over binary **`MessagePackHubProtocol`** and renders a live SVG sparkline chart, KPI cards, recent PascalCase DTO table, and live alerts log updated every 2 seconds by the Rust sensor.
- Click **Send MessagePack Batch** (`IngestBatch`), push single samples (`PushSample`), or slide **Alert Threshold** (`SetAlertThreshold`) to move the live alert line for both browser and Rust sensor pushes.

### Key Client Patterns

- **Enabling MessagePack**: [`client/Cargo.toml`](../../examples/client/02-messagepack-telemetry/client/Cargo.toml) enables `features = ["messagepack"]`, and [`client/src/main.rs`](../../examples/client/02-messagepack-telemetry/client/src/main.rs) calls `c.with_messagepack_protocol()`.
- **Pre-start callback registration (`SignalRClient::new` + `start().await`)**: `MetricAlert` and `ThresholdChanged` are registered before `start().await`.
- **PascalCase & camelCase wire contracts**: `TelemetrySample` uses `PascalCase` while summaries, alerts, and stats use `camelCase`.

---

## 03 — Interactive Streaming & Approval Console

**Directory:** [`examples/client/03-streaming-and-uploads`](../../examples/client/03-streaming-and-uploads/)

### Run

```bash
cd examples/client/03-streaming-and-uploads
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `streaming-server`: hosts `StreamingHub` at `/streaming` using a concurrent Tokio `ConnectionHandler` ([`server/src/main.rs`](../../examples/client/03-streaming-and-uploads/server/src/main.rs)) and serves the interactive console at `/`.
- `streaming-client`: completes startup streaming/upload/`ClientResult` checks, then stays **Running** as a registered Rust `ApproveOrder` risk worker while running periodic bounded uploads.

Click the `streaming-server` HTTP URL in the Aspire Dashboard:
1. **Live `PriceTick` Stream**: click **Start Stream**, observe live price ticks, then click **Cancel Stream** mid-stream to send `CancelInvocation` and watch `Canceled` increment.
2. **Chunked `UploadReadings`**: upload configurable sensor chunks via `signalR.Subject` with a live progress bar and server-aggregated `UploadSummary`.
3. **Bidirectional `ApproveOrder` (`ClientResult`)**: click **Request Interactive Browser Approval** to trigger a server-to-browser `ClientResult` popup (Approve/Reject with custom reason), or click **Route to Live Rust Client** to invoke `ApproveOrder` on the running Rust `dxn-signalr-client` (`qty <= 100 && price <= $200` auto-approval policy).

---

## 04 — Resilient Stateful Reconnect Workbench

**Directory:** [`examples/client/04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/)

### Run

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `resilient-server`: exposes `/resilient` (with `allow_stateful_reconnects = true` and `StatefulMessageBuffer`), `/standard` (non-stateful reconnect), an abortable TCP wrapper for `SimulateNetworkDrop`, and the fault-injection workbench at `/`.
- `resilient-client`: verifies `pause()`/`resume()`, abrupt TCP drop replay, and custom `BoundedBackoffPolicy`, then stays **Running** executing periodic live `pause()`/`resume()` and TCP drop-recovery cycles reported to the browser UI.

Click the `resilient-server` HTTP URL in the Aspire Dashboard:
- On `/resilient`, click **Schedule 5 Events + Force TCP Drop** to sever the server's TCP socket mid-burst and watch Stateful Reconnect replay all 5 events with `0` sequence gaps and an **identical `ConnectionId`**.
- Switch to `/standard`, reconnect, and click **Force TCP Drop Now** to observe standard reconnect negotiating a fresh `ConnectionId`.
- Inspect the live **Rust Client Resilience Feed** alongside your browser timeline.

---

## 05 — Auth, TLS & Custom Headers Workbench

**Directory:** [`examples/client/05-auth-tls-and-headers`](../../examples/client/05-auth-tls-and-headers/)

### Run

```bash
cd examples/client/05-auth-tls-and-headers
aspire run
```

### Aspire Resources & Interactive Walkthrough

- [`apphost/src/AppHost.cs`](../../examples/client/05-auth-tls-and-headers/apphost/src/AppHost.cs) generates a fresh ephemeral ECDSA P-256 CA and `localhost` server certificate into `artifacts-temp/examples-tls/` on every run.
- `security-server`: serves the browser workbench at `GET /` (HTTP) and hosts `/secure` and `/direct` behind Bearer auth middleware on both HTTP and unproxied `rustls` HTTPS/WSS (`HTTPS_PORT`).
- `security-client`: verifies custom-CA HTTPS (`tls-webpki-roots` + `with_additional_root_certificates_pem`), dynamic Bearer token refresh (`with_access_token_factory`), `skip_negotiation()` direct `wss://`, and `401` rejection, then stays **Running** rotating Bearer tokens periodically over HTTPS/WSS.

Click the `security-server` HTTP URL in the Aspire Dashboard:
- Click **Mint User JWT** or **Mint Admin JWT** (`/api/token`), inspect the decoded JWT payload, and connect with custom `X-Client-App` / `X-Correlation-Id` headers.
- Click **Test No Token (Expect 401)** and **Test Invalid Token (Expect 401)** to inspect real HTTP `401 Unauthorized` responses.
- Toggle **`skipNegotiation` Direct WebSocket Mode**, invoke **WhoAmI**, and test role enforcement with **AdminAction** (allowed for `admin`, denied with `HubException` for `user`).
- Watch the **Live Rust HTTPS/WSS Client** status panel show live token rotations over the ephemeral custom CA.

---

## 06 — Browser WASM Live Dashboard

**Directory:** [`examples/client/06-browser-wasm-dashboard`](../../examples/client/06-browser-wasm-dashboard/)

### Run

```bash
cd examples/client/06-browser-wasm-dashboard
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `wasm-bindgen-cli`: reuses (or automatically installs once into `artifacts-temp/tools/wasm-bindgen/<version>`) the exact `wasm-bindgen` CLI matching `client/Cargo.toml`.
- `dashboard-wasm-build` & `dashboard-wasm-bindgen`: compiles [`client/src/lib.rs`](../../examples/client/06-browser-wasm-dashboard/client/src/lib.rs) to `wasm32-unknown-unknown` and writes the JS/WASM bindings into `artifacts-temp/examples-wasm/06-browser-wasm-dashboard/`.
- `dashboard-server`: serves `/dashboard` (JSON + MessagePack, broadcasting live telemetry metrics every second with CORS enabled), the dark-mode UI at `/` + `/style.css`, and the compiled WASM package at `/pkg/`.

Click the `dashboard-server` HTTP URL in the Aspire Dashboard to launch the live WebAssembly dashboard:
- Toggle instantaneously between **JSON** and **MessagePack (Binary)** wire protocols powered directly by Rust `dxn-signalr-client` WASM (zero JS SignalR SDK).
- Watch live metric cards and animated meter bars update via `web-sys`, click **Invoke GetSnapshot**, send a **Ping** RPC, or broadcast a message across open tabs with **BroadcastMessage**.
