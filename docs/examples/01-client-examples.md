# Client Examples (`dxn-signalr-client`)

Six self-contained, full-stack interactive client applications under [`examples/client/`](../../examples/client/) demonstrate every major capability of `dxn-signalr-client`—from basic JSON chat RPC to MessagePack telemetry, bidirectional streaming, stateful reconnect, custom TLS/auth, and browser WebAssembly.

Every example enforces a clean, logical separation in the .NET Aspire 17.0.1 Dashboard:

- **Backend Server (`*-server`)**: a **pure SignalR backend API** (`dxn-signalr-server` + `dxn-signalr-server-tokio`) with zero HTML/CSS/JS serving. `GET /` returns `200 OK` JSON describing the SignalR hub routes and capabilities, and `GET /health` reports readiness.
- **Client App (`*-client` / `wasm-web-client`)**: has its **own clickable `http://localhost:<port>` URL** in the Aspire Dashboard!
  - In Examples `01`–`05`, the Rust **`dxn-signalr-client`** executable itself runs a lightweight local `axum` UI server (`GET /`, `/api/state`, `GET /events` SSE, `POST /api/*`) so every button click in your browser executes **real Rust `dxn-signalr-client` calls** against the backend server and streams real-time callbacks back via Server-Sent Events (zero JavaScript SignalR SDK and zero external CDNs).
  - In Example `06`, `wasm-web-client` serves the compiled Rust `dxn-signalr-client` WebAssembly (`wasm32-unknown-unknown`) frontend and `/config.json`, connecting directly cross-origin to `dashboard-server`.

## Prerequisites

- **Rust 1.97+** with Cargo (`rustup show`)
- **.NET 10 SDK** and the **Aspire CLI** (`aspire --version`)
- **WebAssembly target** (required for Example 06):

```bash
rustup target add wasm32-unknown-unknown
```

> All 6 AppHosts share `artifacts-temp/examples-target` for native Cargo builds (and `artifacts-temp/examples-wasm-target` for Example 06) so shared workspace crates compile once and subsequent examples start quickly. Native clients (`01`–`05`) stay **Running (Healthy)** continuously by default under `aspire run` and also accept `--once` for a quick non-interactive CLI verification pass.

## Example Matrix

| # | Directory | Protocol / Target | Clickable Client UI (`*-client` / `wasm-web-client`) |
|---|---|---|---|
| 01 | [`01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/) | JSON · Native Tokio | **`chat-client`** — Live Multi-User Chat Room powered by Rust `dxn-signalr-client`, chatting live with a second Rust peer (`rust-bot`), `WhoAmI`/`RoomStats`, real `CallbackHandler::unregister()` toggle, `ErrorKind::Hub` trigger |
| 02 | [`02-messagepack-telemetry`](../../examples/client/02-messagepack-telemetry/) | MessagePack · Native Tokio | **`telemetry-client`** — Live MessagePack Telemetry Dashboard powered by Rust `with_messagepack_protocol()`, live SVG CPU sparkline, `IngestBatch`, `SetAlertThreshold` slider, `PushSample`, live alerts feed |
| 03 | [`03-streaming-and-uploads`](../../examples/client/03-streaming-and-uploads/) | JSON · Native Tokio | **`streaming-client`** — Streaming & Approval Console driving Rust `enumerate_with_args` + mid-stream drop cancellation, `ArgumentConfiguration::stream` chunked uploads, and bidirectional `ApproveOrder` `ClientResult` (`ctx.complete`) |
| 04 | [`04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/) | JSON · Native Tokio | **`resilient-client`** — Reconnect & Fault-Injection Workbench driving Rust `client.pause()`/`client.resume()`, `/resilient` (`DefaultRetryPolicy` + Stateful Reconnect) vs `/standard` (`BoundedBackoffPolicy`), Force TCP Drop + 5-event replay burst |
| 05 | [`05-auth-tls-and-headers`](../../examples/client/05-auth-tls-and-headers/) | JSON · HTTPS/WSS Native | **`security-client`** — Auth, Ephemeral-CA TLS & Headers Workbench executing real Rust HTTPS/WSS connections (`tls-webpki-roots` + `with_additional_root_certificates_pem`), `with_access_token_factory` rotation, custom headers, `skip_negotiation()`, and `401` probes |
| 06 | [`06-browser-wasm-dashboard`](../../examples/client/06-browser-wasm-dashboard/) | JSON & MessagePack · Browser WASM | **`wasm-web-client`** — Compiled Rust `dxn-signalr-client` WebAssembly (`cdylib`, zero Tokio) connecting cross-origin to pure SignalR `dashboard-server`, JSON/MessagePack toggle, `GetSnapshot`/`Ping`/`BroadcastMessage` |

## Shared Aspire Orchestration Pattern

Each example folder follows the same layout:

```text
examples/client/<nn-name>/
├── aspire.config.json        # Points Aspire CLI at apphost/AppHost.csproj
├── README.md                 # Quick-start summary and browser walkthrough
├── apphost/
│   ├── AppHost.csproj        # Aspire.Hosting.AppHost 17.0.1
│   └── src/AppHost.cs        # Dynamic endpoint and build graph wiring
├── server/                   # Pure SignalR backend API (GET / -> JSON, GET /health)
├── client/                   # dxn-signalr-client app (native bin hosting UI in 01-05; WASM cdylib in 06)
├── web-host/ (06 only)       # Lightweight Rust host serving www/*, /pkg/*, and /config.json
└── web/ (or www/ in 06)      # Tailored interactive dark-mode browser frontend (zero JS SignalR SDK)
```

When you run `aspire run`:

1. Aspire builds the backend server and client binaries into `artifacts-temp/examples-target` (plus the WASM package into `artifacts-temp/examples-wasm/` in Example 06).
2. Aspire starts the pure SignalR backend (`*-server`) on an ephemeral `PORT` (plus `HTTPS_PORT` in Example 05) and waits for `GET /health` to pass.
3. Aspire starts the client resource (`*-client` or `wasm-web-client`) on its own ephemeral `CLIENT_PORT` with `SIGNALR_URL` (or `SIGNALR_HTTPS_URL` + `SIGNALR_CA_PATH`) pointing at the backend server, and marks it **Running (Healthy)** once its `/health` check passes.

---

## 01 — Live Multi-User SignalR Chat Room

**Directory:** [`examples/client/01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/)

### Run

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `chat-server`: pure SignalR backend hosting `ChatHub` at `/chat`, JSON service metadata at `GET /`, and `GET /health`.
- `chat-client`: runs a startup self-check, keeps a second Rust peer (`rust-bot`) connected in `#lobby`, and serves the interactive **Live Multi-User Chat Room** UI at its own clickable HTTP URL.

Click the **`chat-client`** HTTP URL in the Aspire Dashboard:
- Pick a display name and room, send fire-and-forget (`send_with_args`) or RPC (`invoke_with_args`) messages via Rust `dxn-signalr-client`, and chat live with `rust-bot` (try `/stats`, `/ping`, `/whoami`, or `/help`).
- Toggle **ReceiveMessage Subscription** off/on to invoke real `CallbackHandler::unregister()` / `register_typed(...)` on the Rust client.
- Click **Trigger HubException ("forbidden")**, **Invoke WhoAmI**, and **Invoke RoomStats** to inspect structured Rust responses and `ErrorKind::Hub` moderation errors.

### Key Client Patterns

- **Connecting (`SignalRClient::connect_with`)**: [`client/src/main.rs`](../../examples/client/01-basic-chat-cli/client/src/main.rs) parses `SIGNALR_URL` and configures `unsecure()` / `secure()` and `with_port(...)`.
- **Typed & low-level callbacks (`register` / `register_typed`)**: registers `UserJoined`, `UserLeft`, and `ReceiveMessage` handlers and detaches them cleanly via `CallbackHandler::unregister`.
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

- `telemetry-server`: pure SignalR backend hosting `TelemetryHub` at `/telemetry` (JSON + binary MessagePack), JSON metadata at `GET /`, and `GET /health`.
- `telemetry-client`: connects with `with_messagepack_protocol()`, runs an initial 103-sample binary MessagePack throughput pass (`protocol == "messagepack"`), streams live `TelemetrySample` payloads every 2 seconds, and serves the interactive **MessagePack Telemetry Dashboard** at its clickable HTTP URL.

Click the **`telemetry-client`** HTTP URL in the Aspire Dashboard:
- Watch the live SVG CPU sparkline, KPI cards, recent PascalCase DTO table, and live alerts feed streamed via SSE directly from Rust `dxn-signalr-client`'s MessagePack callbacks (`TelemetryUpdate`, `MetricAlert`, `ThresholdChanged`).
- Click **Send MessagePack Batch** (`IngestBatch`), push single samples (`PushSample`), or drag **Alert Threshold** (`SetAlertThreshold`)—all executed over binary MessagePack by Rust `dxn-signalr-client`.

### Key Client Patterns

- **Enabling MessagePack**: [`client/Cargo.toml`](../../examples/client/02-messagepack-telemetry/client/Cargo.toml) enables `features = ["messagepack"]`, and [`client/src/main.rs`](../../examples/client/02-messagepack-telemetry/client/src/main.rs) calls `c.with_messagepack_protocol()`.
- **Pre-start callback registration (`SignalRClient::new` + `start().await`)**: `TelemetryUpdate`, `MetricAlert`, and `ThresholdChanged` are registered before `start().await`.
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

- `streaming-server`: pure SignalR backend hosting `StreamingHub` at `/streaming` using a concurrent Tokio `ConnectionHandler` ([`server/src/main.rs`](../../examples/client/03-streaming-and-uploads/server/src/main.rs)), JSON metadata at `GET /`, and `GET /health`.
- `streaming-client`: completes startup streaming/upload/`ClientResult` checks, stays **Running (Healthy)** with both an interactive Rust client and an auto-risk-policy Rust worker, and serves the interactive console at its clickable HTTP URL.

Click the **`streaming-client`** HTTP URL in the Aspire Dashboard:
1. **Live `PriceTick` Stream**: click **Start Rust Stream** (`enumerate_with_args`), observe live price ticks via SSE, then click **Cancel Stream (drop)** mid-stream to drop the Rust `ManualStream` and send `CancelInvocation`.
2. **Chunked `UploadReadings`**: upload configurable sensor chunks via Rust `ArgumentConfiguration::stream` (`futures::channel::mpsc`) with a live progress bar and server-aggregated `UploadSummary`.
3. **Bidirectional `ApproveOrder` (`ClientResult`)**: click **Interactive Approval (Operator)** to answer a server-to-Rust-client `ApproveOrder` invocation via `ctx.complete(decision)` from the UI popup, or click **Auto Risk Policy (Rust Worker)** to evaluate `qty <= 100 && price <= $200` automatically in Rust.

---

## 04 — Resilient Stateful Reconnect Workbench

**Directory:** [`examples/client/04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/)

### Run

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```

### Aspire Resources & Interactive Walkthrough

- `resilient-server`: pure SignalR backend exposing `/resilient` (with `allow_stateful_reconnects = true` and `StatefulMessageBuffer`), `/standard` (non-stateful reconnect), an abortable TCP wrapper for `SimulateNetworkDrop`, JSON metadata at `GET /`, and `GET /health`.
- `resilient-client`: verifies `pause()`/`resume()`, abrupt TCP drop replay, and custom `BoundedBackoffPolicy`, then hosts the interactive fault-injection workbench at its clickable HTTP URL alongside a background Rust peer running periodic resilience cycles.

Click the **`resilient-client`** HTTP URL in the Aspire Dashboard:
- Click **Pause (`client.pause()`)** and **Resume (`client.resume()`)** to pause and resume the live Rust `dxn-signalr-client` with zero message loss and an identical `ConnectionId`.
- On `/resilient`, click **Schedule 5 Events + Force TCP Drop** to sever the TCP socket mid-burst and watch Rust Stateful Reconnect replay all 5 events with `0` sequence gaps and an **identical `ConnectionId`**.
- Disconnect, switch to `/standard`, reconnect, and click **Force TCP Drop Now** to watch the custom `BoundedBackoffPolicy` negotiate a fresh `ConnectionId`.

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
- `security-server`: pure SignalR backend exposing JSON metadata at `GET /`, `GET /health`, and Bearer-protected `/secure` and `/direct` hubs over unproxied `rustls` HTTPS/WSS (`HTTPS_PORT`).
- `security-client`: verifies custom-CA HTTPS (`tls-webpki-roots` + `with_additional_root_certificates_pem`), dynamic Bearer token rotation (`with_access_token_factory`), `skip_negotiation()` direct `wss://`, and `401` rejection, then hosts the interactive security workbench at its clickable HTTP URL where every action runs over real HTTPS/WSS.

Click the **`security-client`** HTTP URL in the Aspire Dashboard:
- Connect as **User**, **Admin**, or **Service** over custom-CA HTTPS/WSS with custom `X-Client-App` / `X-Correlation-Id` headers.
- Click **Rotate Token & Reconnect (HTTPS/WSS)** to watch `with_access_token_factory` issue the next token generation.
- Click **Probe No Token** and **Probe Invalid Token** to observe `ErrorKind::Authentication` rejections over HTTPS.
- Toggle **`skip_negotiation()` Direct `wss://` Mode**, invoke **WhoAmI** / **VerifyEcho**, and test role enforcement with **AdminAction** (allowed for `admin`/`service`, denied with `HubException` for `user`).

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
- `dashboard-server`: pure SignalR backend serving `/dashboard` (JSON + MessagePack, broadcasting live telemetry metrics every second with CORS enabled), JSON metadata at `GET /`, and `GET /health`.
- `wasm-web-client`: lightweight Rust web host ([`web-host/src/main.rs`](../../examples/client/06-browser-wasm-dashboard/web-host/src/main.rs)) serving the dark-mode UI at `/`, compiled WASM assets at `/pkg/`, and `/config.json` pointing the browser WASM `dxn-signalr-client` directly at `dashboard-server`.

Click the **`wasm-web-client`** HTTP URL in the Aspire Dashboard to launch the live WebAssembly dashboard:
- Toggle instantaneously between **JSON** and **MessagePack (Binary)** wire protocols powered directly by Rust `dxn-signalr-client` WASM (zero JS SignalR SDK) connecting cross-origin to `dashboard-server`.
- Watch live metric cards and animated meter bars update via `web-sys`, click **Invoke GetSnapshot**, send a **Ping** RPC, or broadcast a message across open tabs with **BroadcastMessage**.
