# Client Examples (`dxn-signalr-client`)

Six self-contained, runnable client applications under [`examples/client/`](../../examples/client/) demonstrate every major capability of `dxn-signalr-client`—from basic JSON chat RPC to MessagePack telemetry, bidirectional streaming, stateful reconnect, custom TLS/auth, and browser WebAssembly.

Every example pairs a runnable `dxn-signalr-client` application with a companion Rust Tokio SignalR server (`dxn-signalr-server` + `dxn-signalr-server-tokio`) and a .NET Aspire AppHost (`apphost/AppHost.csproj`) so you can launch the full stack with a single command (`aspire run`) and zero hardcoded ports.

## Prerequisites

- **Rust 1.97+** with Cargo (`rustup show`)
- **.NET 10 SDK** and the **Aspire CLI** (`aspire --version`)
- **WebAssembly target** (required for Example 06):

```bash
rustup target add wasm32-unknown-unknown
```

> All 6 AppHosts share `artifacts-temp/examples-target` for native Cargo builds (and `artifacts-temp/examples-wasm-target` for Example 06) so shared workspace crates compile once and subsequent examples start quickly.

## Example Matrix

| # | Directory | Protocol / Target | Highlighted Client Capabilities |
|---|---|---|---|
| 01 | [`01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/) | JSON · Native Tokio | `connect_with`, `invoke_with_args`, `send_with_args`, `register` / `register_typed`, `unregister`, `ErrorKind::Hub`, `stop` / `disconnect` |
| 02 | [`02-messagepack-telemetry`](../../examples/client/02-messagepack-telemetry/) | MessagePack · Native Tokio | `features = ["messagepack"]`, `with_messagepack_protocol()`, PascalCase & camelCase DTOs, batch RPC, live push alerts |
| 03 | [`03-streaming-and-uploads`](../../examples/client/03-streaming-and-uploads/) | JSON · Native Tokio | `enumerate_with_args` + early drop cancellation, bounded client-to-server `ArgumentConfiguration::stream`, bidirectional `ClientResult` |
| 04 | [`04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/) | JSON · Native Tokio | `StatefulReconnectConfig`, `DefaultRetryPolicy`, custom `ReconnectionPolicy`, `on_reconnecting` / `on_reconnected` / `on_closed`, `pause()` / `resume()` |
| 05 | [`05-auth-tls-and-headers`](../../examples/client/05-auth-tls-and-headers/) | JSON · HTTPS/WSS Native | Dynamic Bearer `with_access_token_factory`, `authenticate_bearer`, `with_header` / `with_request_hook` / `with_invocation_headers`, ephemeral custom CA + `tls-webpki-roots`, `skip_negotiation()` |
| 06 | [`06-browser-wasm-dashboard`](../../examples/client/06-browser-wasm-dashboard/) | JSON & MessagePack · Browser WASM | `wasm32-unknown-unknown` `cdylib`, zero Tokio, browser WebSockets, live DOM rendering via `web-sys`, interactive protocol switching |

## Shared Aspire Orchestration Pattern

Each example folder follows the same layout:

```text
examples/client/<nn-name>/
├── aspire.config.json        # Points Aspire CLI at apphost/AppHost.csproj
├── README.md                 # Quick-start summary
├── apphost/
│   ├── AppHost.csproj        # Aspire.Hosting.AppHost 17.0.1
│   └── src/AppHost.cs        # Dynamic endpoint & build graph wiring
├── server/                   # Companion Rust Tokio SignalR hub + GET /health
└── client/                   # Runnable dxn-signalr-client demo (native bin or WASM cdylib)
```

When you run `aspire run`:

1. Aspire executes `cargo build` resources writing into `artifacts-temp/examples-target` (never modifying tracked files).
2. Aspire starts the companion server with an ephemeral port injected through `PORT` (and `HTTPS_PORT` in Example 05) and waits for `GET /health` to pass.
3. Aspire launches the client with `SIGNALR_URL` (or `SIGNALR_HTTPS_URL` + `SIGNALR_CA_PATH`) wired directly from the server resource's dynamic endpoint.

---

## 01 — Basic Chat CLI

**Directory:** [`examples/client/01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/)

### Run

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

### Aspire Resources & What to Observe

- `chat-server-build` / `chat-client-build`: compiles the Rust server and client into `artifacts-temp/examples-target`.
- `chat-server`: hosts `ChatHub` at `/chat` and `GET /health`.
- `chat-client`: connects two concurrent users (`alice` and `bob`), runs the full room chat workflow, validates every assertion, and exits with code `0`.

Open the Aspire Dashboard URL printed in your terminal and inspect the **Console** logs of `chat-client` to see Alice and Bob joining `#lobby`, exchanging broadcasts, observing the moderated `HubException`, detaching callbacks, and disconnecting cleanly.

### Key Client Patterns

- **Connecting (`SignalRClient::connect_with`)**: [`client/src/main.rs`](../../examples/client/01-basic-chat-cli/client/src/main.rs) parses `SIGNALR_URL` and configures `unsecure()` / `secure()` and `with_port(...)`.
- **Typed & low-level callbacks (`register` / `register_typed`)**: Alice attaches a manual `register("UserJoined", ...)` callback using `ctx.argument::<String>(...)`, while Bob uses `register_typed("ReceiveMessage", ...)` for automatic tuple deserialization into `ChatMessage`.
- **Request/response vs. fire-and-forget**: `invoke_with_args` joins rooms (`JoinRoom`), fetches room history (`GetHistory`), and leaves (`LeaveRoom`); `send_with_args` fires broadcasts (`SendMessage`).
- **Structured hub errors (`ErrorKind::Hub`)**: Sending a message with `"forbidden"` triggers a server-side `HubException` from [`server/src/main.rs`](../../examples/client/01-basic-chat-cli/server/src/main.rs), which the client matches with `err.kind() == ErrorKind::Hub` and reads via `err.server_message()`.
- **Dynamic unregistration & graceful close**: `on_message.unregister()` detaches Bob's handler before a final test message, followed by `alice.stop().await` and `bob.disconnect()`.

---

## 02 — MessagePack Telemetry

**Directory:** [`examples/client/02-messagepack-telemetry`](../../examples/client/02-messagepack-telemetry/)

### Run

```bash
cd examples/client/02-messagepack-telemetry
aspire run
```

### Aspire Resources & What to Observe

- `telemetry-server`: hosts `TelemetryHub` at `/telemetry` with both JSON and MessagePack hub protocols enabled.
- `telemetry-client`: connects over binary MessagePack, ingests 5 batches of 20 telemetry samples plus 3 live fire-and-forget samples, receives 7 server-pushed `MetricAlert` callbacks, confirms `protocol == "messagepack"`, prints throughput in samples/sec, and exits cleanly.

### Key Client Patterns

- **Enabling MessagePack**: [`client/Cargo.toml`](../../examples/client/02-messagepack-telemetry/client/Cargo.toml) enables `features = ["messagepack"]` on `dxn-signalr-client`, and [`client/src/main.rs`](../../examples/client/02-messagepack-telemetry/client/src/main.rs) calls `c.with_messagepack_protocol()`.
- **Pre-start callback registration (`SignalRClient::new` + `start().await`)**: `MetricAlert` is registered before `start().await` so no early push alerts can race with startup.
- **PascalCase & camelCase wire contracts**: `TelemetrySample` uses `#[serde(rename_all = "PascalCase")]` (matching ASP.NET Core / .NET MessagePack DTO conventions), while `BatchSummary`, `MetricAlert`, and `ServerStats` use `#[serde(rename_all = "camelCase")]`.
- **High-throughput batch RPC + fire-and-forget push**: Combines `invoke_with_args("IngestBatch", ...)` returning `BatchSummary` with `send_with_args("PushSample", ...)`.

---

## 03 — Streaming & Uploads

**Directory:** [`examples/client/03-streaming-and-uploads`](../../examples/client/03-streaming-and-uploads/)

### Run

```bash
cd examples/client/03-streaming-and-uploads
aspire run
```

### Aspire Resources & What to Observe

- `streaming-server`: hosts `StreamingHub` at `/streaming` using a concurrent Tokio `ConnectionHandler` ([`server/src/main.rs`](../../examples/client/03-streaming-and-uploads/server/src/main.rs)) so server streams, upload items, and client results flow concurrently.
- `streaming-client`: runs three distinct streaming/bidirectional phases in sequence and prints server-verified counts and decisions in the Aspire console logs.

### Key Client Patterns

1. **Server-to-client streaming with early cancellation**: [`client/src/main.rs`](../../examples/client/03-streaming-and-uploads/client/src/main.rs) calls `enumerate_with_args::<PriceTick, _>("StreamPrices", ...)`, consumes 5 ticks from the `ManualStream`, and drops it early. Dropping the stream transmits `CancelInvocation`; the client then queries `CanceledStreamCount` to prove the server terminated the producer loop.
2. **Client-to-server bounded upload stream**: Produces 6 `SensorReading` items through a bounded `futures::channel::mpsc::channel(4)` passed to `args.argument("lab-sensor-01").stream(upload_rx)` inside `invoke_with_args("UploadReadings", ...)`, receiving the server's `UploadSummary` (`count`, `min`, `max`, `average`).
3. **Bidirectional `ClientResult`**: Registers `"ApproveOrder"`, checks `ctx.expects_result()`, spawns an async task via `InvocationContext::spawn`, and calls `ctx.complete(decision).await`. Invoking `"RequestOrderApproval"` causes the hub to call back into the client via `clients.caller().invoke("ApproveOrder", ...)` and receive both an approval (`ORD-1001`) and a risk-limit rejection (`ORD-1002`).

---

## 04 — Resilient Stateful Reconnect

**Directory:** [`examples/client/04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/)

### Run

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```

### Aspire Resources & What to Observe

- `resilient-server`: exposes `/resilient` (with `allow_stateful_reconnects = true` and a `StatefulMessageBuffer` replay sink) and `/standard` (standard non-stateful reconnect), plus an abortable TCP wrapper so `SimulateNetworkDrop` abruptly severs the underlying socket without a WebSocket Close frame ([`server/src/main.rs`](../../examples/client/04-resilient-stateful-reconnect/server/src/main.rs)).
- `resilient-client`: executes two resilience phases and prints lifecycle transitions, connection IDs, and zero-loss replay confirmations.

### Key Client Patterns

- **Stateful reconnect + `DefaultRetryPolicy`**: Phase 1 in [`client/src/main.rs`](../../examples/client/04-resilient-stateful-reconnect/client/src/main.rs) configures `StatefulReconnectConfig::new(256 * 1024)` and `ReconnectionConfig { policy: Arc::new(DefaultRetryPolicy) }`.
- **Lifecycle hooks**: Registers `on_reconnecting`, `on_reconnected`, and `on_closed` before `start().await`.
- **Mobile backgrounding (`pause()` / `resume()`)**: Schedules 6 server events, pauses the client (`ConnectionStatus::Paused`), waits while the server emits events into the stateful replay buffer, resumes (`ConnectionStatus::Connected`), and verifies the **same `connection_id()`** and all 6/6 events delivered in order.
- **Abrupt physical network drop (transparent stateful resume)**: Triggers `SimulateNetworkDrop` while 4 server events are in flight; `dxn-signalr-client` transparently resumes the stateful WebSocket underneath the logical connection with the **same `connection_id()`** and replays all 4/4 events with zero loss.
- **Custom `ReconnectionPolicy` + lifecycle hooks**: Phase 2 implements `BoundedBackoffPolicy::next_retry_delay_with(&self, context: &RetryContext)` inspecting `previous_retry_count`, `elapsed`, and `retry_reason` against `/standard`, observing `on_reconnecting`, `on_reconnected` with a fresh `connection_id()`, and `on_closed(None)` on graceful stop.

---

## 05 — Auth, TLS & Headers

**Directory:** [`examples/client/05-auth-tls-and-headers`](../../examples/client/05-auth-tls-and-headers/)

### Run

```bash
cd examples/client/05-auth-tls-and-headers
aspire run
```

### Aspire Resources & What to Observe

- [`apphost/src/AppHost.cs`](../../examples/client/05-auth-tls-and-headers/apphost/src/AppHost.cs) generates a fresh ephemeral ECDSA P-256 CA and `localhost` server certificate into `artifacts-temp/examples-tls/` on every run (no private keys or certs are committed).
- `security-server`: exposes an HTTP `/health` endpoint for Aspire and an unproxied `rustls` HTTPS/WSS listener (`HTTPS_PORT`) hosting `/secure` and `/direct` behind Bearer authentication middleware ([`server/src/main.rs`](../../examples/client/05-auth-tls-and-headers/server/src/main.rs)).
- `security-client`: verifies negotiated HTTPS with dynamic Bearer token refresh, direct `skip_negotiation()` WSS mode, custom HTTP/invocation headers, and 401 rejection of invalid tokens.

### Key Client Patterns

- **Custom Root CA + bundled Mozilla roots (`tls-webpki-roots`)**: [`client/Cargo.toml`](../../examples/client/05-auth-tls-and-headers/client/Cargo.toml) enables `tls-webpki-roots` and `tls-ring`; [`client/src/main.rs`](../../examples/client/05-auth-tls-and-headers/client/src/main.rs) calls `c.use_webpki_roots()` and `c.with_additional_root_certificates_pem(ca_pem)`.
- **Dynamic Bearer token refresh**: `c.with_access_token_factory(...)` yields a new token generation on every connect/restart; the client verifies `refreshed_snapshot.token_generation > first_snapshot.token_generation`.
- **Custom HTTP, per-request, and invocation headers**: Combines `c.with_header("X-Client-App", ...)`, `c.with_request_hook(...)` (`X-Correlation-Id`), and `c.with_invocation_headers(...)` (W3C `traceparent`).
- **Direct WebSocket mode (`skip_negotiation()`)**: Configures `c.authenticate_bearer(...)`, `c.with_transports(Transports::WEB_SOCKETS)`, and `c.skip_negotiation()`, asserting `connection_id().is_none()` while invoking `WhoAmI` over `wss://`.
- **Authentication failure handling**: Attempts a connection with an invalid Bearer token and confirms `ErrorKind::Authentication`.

---

## 06 — Browser WASM Live Dashboard

**Directory:** [`examples/client/06-browser-wasm-dashboard`](../../examples/client/06-browser-wasm-dashboard/)

### Run

```bash
cd examples/client/06-browser-wasm-dashboard
aspire run
```

### Aspire Resources & What to Observe

- `wasm-bindgen-cli`: reuses (or automatically installs once into `artifacts-temp/tools/wasm-bindgen/<version>`) the exact `wasm-bindgen` CLI matching `client/Cargo.toml`.
- `dashboard-wasm-build` & `dashboard-wasm-bindgen`: compiles [`client/src/lib.rs`](../../examples/client/06-browser-wasm-dashboard/client/src/lib.rs) to `wasm32-unknown-unknown` and writes the JS/WASM bindings into `artifacts-temp/examples-wasm/06-browser-wasm-dashboard/`.
- `dashboard-server`: serves the live SignalR hub at `/dashboard` (JSON + MessagePack, broadcasting live telemetry metrics every second with CORS enabled) alongside the browser UI at `/` and generated WASM package at `/pkg/`.

Click the `dashboard-server` HTTP URL in the Aspire Dashboard to open the live dashboard in your browser. Switch between **JSON** and **MessagePack (Binary)**, click **Connect**, observe live metric cards updating every second from the Rust WASM client, send a **Ping**, and click **Disconnect** for a clean close.

### Key Client Patterns

- **Zero-Tokio browser `cdylib`**: [`client/Cargo.toml`](../../examples/client/06-browser-wasm-dashboard/client/Cargo.toml) builds a `cdylib` depending only on `dxn-signalr-client` (`features = ["messagepack"]`), `wasm-bindgen`, `wasm-bindgen-futures`, `web-sys`, and `serde`.
- **Browser WebSockets & live DOM updates**: [`client/src/lib.rs`](../../examples/client/06-browser-wasm-dashboard/client/src/lib.rs) connects with `SignalRClient::new` + `start().await`, updates metric cards and `#event-feed` directly through `web_sys::window().document().get_element_by_id(...)` inside `register_typed("ReceiveMetric", ...)` and `register_typed("ReceiveEvent", ...)`, and cleanly closes via `client.stop().await`.
- **Standard ES module host page**: [`www/index.html`](../../examples/client/06-browser-wasm-dashboard/www/index.html) and [`www/app.js`](../../examples/client/06-browser-wasm-dashboard/www/app.js) load `/pkg/dashboard_client.js` and discover the SignalR hub URL dynamically from `window.location.origin`.
