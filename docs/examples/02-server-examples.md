# Tokio Server Examples

Six complete, runnable full-stack Rust SignalR applications under
[`examples/server/`](../../examples/server/) show how to build production servers with
`dxn-signalr-server` and `dxn-signalr-server-tokio`, paired with interactive client apps powered by
`dxn-signalr-client`. Every example is orchestrated with **.NET Aspire** (`aspire run`), allocates
dynamic ports with zero hardcoded endpoints, compiles against a shared build cache
(`artifacts-temp/examples-target`), and cleanly separates responsibilities in the Aspire Dashboard:

- **Backend Server (`*-server`):** Pure SignalR backend API only — hosts the SignalR hub endpoint,
  returns JSON API metadata at `GET /`, and serves `GET /health` with zero static HTML/JS assets.
- **Client App (`*-client`):** Connects over real Rust `dxn-signalr-client` connections to the
  backend server, runs an initial end-to-end verification showcase, and hosts a tailored dark-mode
  **interactive web UI on its own clickable Aspire HTTP URL (`CLIENT_PORT`)** using vanilla
  `fetch('/api/...')` + Server-Sent Events (`/events`) with zero Node/npm or JavaScript SignalR
  dependencies!

## Prerequisites

- **Rust 1.97+** (`rustup`, `cargo`)
- **.NET 10 SDK** (`dotnet --version`)
- **Aspire CLI** (`aspire --version`, matching `Aspire.Hosting.AppHost` `17.0.1`)

## Quick start (any example)

Every example uses the same workflow:

```bash
cd examples/server/<example-directory>
aspire run
```

Or on Windows PowerShell:

```powershell
Set-Location examples\server\<example-directory>
aspire run
```

When `aspire run` starts:

1. Aspire builds the example's `server` and `client` Rust binaries into
   `artifacts-temp/examples-target` (shared across all examples for fast incremental rebuilds).
2. Aspire starts the pure Tokio SignalR backend (`*-server`) with a dynamically assigned `PORT`
   (plus `HTTPS_PORT` and an ephemeral development certificate for example `06`) and polls
   `GET /health` until ready.
3. Once the server's `/health` is green, Aspire launches the `*-client` executable with
   `SIGNALR_URL` pointed at the server's dynamic endpoint, `WEB_ROOT` pointed at the example's
   `web/` directory, and its own dynamic HTTP endpoint (`CLIENT_PORT`) health-checked at `/health`.
   The client runs its initial verification showcase, logs `PASSED!`, and then **stays `Running`
   (Healthy) in the Aspire Dashboard** with its interactive web UI open (pass `--once` to the
   client binary for single-shot CLI smoke runs).
4. **Click the `*-client` HTTP endpoint URL in the Aspire Dashboard** to open the tailored
   interactive UI powered directly by Rust `dxn-signalr-client`!

## Example catalog

| # | Directory | Hub Endpoint | Key Features Demonstrated |
|---|---|---|---|
| 01 | [`01-macro-chat-server`](../../examples/server/01-macro-chat-server/README.md) | `/hubs/chat` | `#[hub]`, `#[hub_method]`, `#[hub_client]` strongly-typed `TypedHubCallerClients`, `SignalRRouterExt::map_hub`, groups (`add_to_group`/`remove_from_group`), `caller`, `others_in_group`, `all_except` |
| 02 | [`02-builder-stock-ticker`](../../examples/server/02-builder-stock-ticker/README.md) | `/hubs/ticker` | Macro-free `HubBuilder` (`default-features = false`), `ServerStream` + `CancelInvocation`, simultaneous JSON & MessagePack clients, `SerializedHubMessage` broadcast deduplication, out-of-band `HubContext` background publisher |
| 03 | [`03-upload-and-client-results`](../../examples/server/03-upload-and-client-results/README.md) | `/hubs/telemetry` | Client-to-server upload streaming (`ClientStreamReceiver`), race-free `dispatch_action_owned` upload stream registration, server-initiated `SingleClientProxy::invoke_core` RPC & `HubContext::clients().client(...)` |
| 04 | [`04-filters-and-audit-middleware`](../../examples/server/04-filters-and-audit-middleware/README.md) | `/hubs/orders` | Composed `HubFilter` chain (`AuditLoggingFilter`, `ValidationAndRateLimitFilter`, `ArgumentNormalizationFilter`), `on_connected`/`on_disconnected` filters, `HubException` short-circuiting, error masking |
| 05 | [`05-auth-jwt-and-refresh`](../../examples/server/05-auth-jwt-and-refresh/README.md) | `/hubs/enterprise` | Bearer HS256 JWT verification, `RequestPrincipalExtension(ClaimsPrincipal)`, `AuthorizePolicy` (`#[authorize]`, `#[authorize("Admin")]`, `#[allow_anonymous]`), `POST /refresh` (`enable_authentication_refresh`, `OnAuthenticationRefresh`, `Hub::on_authentication_refreshed`), `Clients.User(...)` |
| 06 | [`06-all-transports-tls-h2`](../../examples/server/06-all-transports-tls-h2/README.md) | `/hubs/transport` | WebSockets (HTTP/1.1 Upgrade + HTTP/2 Extended `CONNECT` RFC 8441), Server-Sent Events (SSE), Long Polling (`GET`/`POST`/`DELETE`), Stateful Reconnect (`allow_stateful_reconnects`), `rustls` TLS (`--features tls`) with Aspire-generated dev cert, graceful shutdown |

---

## 01 — Macro Chat Server

- **Path:** [`examples/server/01-macro-chat-server/`](../../examples/server/01-macro-chat-server/README.md)
- **Reference docs:** [Getting started](../server/01-getting-started.md),
  [Macros and typed clients](../server/03-macros-and-typed-clients.md)

### Run

```bash
cd examples/server/01-macro-chat-server
aspire run
```

### Aspire Dashboard resources

- `chat-server-build` / `chat-client-build` — Cargo build tasks targeting `artifacts-temp/examples-target`.
- `macro-chat-server` — Pure SignalR backend serving JSON metadata at `GET /`, `GET /health`, and `/hubs/chat` via `SignalRRouterExt::map_hub`.
- `macro-chat-client` — Runs the 3-client (`Alice`, `Bob`, `Charlie`) verification showcase, keeps Rust peer **`Alice (Rust)`** online in `#rust-room`, and hosts the Interactive Room Chat UI at its Aspire HTTP URL (`CLIENT_PORT`) powered by a live Rust `dxn-signalr-client` connection.

### Interactive Client UI (`macro-chat-client`)

Click the **`macro-chat-client`** HTTP endpoint in the Aspire Dashboard to open the **Interactive Room Chat UI**:

- **Switch identity & rooms:** Change your display name, join/leave `#rust-room`, `#general`, `#ops`, or any custom room, and watch live member counts (`GetRooms`).
- **Chat with the live Rust peer:** Send messages in `#rust-room` (`SendToRoom` via `others_in_group`) through the Rust client and watch `Alice (Rust)` reply live.
- **Test `all_except` announcements:** Send a `BroadcastExcept` system announcement with an optional **Exclude my own connectionId** toggle.

### Feature breakdown

- **`#[hub_client]` strongly-typed proxy:** `ChatClient` generates `ChatClientProxy` with typed
  methods (`user_joined`, `user_left`, `receive_message`, `room_notice`, `system_announcement`).
- **`#[hub]` & `#[hub_method("...")]`:** Exposes `WhoAmI`, `GetRooms`, `JoinRoom`, `LeaveRoom`,
  `SendToRoom`, and `BroadcastExcept` with automatic injection of `&HubCallerContext`,
  `Arc<dyn HubCallerClients>`, and `Arc<dyn GroupManager>`.
- **Routing scopes:** Demonstrates `typed.caller()`, `typed.others_in_group(...)`, and
  `ChatClientProxy::from_client_proxy(clients.all_except(...))`.

### Expected companion client output

```text
connecting 3 chat clients to http://localhost:<port>/hubs/chat
[alice] RoomNotice: Welcome to #rust-room, Alice (Rust)! (2 member(s) online)
[bob] UserJoined: joined:#rust-room:Alice (Rust)
[bob] ReceiveMessage: msg:#rust-room:Alice (Rust):Hello from #[hub] + #[hub_client]!
[bob] SystemAnnouncement: sys:Maintenance window in 10 minutes
01-macro-chat-server live verification PASSED!
```

---

## 02 — Macro-Free Stock Ticker

- **Path:** [`examples/server/02-builder-stock-ticker/`](../../examples/server/02-builder-stock-ticker/README.md)
- **Reference docs:** [Hubs and dispatch](../server/02-hubs-and-dispatch.md),
  [Streaming and client results](../server/04-streaming-and-client-results.md)

### Run

```bash
cd examples/server/02-builder-stock-ticker
aspire run
```

### Aspire Dashboard resources

- `ticker-server-build` / `ticker-client-build` — Builds the macro-free server and MessagePack-enabled client.
- `builder-stock-ticker-server` — Pure SignalR backend serving JSON metadata at `GET /`, `GET /health`, and `/hubs/ticker` over both JSON and MessagePack protocols.
- `builder-stock-ticker-client` — Connects simultaneous JSON and MessagePack Rust subscribers, verifies `StreamQuotes` + `CancelInvocation`, and hosts the Live Market Stock Ticker UI at its Aspire HTTP URL (`CLIENT_PORT`).

### Interactive Client UI (`builder-stock-ticker-client`)

Click the **`builder-stock-ticker-client`** HTTP endpoint in the Aspire Dashboard to open the **Live Market Stock Ticker UI**:

- **Live price cards & SVG sparklines:** Watch `AAPL`, `MSFT`, `NVDA`, and `BTC` stream live from the out-of-band `HubContext` background publisher via Rust `dxn-signalr-client` + SSE.
- **JSON vs MessagePack toggle:** Switch the live Rust client between JSON and MessagePack in the header bar and compare JSON vs MessagePack frame sizes from `GetStats`.
- **Start / Cancel `ServerStream`:** Start `StreamQuotes` for any ticker and click **Cancel Stream** to drop the Rust `ManualStream`, send `CancelInvocation`, and see `Canceled Streams` increment on the server.
- **Manual market shock:** Click **+5% Surge**, **-5% Flash Drop**, or **Apply Custom %** (`TriggerMarketShock`) to push an immediate shock across all JSON & MessagePack clients.

### Feature breakdown

- **Zero proc-macro server:** Depends on `dxn-signalr-server` with `default-features = false` and
  `features = ["messagepack"]`, registering `GetQuote`, `TriggerMarketShock`, `GetStats`, and
  `StreamQuotes` purely via `HubBuilder`.
- **Server-to-client streaming & `CancelInvocation`:** `StreamQuotes` returns a `LiveQuoteStream`
  (`ServerStream`) spawned via `dispatch_action_owned`. Dropping the Rust client's `ManualStream`
  transmits `CancelInvocation`, the dispatcher drops `LiveQuoteStream` immediately, and `GetStats`
  verifies `canceledStreams >= 1`.
- **`SerializedHubMessage` & out-of-band `HubContext`:** A background Tokio task broadcasts
  `"MarketTick"` every 200 ms via `HubContext::clients().all()`. `DefaultHubLifetimeManager` uses
  `SerializedHubMessage` so each broadcast is serialized once for JSON and once for MessagePack
  across all recipients.

---

## 03 — Upload Streaming & Client Results

- **Path:** [`examples/server/03-upload-and-client-results/`](../../examples/server/03-upload-and-client-results/README.md)
- **Reference docs:** [Streaming and client results](../server/04-streaming-and-client-results.md)

### Run

```bash
cd examples/server/03-upload-and-client-results
aspire run
```

### Aspire Dashboard resources

- `telemetry-server-build` / `telemetry-client-build`
- `upload-and-client-results-server` — Pure SignalR backend serving JSON metadata at `GET /`, `GET /health`, and `/hubs/telemetry`.
- `upload-and-client-results-client` — Runs upload & RPC verification, keeps autonomous worker **`edge-worker-01`** online, and hosts the Upload Stream & Worker Approval Console at its Aspire HTTP URL (`CLIENT_PORT`) backed by interactive Rust worker **`console-worker-rust`**.

### Interactive Client UI (`upload-and-client-results-client`)

Click the **`upload-and-client-results-client`** HTTP endpoint in the Aspire Dashboard to open the **Live Upload Stream & Worker Approval Console**:

- **Telemetry & Chunked File Uploads:** Trigger real Rust `dxn-signalr-client` upload streams (`IngestReadings` and `UploadChunks`) with live SSE progress bars and returned `IngestReport` / `UploadSummary`.
- **Server-to-Client RPCs (`ConfirmBatch` & `HealthCheck`):** Target **`console-worker-rust`** to trigger an interactive **Approve Batch / Reject Batch** banner that completes `ctx.complete(WorkerAck)` in Rust, or target **`edge-worker-01`** for an autonomous Rust worker reply.

### Feature breakdown

- **Race-free upload stream registration:** `UploadAndRpcHubHandler` dispatches upload invocations
  (`ServerAction::InvokeHub { stream_ids, .. }`) through `HubDispatcher::dispatch_action_owned`,
  which registers every `stream_id` synchronously in `StreamTracker` before spawning the hub task.
  Coalesced `StreamItem` frames never race ahead of task startup.
- **Pure and mixed upload signatures:** `IngestReadings(samples: ClientStreamReceiver)` aggregates
  `TelemetrySample` items into `IngestReport`; `UploadChunks(file_name: String, chunks: ClientStreamReceiver)`
  combines a positional argument with an upload stream.
- **Server-to-client RPC (`SingleClientProxy::invoke_core`):** `DispatchWorkWithConfirmation` invokes
  `"ConfirmBatch"` on `clients.caller()` and decodes the client's `WorkerAck`; `ProbeWorkerHealth`
  invokes `"HealthCheck"` through `HubContext::clients().client(connection_id)`.

---

## 04 — Hub Filters & Audit Middleware

- **Path:** [`examples/server/04-filters-and-audit-middleware/`](../../examples/server/04-filters-and-audit-middleware/README.md)
- **Reference docs:** [Filters and authorization](../server/05-filters-and-authorization.md)

### Run

```bash
cd examples/server/04-filters-and-audit-middleware
aspire run
```

### Aspire Dashboard resources

- `filters-server-build` / `filters-client-build`
- `filters-audit-server` — Pure SignalR backend serving JSON metadata at `GET /`, `GET /health`, and `/hubs/orders` with the 3-stage `HubFilter` pipeline.
- `filters-audit-client` — Verifies normalization, validation, rate-limit, and error-masking rules, runs a periodic background peer, and hosts the Filter Pipeline & Rate-Limit Playground at its Aspire HTTP URL (`CLIENT_PORT`) powered by a dedicated interactive Rust `dxn-signalr-client` connection.

### Interactive Client UI (`filters-audit-client`)

Click the **`filters-audit-client`** HTTP endpoint in the Aspire Dashboard to open the **Interactive Filter Pipeline & Rate-Limit Playground**:

- **Live 3-Stage Pipeline Indicator:** Watch `AuditLoggingFilter`, `ValidationAndRateLimitFilter`, `ArgumentNormalizationFilter`, and `OrderHub` highlight pass, transform, or short-circuit states on each Rust client call.
- **Normalization & Rate-Limit Controls:** Click **Send Messy Input** to see whitespace trimming & uppercasing, **Send Burst (5x — Trigger Rate Limit)** to trigger `HubException` after 3 calls in 2 seconds, **Send Invalid Input**, or **Trigger Internal Error (Masked)**.
- **Live Audit Trail:** Inspect real-time `AuditLoggingFilter` events received by the Rust client and pushed to the browser over SSE.

### Feature breakdown

Filters execute in registration order (outermost to innermost):

1. **`AuditLoggingFilter`** — Overrides `on_connected`, `on_disconnected`, and `invoke_method`,
   resolving the shared `AuditLog` from `ServiceProvider` and recording microsecond timings and
   outcomes.
2. **`ValidationAndRateLimitFilter`** — Rejects blank symbols, non-positive quantities, and >3
   `SubmitOrder` calls per 2-second sliding window per connection by returning
   `Err(ServerError::Hub(HubException::new(...)))` before the hub executes.
3. **`ArgumentNormalizationFilter`** — Mutates `HubInvocationContext::hub_method_arguments` in place
   to trim whitespace and uppercase ticker symbols before `OrderHub::submit_order` runs.

With `enable_detailed_errors = Some(false)`, `TriggerInternalError` masks internal server details
while filter-raised `HubException` messages pass through verbatim.

---

## 05 — Enterprise Auth, Policies & Token Refresh

- **Path:** [`examples/server/05-auth-jwt-and-refresh/`](../../examples/server/05-auth-jwt-and-refresh/README.md)
- **Reference docs:** [Filters and authorization](../server/05-filters-and-authorization.md)

### Run

```bash
cd examples/server/05-auth-jwt-and-refresh
aspire run
```

### Aspire Dashboard resources

- `auth-server-build` / `auth-client-build`
- `auth-jwt-refresh-server` — Pure SignalR backend serving JSON metadata at `GET /`, `GET /health`, `POST /auth/token` (demo HS256 JWT issuer), and `/hubs/enterprise` (including `/negotiate` and `/refresh`).
- `auth-jwt-refresh-client` — Verifies anonymous, `User`, and refreshed `Admin` sessions, keeps background Rust peers `alice` and `bob` connected, and hosts the JWT Auth & Live Elevation Console at its Aspire HTTP URL (`CLIENT_PORT`) powered by Rust `dxn-signalr-client`.

### Interactive Client UI (`auth-jwt-refresh-client`)

Click the **`auth-jwt-refresh-client`** HTTP endpoint in the Aspire Dashboard to open the **Interactive JWT Auth & `POST /refresh` Elevation Console**:

- **Mint JWT & Connect:** Connect the Rust client anonymously or mint Reader (`User`) / `Admin` HS256 JWTs and inspect the captured `X-SignalR-Connection-Token` and expiration countdown.
- **Test Policies & Elevate Live:** Try `PublicStatus` (`#[allow_anonymous]`), `WhoAmI` (`#[authorize]`), and `BroadcastAdminAlert` (`#[authorize("Admin")]` — denied as Reader), then click **Elevate to Admin via `POST /refresh`** WITHOUT disconnecting the live Rust WebSocket and immediately invoke `BroadcastAdminAlert` on the same connection.
- **Security Guards & User Pushes:** Test `400` (missing header) and `403` (cross-user JWT) refresh guards and send `NotifyUser` messages to `bob` to get a live targeted reply from the Rust peer.

### Feature breakdown

- **ClaimsPrincipal binding:** Axum middleware validates Bearer HS256 JWTs (header or
  `?access_token=`) and attaches `RequestPrincipalExtension(ClaimsPrincipal)` with
  `CLAIM_NAME_IDENTIFIER`, `CLAIM_NAME`, `CLAIM_ROLE`, `token_gen`, and `.with_expiration(...)`.
- **Policy-based authorization:** `DefaultHubDispatcher::with_authorization` evaluates
  `#[allow_anonymous]` (`PublicStatus`), `#[authorize]` (`WhoAmI`, `NotifyUser`), and
  `#[authorize("Admin")]` (`BroadcastAdminAlert`).
- **Live `POST /refresh`:** Enabled via `transport_options.enable_authentication_refresh = true`.
  The client verifies:
  - Query-only `?id=` is rejected with `400 Bad Request` (`X-SignalR-Connection-Token` is required).
  - Refreshing with a different user's JWT is rejected with `403 Forbidden`.
  - Refreshing a live connection with a new `Admin` (`gen+1`) JWT passes
    `OnAuthenticationRefresh`, returns `200 OK` with `tokenLifetimeSeconds`, triggers
    `Hub::on_authentication_refreshed` (`"AuthRefreshed"` callback), and immediately authorizes
    `BroadcastAdminAlert` on the same live WebSocket!
- **User routing:** `NotifyUser` delivers `"UserNotification"` to Bob via `clients.user("bob")`.

---

## 06 — All Transports, Stateful Reconnect, rustls TLS & HTTP/2 (RFC 8441)

- **Path:** [`examples/server/06-all-transports-tls-h2/`](../../examples/server/06-all-transports-tls-h2/README.md)
- **Reference docs:** [Transports and Tokio host](../server/06-transports-and-tokio-host.md)

### Run

```bash
cd examples/server/06-all-transports-tls-h2
aspire run
```

### Aspire Dashboard resources

- `transports-server-build` / `transports-client-build`
- `all-transports-tls-h2-server` — Pure SignalR backend serving JSON metadata at `GET /`, `GET /api/info`, `GET /health`, and `/hubs/transport` on both dynamic HTTP (`PORT`) and dynamic HTTPS (`HTTPS_PORT`, with an ephemeral Aspire-generated dev CA + certificate written under `artifacts-temp/examples-tls/`).
- `all-transports-tls-h2-client` — Verifies all 5 transport/protocol configurations, runs a background TLS+HTTP/2 Stateful Reconnect monitor, and hosts the Multi-Transport & TLS/HTTP2 Workbench at its Aspire HTTP URL (`CLIENT_PORT`) powered by Rust `dxn-signalr-client`.

### Interactive Client UI (`all-transports-tls-h2-client`)

Click the **`all-transports-tls-h2-client`** HTTP endpoint in the Aspire Dashboard to open the **Interactive Multi-Transport & TLS/HTTP2 Workbench**:

- **Live Transport & TLS/H2 Switcher:** Switch the Rust `dxn-signalr-client` live between **WebSockets**, **Server-Sent Events (SSE)**, and **Long Polling**, toggle **HTTP/1.1** vs **HTTPS + HTTP/2 (TLS RFC 8441)** trusting the Aspire ephemeral dev CA, toggle **JSON vs MessagePack** and **Stateful Reconnect**, and verify negotiated transport/format via `InspectConnection`.
- **Echo, Latency, Counter & Broadcast:** Measure Rust round-trip latency, increment per-connection state (`IncrementCounter`), and broadcast messages across transports alongside the live Rust TLS/HTTP2 monitor.
- **TLS & HTTP/2 Endpoint Card:** View the active HTTP/1.1 and `https://` ALPN `h2` endpoints, ephemeral CA path, and live `HttpConnectionManager` metrics proxied from `GET /api/info`.

### Feature breakdown

- **All three transports:** Serves WebSockets (`HTTP/1.1 Upgrade` and `HTTP/2 Extended CONNECT`
  RFC 8441), Server-Sent Events (`Accept: text/event-stream` + `POST`), and Long Polling
  (`GET`/`POST`/`DELETE`) on `/hubs/transport`.
- **`rustls` TLS + ALPN:** Uses `dxn_signalr_server_tokio::axum::tls::build_tls_acceptor` with
  ALPN `["h2", "http/1.1"]`, serving HTTP/2 connections via
  `hyper::server::conn::http2::Builder::new(...).enable_connect_protocol()`.
- **Stateful Reconnect:** Sets `allow_stateful_reconnects = true` and wires `StatefulMessageBuffer`
  (`Sequence`/`Ack`) and per-connection state (`HubCallerContext::get_item`/`set_item`).
- **Graceful shutdown:** On `Ctrl+C`, stops both HTTP and HTTPS listeners, drains active
  connections via `HttpConnectionManager::close_connections()`, and logs final
  `ConnectionMetricsSnapshot` counters.

---

## Connecting external `.NET` and `@microsoft/signalr` clients

Because `dxn-signalr-server-tokio` implements the ASP.NET Core SignalR wire protocol verbatim, any
official SignalR client can connect directly to the backend server's dynamic URL shown in the Aspire
Dashboard (under the `*-server` resource's **Endpoints** column).

### Official `.NET` client (`Microsoft.AspNetCore.SignalR.Client`)

```csharp
using Microsoft.AspNetCore.SignalR.Client;

// Copy the dynamic backend server endpoint from the Aspire Dashboard (e.g. http://localhost:<port>/hubs/chat).
string hubUrl = Environment.GetEnvironmentVariable("SIGNALR_HUB_URL")
    ?? throw new InvalidOperationException("Set SIGNALR_HUB_URL to the Aspire endpoint.");

await using HubConnection connection = new HubConnectionBuilder()
    .WithUrl(hubUrl)
    .WithAutomaticReconnect()
    .Build();

connection.On<string, string, string>("ReceiveMessage", (room, user, text) =>
{
    Console.WriteLine($"[#{room}] {user}: {text}");
});

await connection.StartAsync();
await connection.InvokeAsync("JoinRoom", "rust-room", "DotNetUser");
await connection.InvokeAsync("SendToRoom", "rust-room", "DotNetUser", "Hello from .NET!");
```

### Official JavaScript / TypeScript client (`@microsoft/signalr`)

```ts
import * as signalR from "@microsoft/signalr";

// Use the dynamic backend server endpoint displayed in the Aspire Dashboard.
const hubUrl = process.env.SIGNALR_HUB_URL!;

const connection = new signalR.HubConnectionBuilder()
  .withUrl(hubUrl)
  .withAutomaticReconnect()
  .build();

connection.on("ReceiveMessage", (room: string, user: string, text: string) => {
  console.log(`[#${room}] ${user}: ${text}`);
});

await connection.start();
await connection.invoke("JoinRoom", "rust-room", "BrowserUser");
await connection.invoke("SendToRoom", "rust-room", "BrowserUser", "Hello from JS!");
```

For Example 02 (`02-builder-stock-ticker`), add `.AddMessagePackProtocol()` in `.NET` or
`.withHubProtocol(new MessagePackHubProtocol())` in TypeScript to interoperate over MessagePack
alongside JSON clients.
