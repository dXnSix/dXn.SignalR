# Runnable Examples (`examples/`)

This repository ships **22 complete, self-contained, Aspire-orchestrated example projects**
covering every layer of `dXn.SignalR`: native & browser clients (`dxn-signalr-client`), native
Tokio/Hyper/Axum hubs (`dxn-signalr-server` + `dxn-signalr-server-tokio`), standard Rust
Cloudflare Durable Objects (`dxn-signalr-cloudflare`), and Cloudflare Actors (`@cloudflare/actors`)
hybrid workflows.

Every example has its own `aspire.config.json`, `apphost/AppHost.csproj`, and `README.md` so you
can launch the entire stack (build step, server / Durable Object / Worker, companion driver
client, and live Aspire Dashboard logs/endpoints) with a single `aspire run` command — with zero
hardcoded ports.

## Prerequisites

| Requirement | Needed by | Notes |
|---|---|---|
| Rust `1.97.0` (`rust-toolchain.toml`) | All 22 examples | `cargo` builds Rust servers, clients, and WASM workers into the shared `artifacts-temp/examples-target/` cache. |
| .NET SDK `10.0.402` (`global.json`) + Aspire CLI `13.5.3` | All 22 examples | Install Aspire CLI once: `dotnet tool install --global Aspire.Cli --version 13.5.3`. |
| `wasm32-unknown-unknown` target | Client `06`, Cloudflare DO `01`–`06`, Cloudflare Actors `04` | `rustup target add wasm32-unknown-unknown`. `wasm-bindgen-cli` and `worker-build` are provisioned automatically under `artifacts-temp/tools/`. |
| Node 24 + `pnpm` | Cloudflare DO `01`–`06`, Cloudflare Actors `01`–`04` | Provides `wrangler dev --local` (via `tools-node/`) and TypeScript compilation for `@cloudflare/actors` workers. |

## How to run any example

```bash
cd examples/<category>/<example-name>
aspire run
```

Open the Aspire Dashboard URL printed in the terminal to inspect each resource's live logs,
dynamically allocated endpoints, health checks, and exit status. Press `Ctrl+C` to stop all
resources cleanly.

## Master catalog (22 examples)

### Client examples (`examples/client/`)

Detailed walkthroughs: [Client examples guide](01-client-examples.md) · Client docs: [Client guide](../client/README.md)

| # | Example | Features demonstrated |
|---|---|---|
| 01 | [`01-basic-chat-cli`](../../examples/client/01-basic-chat-cli/README.md) | Multi-user chat (`alice` + `bob`), `SignalRClient::connect_with`, `invoke_with_args`, `send_with_args`, `register` / `register_typed` + `CallbackHandler::unregister`, `ErrorKind::Hub` (`HubException`), graceful `stop`/`disconnect`. |
| 02 | [`02-messagepack-telemetry`](../../examples/client/02-messagepack-telemetry/README.md) | Binary MessagePack (`features = ["messagepack"]`, `with_messagepack_protocol()`), PascalCase & camelCase Serde DTOs, batch RPC (`IngestBatch`), fire-and-forget `PushSample`, live push alerts. |
| 03 | [`03-streaming-and-uploads`](../../examples/client/03-streaming-and-uploads/README.md) | Server-to-client `enumerate_with_args::<PriceTick>` with early `ManualStream` drop (`CancelInvocation`), bounded `mpsc` client-to-server upload streaming (`ArgumentConfiguration::stream`), bidirectional `ClientResult` (`ApproveOrder`). |
| 04 | [`04-resilient-stateful-reconnect`](../../examples/client/04-resilient-stateful-reconnect/README.md) | `StatefulReconnectConfig` + `DefaultRetryPolicy` + `pause()`/`resume()` and abrupt TCP drop transparent replay (zero message loss, preserved `connection_id()`), plus custom `ReconnectionPolicy` and `on_reconnecting`/`on_reconnected`/`on_closed` hooks. |
| 05 | [`05-auth-tls-and-headers`](../../examples/client/05-auth-tls-and-headers/README.md) | Ephemeral ECDSA P-256 CA + `localhost` TLS cert, `tls-webpki-roots` + `with_additional_root_certificates_pem`, dynamic `with_access_token_factory`, `with_header`/`with_request_hook`/`with_invocation_headers`, `skip_negotiation()` direct `wss://`, and 401 `ErrorKind::Authentication`. |
| 06 | [`06-browser-wasm-dashboard`](../../examples/client/06-browser-wasm-dashboard/README.md) | Browser WebAssembly (`wasm32-unknown-unknown`, `cdylib`, zero Tokio), live JSON & MessagePack protocol toggle, DOM rendering via `web-sys`, CORS-enabled companion Axum hub, auto-provisioned `wasm-bindgen-cli`. |

### Tokio Server examples (`examples/server/`)

Detailed walkthroughs: [Server examples guide](02-server-examples.md) · Server docs: [Server guide](../server/README.md)

| # | Example | Features demonstrated |
|---|---|---|
| 01 | [`01-macro-chat-server`](../../examples/server/01-macro-chat-server/README.md) | `#[hub]`, `#[hub_method("...")]`, `#[hub_client]` strongly-typed `TypedHubCallerClients`, `SignalRRouterExt::map_hub`, groups (`add_to_group`/`remove_from_group`), `caller`/`others_in_group`/`all_except`, 3-client live driver. |
| 02 | [`02-builder-stock-ticker`](../../examples/server/02-builder-stock-ticker/README.md) | Macro-free `HubBuilder` (`default-features = false`), `ServerStream` + `CancelInvocation`, simultaneous JSON & MessagePack clients, `SerializedHubMessage` broadcast deduplication, out-of-band `HubContext` background price publisher. |
| 03 | [`03-upload-and-client-results`](../../examples/server/03-upload-and-client-results/README.md) | Telemetry & file-chunk client upload streaming (`ClientStreamReceiver`) with race-free `dispatch_action_owned` registration, plus server-initiated `SingleClientProxy::invoke_core` (`ConfirmBatch`) & `HubContext::clients().client(...)` (`HealthCheck`). |
| 04 | [`04-filters-and-audit-middleware`](../../examples/server/04-filters-and-audit-middleware/README.md) | Composed 3-stage `HubFilter` chain (`AuditLoggingFilter` across `on_connected`/`invoke_method`/`on_disconnected`, `ValidationAndRateLimitFilter` short-circuiting with `HubException`, `ArgumentNormalizationFilter` mutating arguments) + error masking. |
| 05 | [`05-auth-jwt-and-refresh`](../../examples/server/05-auth-jwt-and-refresh/README.md) | HS256 Bearer JWT verification, `RequestPrincipalExtension(ClaimsPrincipal)`, `AuthorizePolicy` (`#[authorize]`, `#[authorize("Admin")]`, `#[allow_anonymous]`), `POST /refresh` (`enable_authentication_refresh`, `Hub::on_authentication_refreshed`, `400`/`403` checks), `Clients.User(...)`. |
| 06 | [`06-all-transports-tls-h2`](../../examples/server/06-all-transports-tls-h2/README.md) | WebSockets (HTTP/1.1 Upgrade + HTTP/2 Extended `CONNECT` RFC 8441), Server-Sent Events (SSE), Long Polling (`GET`/`POST`/`DELETE`), Stateful Reconnect (`allow_stateful_reconnects`), `rustls` TLS (`--features tls` with Aspire dev CA/cert), graceful shutdown. |

### Standard Cloudflare Durable Objects examples (`examples/cloudflare-do/`)

Detailed walkthroughs: [Cloudflare DO examples guide](03-cloudflare-do-examples.md) · Cloudflare docs: [Cloudflare DO guide](../cloudflare/README.md)

| # | Example | Features demonstrated |
|---|---|---|
| 01 | [`01-single-do-chat`](../../examples/cloudflare-do/01-single-do-chat/README.md) | Single-shard `SignalRHubDO` (`new_sqlite_classes`), WebSockets-only stateless `/negotiate`, immutable `cid:`/`uid:` tags, zero-wake edge JSON ping auto-response + MessagePack `[0x02, 0x91, 0x06]` fast-path, live JSON + MessagePack client. |
| 02 | [`02-room-sharded-collab`](../../examples/cloudflare-do/02-room-sharded-collab/README.md) | `PathPartitionShardRouter` isolated per-room DOs (`/hubs/rooms/{room}`), SQLite `signalr_groups` sub-channels, and 16 KiB `ConnectionSnapshot` attachment with transparent SQLite `signalr_connection_items` spill. |
| 03 | [`03-hibernating-presence-alarms`](../../examples/cloudflare-do/03-hibernating-presence-alarms/README.md) | Zero-wake edge JSON ping auto-response (`{"type":6}\x1e`), single multiplexed DO Alarm (`signalr_timers`) driving handshake timeouts + orphan sweeps + custom `presence_sweep` timers, cold-start orphan SQLite reconciliation. |
| 04 | [`04-multi-shard-coordinator-fanout`](../../examples/cloudflare-do/04-multi-shard-coordinator-fanout/README.md) | `StickyPoolShardRouter` (3-shard pool) + `SignalRCoordinatorDO` SQLite directory + `MultiShardCloudflareLifetimeManager` + cross-shard `InvokeAsync` client results + external global `CloudflareHubContext` (`POST /admin/announce`). |
| 05 | [`05-edge-jwt-and-hub-context-webhook`](../../examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/README.md) | Stateless Edge HS256 JWT validation (`JwtHs256Validator`), `X-SignalR-*` anti-spoofing header stripping, 0-DO-wake `/negotiate`, public `/__dispatch` `403`, and external `POST /webhooks/order-event` push via `CloudflareHubContext::for_partition`. |
| 06 | [`06-do-signalr-client-bridge`](../../examples/cloudflare-do/06-do-signalr-client-bridge/README.md) | `BridgeHubDO` acting as an outbound SignalR client (`dxn-signalr-protocol` + `worker::Fetch` + `worker::WebSocket::connect`) subscribing to an Aspire-managed upstream Tokio server, caching events in SQLite, re-broadcasting to hibernating edge clients, and Alarm-driven reconnects. |

### Cloudflare Actors (`@cloudflare/actors`) examples (`examples/cloudflare-actors/`)

Detailed walkthroughs: [Cloudflare Actors examples guide](04-cloudflare-actors-examples.md) · Cloudflare docs: [Cloudflare DO guide](../cloudflare/README.md)

| # | Example | Features demonstrated |
|---|---|---|
| 01 | [`01-actor-chat-hub`](../../examples/cloudflare-actors/01-actor-chat-hub/README.md) | `ChatHubActor` using `@cloudflare/actors` (`Actor`, `handler`, `@Persist`, SQLite migrations, WebSocket hibernation + edge JSON ping auto-response, SignalR JSON v1) driven by dual live `dxn-signalr-client` connections. |
| 02 | [`02-actor-scheduled-alerts-alarms`](../../examples/cloudflare-actors/02-actor-scheduled-alerts-alarms/README.md) | `AlertSchedulerActor` showcasing `this.alarms.schedule` (delayed seconds, `Date` timestamp, 5-field cron), `getSchedules`/`cancelSchedule`, and SQLite migrations pushing live SignalR alerts. |
| 03 | [`03-actor-rpc-multi-room-fanout`](../../examples/cloudflare-actors/03-actor-rpc-multi-room-fanout/README.md) | `RoomActor` + `DirectoryActor` using `Actor.get(id)` inter-actor RPC presence, parallel cross-room announcement fan-out, and direct peer room whispers across live `dxn-signalr-client` rooms. |
| 04 | [`04-actor-bridge-to-rust-signalr-do`](../../examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do/README.md) | Hybrid TypeScript `@cloudflare/actors` `OrderWorkflowActor` (`@Persist`, delayed alarm, `tryN`/`isErrorRetryable`) bridged to a Rust `dxn-signalr-cloudflare` `SignalRHubDO` (JSON + MessagePack, public `/__dispatch` `403`, authenticated internal dispatch). |

## Related documentation

- [Documentation index](../README.md)
- [Architecture](../architecture.md) and [Testing and CI](../testing.md)
- [Client documentation](../client/README.md)
- [Server documentation](../server/README.md)
- [Cloudflare Durable Objects documentation](../cloudflare/README.md)
