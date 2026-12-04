# dXn.SignalR Runnable Examples

This directory contains **22 standalone, Aspire-orchestrated example projects** demonstrating
practical production usage of `dXn.SignalR` across four categories:

| Category | Directory | Count | Walkthrough guide |
|---|---|---|---|
| **Client** (`dxn-signalr-client`) | `examples/client/` | 6 | [Client examples guide](../docs/examples/01-client-examples.md) |
| **Tokio Server** (`dxn-signalr-server` + `dxn-signalr-server-tokio`) | `examples/server/` | 6 | [Server examples guide](../docs/examples/02-server-examples.md) |
| **Standard Cloudflare Durable Objects** (`dxn-signalr-cloudflare`) | `examples/cloudflare-do/` | 6 | [Cloudflare DO examples guide](../docs/examples/03-cloudflare-do-examples.md) |
| **Cloudflare Actors** (`@cloudflare/actors` + hybrid Rust DO) | `examples/cloudflare-actors/` | 4 | [Cloudflare Actors examples guide](../docs/examples/04-cloudflare-actors-examples.md) |

See the [Examples catalog](../docs/examples/README.md) for the complete 22-project feature matrix
and prerequisites.

## Quick start

Every example includes an `aspire.config.json` and `apphost/AppHost.csproj` that automatically
builds the example crates, provisions local tools (`wasm-bindgen-cli` / `worker-build` under
`artifacts-temp/tools/`), allocates dynamic ports, starts the server/Worker, and runs the live
driver client:

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

## Directory layout

### Client (`examples/client/`)

- [`01-basic-chat-cli`](client/01-basic-chat-cli/README.md) — Multi-user chat CLI (`connect_with`, `invoke_with_args`, `send_with_args`, `register`/`unregister`, `HubException`).
- [`02-messagepack-telemetry`](client/02-messagepack-telemetry/README.md) — Binary MessagePack telemetry (`with_messagepack_protocol()`, PascalCase/camelCase DTOs, batch RPC).
- [`03-streaming-and-uploads`](client/03-streaming-and-uploads/README.md) — Server streams (`enumerate`), early cancellation, client upload streams, and `ClientResult` callbacks.
- [`04-resilient-stateful-reconnect`](client/04-resilient-stateful-reconnect/README.md) — Stateful reconnect replay, `pause()`/`resume()`, custom `ReconnectionPolicy`, and lifecycle hooks.
- [`05-auth-tls-and-headers`](client/05-auth-tls-and-headers/README.md) — Ephemeral CA TLS, `with_access_token_factory`, custom headers/hooks, `skip_negotiation()` direct `wss://`.
- [`06-browser-wasm-dashboard`](client/06-browser-wasm-dashboard/README.md) — Browser WebAssembly (`wasm32-unknown-unknown`, `cdylib`) live JSON/MessagePack DOM dashboard.

### Tokio Server (`examples/server/`)

- [`01-macro-chat-server`](server/01-macro-chat-server/README.md) — `#[hub]`, `#[hub_method]`, `#[hub_client]` strongly-typed proxies, groups, and Axum `map_hub`.
- [`02-builder-stock-ticker`](server/02-builder-stock-ticker/README.md) — Macro-free `HubBuilder`, `ServerStream`, simultaneous JSON & MessagePack, out-of-band `HubContext`.
- [`03-upload-and-client-results`](server/03-upload-and-client-results/README.md) — Upload streams (`ClientStreamReceiver` + `dispatch_action_owned`) and server-to-client `invoke_core`.
- [`04-filters-and-audit-middleware`](server/04-filters-and-audit-middleware/README.md) — Composed 3-stage `HubFilter` middleware chain (audit, validation/rate-limit, arg normalization).
- [`05-auth-jwt-and-refresh`](server/05-auth-jwt-and-refresh/README.md) — HS256 JWT auth, `AuthorizePolicy` (`#[authorize]`), `POST /refresh`, and `Clients.User(...)`.
- [`06-all-transports-tls-h2`](server/06-all-transports-tls-h2/README.md) — WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling, Stateful Reconnect, and `rustls` TLS.

### Standard Cloudflare Durable Objects (`examples/cloudflare-do/`)

- [`01-single-do-chat`](cloudflare-do/01-single-do-chat/README.md) — Single-shard `SignalRHubDO`, stateless `/negotiate`, immutable tags, JSON auto-response + MessagePack ping fast path.
- [`02-room-sharded-collab`](cloudflare-do/02-room-sharded-collab/README.md) — `PathPartitionShardRouter`, SQLite `signalr_groups`, 16 KiB attachment with SQLite `signalr_connection_items` spill.
- [`03-hibernating-presence-alarms`](cloudflare-do/03-hibernating-presence-alarms/README.md) — Zero-wake JSON pings, multiplexed DO Alarm (`signalr_timers`), and cold-start orphan reconciliation.
- [`04-multi-shard-coordinator-fanout`](cloudflare-do/04-multi-shard-coordinator-fanout/README.md) — `StickyPoolShardRouter`, `SignalRCoordinatorDO`, cross-shard `InvokeAsync`, global `CloudflareHubContext`.
- [`05-edge-jwt-and-hub-context-webhook`](cloudflare-do/05-edge-jwt-and-hub-context-webhook/README.md) — Edge HS256 JWT validation, `X-SignalR-*` sanitization, `/__dispatch` `403`, webhook push.
- [`06-do-signalr-client-bridge`](cloudflare-do/06-do-signalr-client-bridge/README.md) — `BridgeHubDO` acting as an outbound SignalR client to an upstream Tokio hub with SQLite caching and fan-out.

### Cloudflare Actors (`examples/cloudflare-actors/`)

- [`01-actor-chat-hub`](cloudflare-actors/01-actor-chat-hub/README.md) — `@cloudflare/actors` `ChatHubActor` (`@Persist`, SQLite migrations, WebSocket hibernation, SignalR JSON v1).
- [`02-actor-scheduled-alerts-alarms`](cloudflare-actors/02-actor-scheduled-alerts-alarms/README.md) — `AlertSchedulerActor` with delayed, `Date`, and 5-field cron alarms broadcasting over SignalR.
- [`03-actor-rpc-multi-room-fanout`](cloudflare-actors/03-actor-rpc-multi-room-fanout/README.md) — `RoomActor` + `DirectoryActor` using `Actor.get(id)` inter-actor RPC presence and cross-room fan-out.
- [`04-actor-bridge-to-rust-signalr-do`](cloudflare-actors/04-actor-bridge-to-rust-signalr-do/README.md) — Hybrid TypeScript `@cloudflare/actors` workflow bridged to a Rust `dxn-signalr-cloudflare` `SignalRHubDO`.
