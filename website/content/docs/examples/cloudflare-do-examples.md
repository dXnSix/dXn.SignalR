---
title: Cloudflare DO examples
description: Six interactive Aspire-orchestrated Rust Cloudflare Workers and SQLite Durable Objects examples powered by dxn-signalr-cloudflare.
group: Example Tracks
order: 40
---

Six full-stack Rust `worker` + SQLite Durable Object applications under `examples/cloudflare-do/` run locally under Aspire via `wrangler dev --local` (pure SignalR DO backend) paired with an interactive Rust `dxn-signalr-client` UI (`signalr-client-demo`) on its own clickable Aspire URL. AppHost automatically provisions `worker-build` under `artifacts-temp/tools/`.

## Matrix

| # | Directory | Focus |
|---|---|---|
| 01 | `01-single-do-chat` | Single-shard `SignalRHubDO` (`new_sqlite_classes`), WebSockets-only stateless `/negotiate`, `cid:`/`uid:` tags, zero-wake JSON ping auto-response + MessagePack ping fast path. |
| 02 | `02-room-sharded-collab` | `PathPartitionShardRouter` per-room DOs (`/hubs/rooms/{room}`), SQLite `signalr_groups` sub-channels, 16 KiB `ConnectionSnapshot` attachment + transparent `signalr_connection_items` SQLite spill lab. |
| 03 | `03-hibernating-presence-alarms` | Zero-wake edge JSON pings, single multiplexed DO Alarm (`signalr_timers`) driving handshake timeouts + orphan sweeps + custom `presence_sweep` timers, cold-start orphan reconciliation. |
| 04 | `04-multi-shard-coordinator-fanout` | `StickyPoolShardRouter` (3-shard pool) + `SignalRCoordinatorDO` SQLite directory + `MultiShardCloudflareLifetimeManager` + cross-shard `InvokeAsync` + external global `CloudflareHubContext` (`POST /admin/announce`). |
| 05 | `05-edge-jwt-and-hub-context-webhook` | Stateless Edge HS256 JWT validation (`JwtHs256Validator`), `X-SignalR-*` header sanitization, public `/__dispatch` `403`, external `POST /webhooks/order-event` push via `CloudflareHubContext::for_partition`. |
| 06 | `06-do-signalr-client-bridge` | `BridgeHubDO` acting as an outbound SignalR client (`dxn-signalr-protocol` + `worker::Fetch` + `worker::WebSocket::connect`) subscribing to an Aspire-managed Tokio server, caching quotes in DO SQLite, and fanning out to hibernating edge clients. |

## 01 — Single-DO chat (`01-single-do-chat`)

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

Click **`signalr-client-demo`** to switch live between JSON and MessagePack in Rust `dxn-signalr-client`, chat with live MessagePack peer `bob-msgpack`, inspect `cid:`/`uid:` tags via `WhoAmI`, and send a raw `{"type":6}\x1e` edge ping probe. See [Cloudflare getting started](../cloudflare/getting-started.md).

## 02 — Room-sharded collab (`02-room-sharded-collab`)

```bash
cd examples/cloudflare-do/02-room-sharded-collab
aspire run
```

Click **`signalr-client-demo`** to switch between isolated `design` and `engineering` Durable Objects, join SQLite `signalr_groups` channels, and use the **Spill Lab** to save 48 B inline vs 4 KiB / 18 KiB payloads and watch `InspectStorage` flip live to **Spilled to SQLite** before rehydrating intact via `LoadDraft`. See [Hibernation and storage](../cloudflare/hibernation-and-storage.md).

## 03 — Hibernating presence & alarms (`03-hibernating-presence-alarms`)

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms
aspire run
```

Click **`signalr-client-demo`** to inspect the DO `presence_members` roster, schedule custom `presence_sweep` timers into `signalr_timers`, watch `PresenceHubDO::alarm()` wake and transition idle members, and verify cold-start orphan reconciliation metrics.

## 04 — Multi-shard coordinator & global fan-out (`04-multi-shard-coordinator-fanout`)

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout
aspire run
```

Click **`signalr-client-demo`** to inspect `alice`, `bob`, and `carol` across `pool-0`/`pool-1`/`pool-2` in the live `SignalRCoordinatorDO` SQLite directory, invoke cross-shard `InvokeAsync` (`AskPeerClient` -> `ApproveQuestion`), and trigger global `POST /admin/announce` fan-out. See [Sharding and HubContext](../cloudflare/sharding-and-hub-context.md).

## 05 — Edge JWT & HubContext webhook (`05-edge-jwt-and-hub-context-webhook`)

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook
aspire run
```

Click **`signalr-client-demo`** to probe `POST /__dispatch` (`403`) and unauthenticated/expired `/negotiate` (`401`), mint HS256 JWTs, confirm spoofed `X-SignalR-User-Id` headers are stripped in `WhoAmI`, and fire `POST /webhooks/order-event` to deliver `CloudflareHubContext` alerts to authenticated users and merchant groups.

## 06 — DO outbound SignalR client bridge (`06-do-signalr-client-bridge`)

```bash
cd examples/cloudflare-do/06-do-signalr-client-bridge
aspire run
```

`BridgeHubDO` runs an outbound SignalR client (`dxn-signalr-protocol` over `worker::Fetch` + `worker::WebSocket::connect`) connected to an upstream Tokio `MarketFeedHub`, caches quotes in SQLite `bridge_events`, reconnects via multiplexed DO alarms, and broadcasts `EdgeQuote` to hibernating edge clients.

:::warning Outbound WebSocket hibernation tradeoff
Cloudflare Durable Objects hibernate only incoming WebSockets accepted via `state.accept_web_socket`. While an outgoing `worker::WebSocket::connect` stream stays open, the bridge DO remains awake and accrues duration billing. Share one bridge DO across many downstream viewers and close the outbound socket during idle periods while serving snapshots from SQLite.
:::

## Deploying an example to Cloudflare

```bash
cd examples/cloudflare-do/<nn-example-name>/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```

Next: [Cloudflare Actors examples](./cloudflare-actors-examples.md) or [Testing and deployment](../cloudflare/testing-and-deployment.md).
