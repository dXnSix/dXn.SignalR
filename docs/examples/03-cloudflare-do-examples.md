# Standard Cloudflare Durable Objects Examples

Six complete, runnable, Aspire-orchestrated Rust `worker` + SQLite Durable Object projects under
`examples/cloudflare-do/` that demonstrate `dxn-signalr-cloudflare` from a minimal single-shard
chat hub all the way to global multi-shard fan-out, edge JWT security, and an outbound SignalR
client running inside a Durable Object.

For architecture deep dives, see the [Cloudflare Workers & Durable Objects guide](../cloudflare/README.md).

## Examples at a glance

| # | Example | Focus | Path |
|---|---|---|---|
| 01 | **Single-DO Chat** | Minimal `SignalRHubDO`, WebSockets-only `/negotiate`, immutable `cid:`/`uid:` tags, edge JSON ping auto-response + MessagePack fast-path | [01-single-do-chat](../../examples/cloudflare-do/01-single-do-chat/README.md) |
| 02 | **Room-Sharded Collab** | `PathPartitionShardRouter` isolated DO per room, SQLite `signalr_groups`, 16 KiB `ConnectionSnapshot` attachment + automatic SQLite `signalr_connection_items` spill | [02-room-sharded-collab](../../examples/cloudflare-do/02-room-sharded-collab/README.md) |
| 03 | **Hibernating Presence & Alarms** | Zero-wake edge JSON pings (`{"type":6}\x1e`), single multiplexed DO Alarm (`signalr_timers`), idle presence sweeps, cold-start orphan SQLite reconciliation | [03-hibernating-presence-alarms](../../examples/cloudflare-do/03-hibernating-presence-alarms/README.md) |
| 04 | **Multi-Shard Coordinator Fan-Out** | `StickyPoolShardRouter`, `SignalRCoordinatorDO` SQLite shard directory, `MultiShardCloudflareLifetimeManager`, cross-shard `InvokeAsync`, global `CloudflareHubContext` | [04-multi-shard-coordinator-fanout](../../examples/cloudflare-do/04-multi-shard-coordinator-fanout/README.md) |
| 05 | **Edge JWT & HubContext Webhook** | Stateless Edge HS256 JWT validation, `X-SignalR-*` anti-spoofing header stripping, 0-DO-wake `/negotiate`, `/__dispatch` `403`, external webhook push via `CloudflareHubContext` | [05-edge-jwt-and-hub-context-webhook](../../examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/README.md) |
| 06 | **DO Outbound SignalR Client Bridge** | Durable Object acting as an outbound SignalR client (`dxn-signalr-protocol` + `worker::WebSocket::connect`) to a Tokio server, caching in SQLite, re-broadcasting to edge clients | [06-do-signalr-client-bridge](../../examples/cloudflare-do/06-do-signalr-client-bridge/README.md) |

## Prerequisites

Install these toolchains once before running any example:

```bash
# 1. Rust toolchain + WebAssembly target for Cloudflare Workers
rustup target add wasm32-unknown-unknown

# 2. .NET 10 SDK and the Aspire CLI (for one-command local orchestration)
dotnet tool install -g Aspire.Cli

# 3. Node.js 22+ and pnpm (used by tools-node/ for local wrangler / workerd)
pnpm --dir tools-node install --frozen-lockfile
```

> **Automatic toolchain provisioning:** Every example's Aspire AppHost automatically provisions
> `worker-build 0.9.0` under `artifacts-temp/tools/worker-build/0.9.0` if it is not already
> installed, installs `tools-node/` dependencies if `wrangler` is missing, compiles the Worker WASM
> bundle ahead of time (`worker-build --release`), starts `wrangler dev --local` on a dynamically
> allocated port (never hardcoded), waits for `GET /health`, and launches the companion
> `dxn-signalr-client` live demo driver.

## Running any example with Aspire

Each project is self-contained with its own `aspire.config.json`, `apphost/AppHost.csproj`,
`worker/`, and `client/` (plus `upstream-server/` in Example 06):

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

Or on Windows PowerShell:

```powershell
Set-Location examples/cloudflare-do/01-single-do-chat
aspire run
```

Open the Aspire Dashboard URL printed in the terminal to inspect live resources, endpoints, and
structured console logs:

```text
Resources in Aspire Dashboard (Examples 01–05):
├── worker-build-cli       (verifies or installs worker-build 0.9.0 into artifacts-temp/tools/)
├── worker-build           (runs `worker-build --release` -> worker/build/worker/shim.mjs)
├── cf-<example-name>      (runs `wrangler dev --local` on dynamic port; health check GET /health)
├── client-build           (builds the companion Rust `dxn-signalr-client` binary)
└── signalr-client-demo    (waits for worker health, connects via SIGNALR_URL, runs live checks)

Additional resource in Example 06:
├── upstream-server-build  (builds the native Tokio `dxn-signalr-server-tokio` hub)
└── upstream-signalr-server (serves `/hubs/market` on dynamic PORT; health check GET /health)
```

---

## Detailed walkthroughs

### 01 — Single-DO Chat (`01-single-do-chat`)

**Path:** [examples/cloudflare-do/01-single-do-chat](../../examples/cloudflare-do/01-single-do-chat/README.md)

A minimal, production-ready single-shard `SignalRHubDO`:

- **Stateless Edge Worker (`EdgeWorkerRouter`):** Handles CORS preflight and
  `POST /hubs/chat/negotiate` with HMAC-SHA256–signed `connectionToken` without waking the Durable
  Object. Advertises `WebSockets` only (never SSE or Long Polling) so connections can hibernate.
- **SQLite DO migrations (`wrangler.toml`):** Declares `new_sqlite_classes = ["SignalRHubDO"]` so
  `SignalRHubDoCore` initializes `signalr_groups`, `signalr_connection_items`, and `signalr_timers`.
- **Immutable WebSocket tags:** Uses `build_immutable_tags(&meta.connection_id, meta.user_id)` so
  sockets carry only `cid:<id>` (and optional `uid:<id>`).
- **Zero-wake pings & mixed protocols:** `SignalRHubDoCore` registers Cloudflare's edge JSON ping
  auto-response (`{"type":6}\x1e`) automatically and handles MessagePack `[0x02, 0x91, 0x06]` pings
  via a zero-allocation fast-path.
- **What the live client proves:** Connects Client A over JSON and Client B over MessagePack to the
  same DO shard, verifies `OnConnected` greetings, `WhoAmI`, `Echo`, and bidirectional cross-protocol
  broadcasting (`SendMessage` -> `ReceiveMessage`).

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

---

### 02 — Room-Sharded Collaborative Workspace (`02-room-sharded-collab`)

**Path:** [examples/cloudflare-do/02-room-sharded-collab](../../examples/cloudflare-do/02-room-sharded-collab/README.md)

Demonstrates natural tenant/room partitioning without a global coordinator, plus attachment spill:

- **Per-room DO isolation (`PathPartitionShardRouter`):** Routes `/hubs/rooms/design` to DO instance
  `"design"` and `/hubs/rooms/engineering` to DO instance `"engineering"`. Each room gets its own
  SQLite database and independent throughput.
- **SQLite sub-channels (`signalr_groups`):** Clients inside a room join/leave channels
  (`whiteboard`, etc.) stored in SQLite rather than WebSocket tags, surviving DO hibernation cleanly.
- **16 KiB `ConnectionSnapshot` attachment + transparent SQLite spill:** Cloudflare caps WebSocket
  attachments at 16 KiB. `RoomHubDO` configures `CloudflareHubOptions::attachment_spill_threshold_bytes`
  (set to 2 KiB for demonstration) so small `HubCallerContext.Items` remain inline in the attachment
  while larger payloads transparently spill into SQLite `signalr_connection_items` and rehydrate on
  subsequent turns.
- **What the live client proves:** Connects Alice & Bob to `design` and Carol to `engineering`,
  verifies `design` traffic never leaks into `engineering`, saves an inline sticky note (0 SQLite
  spill rows), then saves a 4 KiB draft (`InspectStorage` reports the key spilled into SQLite) and
  rehydrates it intact via `LoadDraft`.

```bash
cd examples/cloudflare-do/02-room-sharded-collab
aspire run
```

---

### 03 — Hibernating Presence & Multiplexed Alarms (`03-hibernating-presence-alarms`)

**Path:** [examples/cloudflare-do/03-hibernating-presence-alarms](../../examples/cloudflare-do/03-hibernating-presence-alarms/README.md)

Cost-optimized hibernation architecture using zero-wake pings and Cloudflare's single DO alarm slot:

- **Zero-wake edge JSON pings:** `SignalRHubDoCore` configures `setWebSocketAutoResponse` for
  `{"type":6}\x1e`. The live client configures `with_keep_alive_interval(Duration::from_secs(1))` so
  real pings flow while idle without waking the DO.
- **Multiplexed single DO Alarm (`signalr_timers`):** Cloudflare provides one alarm per DO instance.
  `MultiplexedAlarmScheduler` multiplexes SignalR handshake timeouts (`5s`), periodic orphan
  reconciliation sweeps (`30s`), and custom application `presence_sweep` timers onto that single
  alarm slot, always scheduling `MIN(fire_at_ms)`.
- **Cold-start orphan SQLite reconciliation:** On every DO cold start, `SignalRHubDoCore::new`
  reconciles SQLite tables against `state.get_websockets()` and exposes
  `cold_start_reconcile_report()`. `PresenceHubDO` also reconciles its application-level
  `presence_members` table against live `cid:` socket tags.
- **What the live client proves:** Checks in as `online`, schedules a `presence_sweep` custom timer
  via `SchedulePresenceSweep`, stays idle while edge pings flow, receives `PresenceSweepCompleted`
  when the multiplexed DO alarm wakes `PresenceHubDO::alarm()`, and verifies `GetHibernationReport`
  shows the user transitioned to `idle`.

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms
aspire run
```

---

### 04 — Multi-Shard Coordinator & Global Fan-Out (`04-multi-shard-coordinator-fanout`)

**Path:** [examples/cloudflare-do/04-multi-shard-coordinator-fanout](../../examples/cloudflare-do/04-multi-shard-coordinator-fanout/README.md)

Global horizontal scale-out across multiple Durable Object shards:

- **Sticky shard pool (`StickyPoolShardRouter`):** Distributes clients across `pool-0`, `pool-1`,
  and `pool-2` during stateless `/negotiate`, embedding the chosen shard in the HMAC-SHA256
  `connectionToken` so the subsequent WebSocket upgrade lands on the exact same shard.
- **SQLite shard directory (`SignalRCoordinatorDO`):** Persists active shards, connection-to-shard
  mappings, group-to-shard transitions (`0 -> 1` and `1 -> 0`), and user-to-shard mappings in
  SQLite (`coord_shards`, `coord_connections`, `coord_group_shards`, `coord_user_shards`).
- **Parallel fan-out (`MultiShardCloudflareLifetimeManager`):** Fans out `All`, `Group`, and `User`
  calls across peer shards over internal `/__dispatch`.
- **Cross-shard `InvokeAsync` client results:** `AskPeerClient` runs on Alice's shard and invokes
  `ApproveQuestion` on Bob's client hosted on a different shard, forwarding `WireCompletionOutcome`
  back across Durable Objects.
- **External global `CloudflareHubContext`:** `POST /admin/announce` calls
  `CloudflareHubContext::global_from_env(&env, "SIGNALR_HUB", "SIGNALR_COORDINATOR")` to broadcast
  `SystemAnnouncement` to all shards.
- **What the live client proves:** Connects `alice`, `bob`, and `carol` across shards, verifies
  cross-shard `GlobalBroadcast`, `GroupBroadcast`, `UserDirect`, cross-shard `InvokeAsync` client
  result return, and HTTP `POST /admin/announce`.

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout
aspire run
```

---

### 05 — Edge HS256 JWT & External `CloudflareHubContext` Webhook (`05-edge-jwt-and-hub-context-webhook`)

**Path:** [examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook](../../examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/README.md)

Production edge security boundary + external webhook-driven SignalR push:

- **Stateless Edge HS256 JWT authentication (`JwtHs256Validator`):** Validates `Authorization: Bearer`
  (or `?access_token=`) at the Edge Worker before waking any Durable Object; unauthenticated
  `/negotiate` requests receive `401 Unauthorized` at zero DO cost.
- **Anti-spoofing header sanitization:** `EdgeWorkerRouter` strips all untrusted client
  `X-SignalR-*` headers before injecting verified identity metadata (`x-signalr-connection-id`,
  `x-signalr-user-id`, `x-signalr-claims`, etc.) for the DO.
- **Public `/__dispatch` blocking:** External requests to `/__dispatch` or `/__coordinator` are
  rejected immediately with `403 Forbidden`.
- **External webhook push (`CloudflareHubContext::for_partition`):** `POST /webhooks/order-event`
  validates `X-Webhook-Key` and pushes `OrderStatusChanged` to the authenticated customer
  (`send_user`) and `MerchantOrderAlert` to subscribed merchant dashboards (`send_group`).
- **What the live client proves:** Asserts `POST /__dispatch` returns `403`, unauthenticated
  `/negotiate` returns `401`, an HS256 JWT client sending a spoofed `X-SignalR-User-Id: spoofed-admin`
  header still authenticates strictly as `customer-42`, and firing `POST /webhooks/order-event`
  delivers both user and group real-time pushes.

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook
aspire run
```

---

### 06 — SignalR Client Inside a Cloudflare Durable Object (`06-do-signalr-client-bridge`)

**Path:** [examples/cloudflare-do/06-do-signalr-client-bridge](../../examples/cloudflare-do/06-do-signalr-client-bridge/README.md)

A Cloudflare Durable Object acting as an **outbound SignalR client** bridging an upstream SignalR
hub to downstream edge clients:

```text
Upstream Tokio SignalR Server (/hubs/market)
        ▲
        │  Outbound SignalR Client inside BridgeHubDO:
        │  - worker::Fetch POST /negotiate -> NegotiateProtocol::parse_response
        │  - worker::WebSocket::connect -> HandshakeRequest + json_records + decode_json
        │  - Subscribes to "DXN", replies to Ping, caches QuoteUpdated in DO SQLite
        ▼
BridgeHubDO (SQLite `bridge_events` + SignalRHubDoCore `/hubs/edge`)
        │
        │  Hibernatable incoming WebSockets (EdgeQuote fan-out)
        ▼
Downstream Edge SignalR Clients (dxn-signalr-client / browsers / mobile)
```

- **Real SignalR client wire protocol inside the DO:** Uses `dxn-signalr-protocol`
  (`NegotiateProtocol`, `HandshakeRequest`, `parse_handshake_response_message`, `json_records`,
  `decode_json`, `InboundMessage`, `ping_frame`) over `worker::Fetch` and
  `worker::WebSocket::connect` — zero Tokio or browser DOM dependencies inside the Worker WASM crate.
- **Durable SQLite event cache (`bridge_events`):** Every upstream `QuoteUpdated` event is written
  to DO SQLite before being re-broadcast as `EdgeQuote`, so downstream clients can query
  `GetCachedQuotes` even across restarts or when the upstream bridge is disconnected.
- **Alarm-driven reconnects:** If the upstream WebSocket closes, `BridgeHubDO` schedules an
  `upstream_reconnect` timer through `MultiplexedAlarmScheduler` so `alarm()` automatically
  re-negotiates and reconnects without busy-looping.
- **Explicit Cloudflare Hibernation tradeoff:** Cloudflare Durable Objects **only hibernate
  incoming WebSockets** accepted via `state.accept_web_socket`. While an **outgoing**
  `worker::WebSocket::connect` stream is open, the bridge DO cannot hibernate and accrues active
  duration billing. Design around this in production by:
  1. **Sharing one bridge DO across many downstream viewers** (amortizing one awake DO across
     hundreds or thousands of edge clients), and
  2. **Closing the outbound socket during idle periods** while serving cached snapshots from DO
     SQLite and reconnecting on demand or via DO Alarms.
- **What Aspire & the live client prove:** Aspire launches `upstream-server` (native Tokio
  `MarketFeedHub`) and `wrangler dev --local` (passing `--var UPSTREAM_SIGNALR_URL:<dynamic-url>`).
  The driver connects downstream to `/hubs/edge`, invokes `ConnectUpstream`, verifies the initial
  snapshot (`seq=0`), publishes live quotes (`seq=1`, `seq=2`) to the upstream Tokio hub, verifies
  both arrive at the downstream edge client via the DO bridge, and confirms all 3 quotes exist in
  DO SQLite via `GetCachedQuotes`.

```bash
cd examples/cloudflare-do/06-do-signalr-client-bridge
aspire run
```

---

## Deploying any example to Cloudflare

All six `worker/wrangler.toml` files omit `[build]` so local Aspire orchestration runs
`worker-build --release` directly with a shared `CARGO_TARGET_DIR`. To deploy any example to your
Cloudflare account:

```bash
cd examples/cloudflare-do/<nn-example-name>/worker

# 1. Compile the Rust Worker + Durable Object WASM bundle
worker-build --release

# 2. Configure required production secrets (never rely on local dev fallback secrets)
wrangler secret put SIGNALR_TOKEN_SECRET
# Example 05 also uses:
#   wrangler secret put JWT_HS256_SECRET
#   wrangler secret put WEBHOOK_API_KEY
# Example 06 also uses:
#   --var UPSTREAM_SIGNALR_URL:https://your-upstream-signalr.example.com

# 3. Deploy Worker + SQLite Durable Object migrations
wrangler deploy
```

See [Testing and deployment](../cloudflare/05-testing-and-deployment.md) for the full production
checklist (secret rotation, CORS origin allowlists, SQLite migration rules, and Wrangler limits).
