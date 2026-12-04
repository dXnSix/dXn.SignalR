# Standard Cloudflare Durable Objects Examples

Six complete, runnable, Aspire-orchestrated full-stack Rust `worker` + SQLite Durable Object
projects under `examples/cloudflare-do/` that demonstrate `dxn-signalr-cloudflare` from a minimal
single-shard chat hub all the way to global multi-shard fan-out, edge JWT security, and an outbound
SignalR client running inside a Durable Object.

Every example includes:
- A tailored **interactive dark-mode web console (`web/index.html`, `web/style.css`, `web/app.js`)**
  served directly at `GET /` on the Worker's own origin via Wrangler Static Assets (`--assets`) with
  zero external CDN dependencies (`@microsoft/signalr` and `@microsoft/signalr-protocol-msgpack`
  are staged automatically from `tools-node/` into `artifacts-temp/wrangler-assets/`).
- An **always-running Rust `dxn-signalr-client` companion** (`signalr-client-demo`) that runs its
  end-to-end verification on startup and then stays **`Running`** (green in the Aspire Dashboard)
  participating live with your browser session until stopped (pass `--once` to exit after the
  initial checks).

For architecture deep dives, see the [Cloudflare Workers & Durable Objects guide](../cloudflare/README.md).

## Examples at a glance

| # | Example | Interactive Console & Focus | Path |
|---|---|---|---|
| 01 | **Single-DO Chat** | Single-DO Chat & Ping Console — JSON/MessagePack switching, live Rust chat peers, raw `{"type":6}\x1e` edge ping probe, `WhoAmI` (`cid:`/`uid:` tags) & DO status | [01-single-do-chat](../../examples/cloudflare-do/01-single-do-chat/README.md) |
| 02 | **Room-Sharded Collab** | Room-Sharded Collaborative Board — live `/hubs/rooms/{room}` DO switcher, SQLite `signalr_groups` sub-channels, inline vs >2 KiB / >16 KiB `signalr_connection_items` SQLite spill lab | [02-room-sharded-collab](../../examples/cloudflare-do/02-room-sharded-collab/README.md) |
| 03 | **Hibernating Presence & Alarms** | Hibernation, Presence & Multiplexed Alarm Console — live DO presence roster, custom `signalr_timers` sweep scheduler, zero-wake edge JSON ping probe, orphan reconciliation metrics | [03-hibernating-presence-alarms](../../examples/cloudflare-do/03-hibernating-presence-alarms/README.md) |
| 04 | **Multi-Shard Coordinator Fan-Out** | Multi-Shard Coordinator & Global Fan-Out Console — selectable shards (`pool-0`/`pool-1`/`pool-2`), live `SignalRCoordinatorDO` SQLite directory, `POST /admin/announce`, cross-shard `InvokeAsync` | [04-multi-shard-coordinator-fanout](../../examples/cloudflare-do/04-multi-shard-coordinator-fanout/README.md) |
| 05 | **Edge JWT & HubContext Webhook** | Edge HS256 JWT & Order Webhook Simulator — browser HS256 JWT minting (valid/expired), `/__dispatch` `403` & `/negotiate` `401` probes, custom `POST /webhooks/order-event` simulator | [05-edge-jwt-and-hub-context-webhook](../../examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/README.md) |
| 06 | **DO Outbound SignalR Client Bridge** | Upstream-to-DO SignalR Client Bridge Console — publish custom quotes into upstream Tokio server, inspect DO SQLite `bridge_events`, watch downstream `EdgeQuote` fan-out | [06-do-signalr-client-bridge](../../examples/cloudflare-do/06-do-signalr-client-bridge/README.md) |

## Prerequisites

Install these toolchains once before running any example:

```bash
# 1. Rust toolchain + WebAssembly target for Cloudflare Workers
rustup target add wasm32-unknown-unknown

# 2. .NET 10 SDK and the Aspire CLI (for one-command local orchestration)
dotnet tool install -g Aspire.Cli

# 3. Node.js 22+ and pnpm (used by tools-node/ for local wrangler / workerd & SignalR JS bundles)
pnpm --dir tools-node install --frozen-lockfile
```

> **Automatic toolchain & asset provisioning:** Every example's Aspire AppHost automatically
> provisions `worker-build 0.9.0` under `artifacts-temp/tools/worker-build/0.9.0` if it is not
> already installed, installs `tools-node/` dependencies if `wrangler` is missing, stages `web/`
> plus local SignalR browser bundles into `artifacts-temp/wrangler-assets/<example>/`, compiles
> the Worker WASM bundle (`worker-build --release`), starts `wrangler dev --local --assets` on a
> dynamically allocated port (never hardcoded), waits for `GET /health`, and launches the
> always-running companion `dxn-signalr-client`.

## Running any example with Aspire

Each project is self-contained with its own `aspire.config.json`, `apphost/AppHost.csproj`,
`worker/`, `web/`, and `client/` (plus `upstream-server/` in Example 06):

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

Or on Windows PowerShell:

```powershell
Set-Location examples/cloudflare-do/01-single-do-chat
aspire run
```

Open the **Aspire Dashboard URL** printed in the terminal, then click the **`http` endpoint URL** of
the Cloudflare Worker resource (`cf-<example-name>`) to open the interactive web console at `GET /`:

```text
Resources in Aspire Dashboard (Examples 01–05):
├── worker-build-cli       (verifies or installs worker-build 0.9.0 into artifacts-temp/tools/)
├── worker-build           (runs `worker-build --release` -> worker/build/worker/shim.mjs)
├── cf-<example-name>      (runs `wrangler dev --local --assets` on dynamic port; GET / serves UI; health GET /health)
├── client-build           (builds the companion Rust `dxn-signalr-client` binary)
└── signalr-client-demo    (verifies DO end-to-end, then stays Running live interacting with the UI)

Additional resources in Example 06:
├── upstream-server-build   (builds the native Tokio `dxn-signalr-server-tokio` hub)
└── upstream-signalr-server (serves `/hubs/market` & `POST /api/publish` on dynamic PORT; health GET /health)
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
- **Interactive UI & live Rust companion:** Open `cf-single-do-chat` in your browser, switch between
  **JSON** and **MessagePack**, chat live with the always-running Rust `alice-json` and
  `bob-msgpack` clients (sending a message triggers an automatic cross-protocol reply from
  `bob-msgpack`), invoke **Echo** / **Inspect WhoAmI & DO** (`cid:` tags and live WebSocket count),
  and click **Send Edge Ping** to measure raw `{"type":6}\x1e` edge auto-response RTT.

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
- **Interactive UI & live Rust companion:** Open `cf-room-sharded-collab`, switch between `design`
  (Rust `alice` & `bob` live), `engineering` (Rust `carol` live), or any custom room DO, join/leave
  SQLite channels, and use the **Spill Lab** to save a 48 B inline note vs a 4 KiB or 18 KiB (>16
  KiB Cloudflare ceiling) payload and watch `InspectStorage` flip live to **Spilled to SQLite**
  before rehydrating intact via `LoadDraft`.

```bash
cd examples/cloudflare-do/02-room-sharded-collab
aspire run
```

---

### 03 — Hibernating Presence & Multiplexed Alarms (`03-hibernating-presence-alarms`)

**Path:** [examples/cloudflare-do/03-hibernating-presence-alarms](../../examples/cloudflare-do/03-hibernating-presence-alarms/README.md)

Cost-optimized hibernation architecture using zero-wake pings and Cloudflare's single DO alarm slot:

- **Zero-wake edge JSON pings:** `SignalRHubDoCore` configures `setWebSocketAutoResponse` for
  `{"type":6}\x1e`. The live Rust client configures `with_keep_alive_interval(Duration::from_secs(1))`
  so real pings flow continuously while idle without waking the DO.
- **Multiplexed single DO Alarm (`signalr_timers`):** Cloudflare provides one alarm per DO instance.
  `MultiplexedAlarmScheduler` multiplexes SignalR handshake timeouts (`5s`), periodic orphan
  reconciliation sweeps (`30s`), and custom application `presence_sweep` timers onto that single
  alarm slot, always scheduling `MIN(fire_at_ms)`.
- **Cold-start orphan SQLite reconciliation:** On every DO cold start, `SignalRHubDoCore::new`
  reconciles SQLite tables against `state.get_websockets()` and exposes
  `cold_start_reconcile_report()`. `PresenceHubDO` also reconciles its application-level
  `presence_members` table against live `cid:` socket tags.
- **Interactive UI & live Rust companion:** Open `cf-hibernating-presence` to inspect the live DO
  presence roster (`alice` + your browser session), update statuses via `CheckIn`, schedule custom
  `presence_sweep` timers into `signalr_timers` and watch `PresenceSweepCompleted` transition idle
  members when `PresenceHubDO::alarm()` wakes, and trigger a raw `{"type":6}\x1e` edge ping probe.

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms
aspire run
```

---

### 04 — Multi-Shard Coordinator & Global Fan-Out (`04-multi-shard-coordinator-fanout`)

**Path:** [examples/cloudflare-do/04-multi-shard-coordinator-fanout](../../examples/cloudflare-do/04-multi-shard-coordinator-fanout/README.md)

Global horizontal scale-out across multiple Durable Object shards:

- **Sticky & selectable shard pool:** Distributes clients across `pool-0`, `pool-1`, and `pool-2`
  during stateless `/negotiate` via `StickyPoolShardRouter` (and accepts optional `?shard=pool-N`
  for interactive shard pinning), embedding the chosen shard in the HMAC-SHA256 `connectionToken` so
  the subsequent WebSocket upgrade lands on the exact same shard.
- **SQLite shard directory (`SignalRCoordinatorDO`):** Persists active shards, connection-to-shard
  mappings, group-to-shard transitions (`0 -> 1` and `1 -> 0`), and user-to-shard mappings in
  SQLite (`coord_shards`, `coord_connections`, `coord_group_shards`, `coord_user_shards`), exposed
  to the console via `GET /api/directory`.
- **Parallel fan-out (`MultiShardCloudflareLifetimeManager`):** Fans out `All`, `Group`, and `User`
  calls across peer shards over internal `/__dispatch`.
- **Cross-shard `InvokeAsync` client results:** `AskPeerClient` invokes `ApproveQuestion` on a peer
  client hosted on a different DO shard, forwarding `WireCompletionOutcome` back across Durable
  Objects.
- **External global `CloudflareHubContext`:** `POST /admin/announce` calls
  `CloudflareHubContext::global_from_env(&env, "SIGNALR_HUB", "SIGNALR_COORDINATOR")` to broadcast
  `SystemAnnouncement` to all shards.
- **Interactive UI & live Rust companion:** Open `cf-multi-shard-fanout`, choose `pool-0`/`pool-1`/
  `pool-2` or Auto, inspect Rust peers `alice`, `bob`, and `carol` distributed in the live SQLite
  Shard Directory, click **Ask Peer** on a client hosted on a different shard to test cross-shard
  `InvokeAsync`, and fire `POST /admin/announce` to broadcast globally across all shards.

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout
aspire run
```

---

### 05 — Edge HS256 JWT & External `CloudflareHubContext` Webhook (`05-edge-jwt-and-hub-context-webhook`)

**Path:** [examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook](../../examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/README.md)

Production edge security boundary + external webhook-driven SignalR push:

- **Stateless Edge HS256 JWT authentication (`JwtHs256Validator`):** Validates `Authorization: Bearer`
  (or `?access_token=`) at the Edge Worker before waking any Durable Object; unauthenticated or
  expired `/negotiate` requests receive `401 Unauthorized` at zero DO cost.
- **Anti-spoofing header sanitization:** `EdgeWorkerRouter` strips all untrusted client
  `X-SignalR-*` headers before injecting verified identity metadata (`x-signalr-connection-id`,
  `x-signalr-user-id`, `x-signalr-claims`, etc.) for the DO.
- **Public `/__dispatch` blocking:** External requests to `/__dispatch` or `/__coordinator` are
  rejected immediately with `403 Forbidden`.
- **External webhook push (`CloudflareHubContext::for_partition`):** `POST /webhooks/order-event`
  validates `X-Webhook-Key` and pushes `OrderStatusChanged` to the authenticated customer
  (`send_user`) and `MerchantOrderAlert` to subscribed merchant dashboards (`send_group`).
- **Interactive UI & live Rust companion:** Open `cf-edge-jwt-webhook`, click **Probe POST
  `/__dispatch`** (`403`) and **Probe Unauthenticated / Expired JWT `/negotiate`** (`401`), mint
  valid or expired HS256 JWTs in-browser, inspect `WhoAmI` to confirm spoofed headers are stripped,
  and fire custom `POST /webhooks/order-event` payloads to watch real-time `CloudflareHubContext`
  alerts arrive in both your browser and the live Rust `customer-42` companion.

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
Downstream Edge SignalR Clients (Browser UI / dxn-signalr-client / mobile)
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
- **Interactive UI & live Rust companion:** Open `cf-do-signalr-bridge` to publish custom quotes
  into the upstream Tokio `MarketFeedHub` (`POST /api/upstream/publish`), inspect the live DO
  SQLite `bridge_events` cache table, retarget `ConnectUpstream` to another ticker, and watch both
  your custom quotes and the live Rust companion's periodic upstream ticks relay in real time.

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
