# Cloudflare Actors (`@cloudflare/actors`) Examples

Four self-contained, Aspire-orchestrated full-stack interactive examples showing how to pair
Cloudflare's TypeScript **`@cloudflare/actors`** framework with **`dxn-signalr-client`** and
**`dxn-signalr-cloudflare`**.

Every example allocates dynamic local ports through .NET Aspire (`aspire run`), stages a
zero-CDN dark-mode interactive browser frontend (`web/` + local `/vendor/signalr.min.js`, plus
`/vendor/signalr-protocol-msgpack.min.js` in Example 04) into `artifacts-temp/web-assets/`, boots
`wrangler dev --local --assets ...` against isolated persistence under
`artifacts-temp/wrangler-examples/`, and keeps a live Rust `dxn-signalr-client` companion
**`Running`** (green in Aspire Dashboard) participating alongside your browser UI.

| # | Directory | Interactive Web App (`GET /`) | Key `@cloudflare/actors` & SignalR features |
|---|---|---|---|
| 01 | [01-actor-chat-hub](../../examples/cloudflare-actors/01-actor-chat-hub/README.md) | Chat & `@Persist` Inspector | `Actor`, `handler`, `@Persist`, SQLite migrations, WebSocket hibernation, zero-wake JSON ping auto-response, live Rust peers (`alice` & `bob`) |
| 02 | [02-actor-scheduled-alerts-alarms](../../examples/cloudflare-actors/02-actor-scheduled-alerts-alarms/README.md) | Multi-Alarm Scheduler UI | `this.alarms.schedule` (delay seconds, `Date` timestamp, 5-field cron), live `getSchedules()` table, `cancelSchedule`, SQLite history, live Rust subscriber |
| 03 | [03-actor-rpc-multi-room-fanout](../../examples/cloudflare-actors/03-actor-rpc-multi-room-fanout/README.md) | Multi-Room RPC Presence & Broadcast Console | Per-room `RoomActor` + singleton `DirectoryActor`, `Actor.get(id)` RPC, parallel cross-room broadcasts, direct peer room whispers, live Rust peers in `alpha` & `beta` |
| 04 | [04-actor-bridge-to-rust-signalr-do](../../examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do/README.md) | Hybrid TS Actor + Rust `SignalRHubDO` Order Console | `@cloudflare/actors` domain workflow Actor (`@Persist`, SQLite migrations, 2s follow-up alarms, order updates, `tryN`) pushing `HubControlCommand` into Rust `SignalRHubDO` with live browser JSON/MessagePack toggle & `/__dispatch` `403` probe |

---

## Choosing an architecture: Rust DO vs `@cloudflare/actors` vs Hybrid Bridge

| Criterion | Standard Rust Durable Objects (`dxn-signalr-cloudflare`) | TypeScript `@cloudflare/actors` | Hybrid Polyglot Bridge (Example 04) |
|---|---|---|---|
| SignalR protocols | Full JSON **and** MessagePack (`SerializedHubMessage` dedup, streaming, client results) | JSON Hub Protocol v1 (`0x1e` text framing) | Full JSON **and** MessagePack via Rust `SignalRHubDO` |
| Negotiation cost | Stateless Edge Worker HMAC-SHA256 `/negotiate` (**0 DO wakes**) | Handled inside Actor `onRequest` (wakes target Actor) | Stateless Edge Worker HMAC-SHA256 `/negotiate` (**0 DO wakes**) |
| Persistence ergonomics | Direct `DoSqlStorage` / `SqliteHubStore` in Rust | `@Persist` deep-proxied fields + `this.storage.migrations` + tagged `this.sql` | Best of both: TypeScript `@Persist`/migrations for domain state, Rust `SqliteHubStore` for SignalR groups & attachments |
| Scheduling & RPC | Single `MultiplexedAlarmScheduler` + `/__dispatch` JSON RPC | Built-in `this.alarms.schedule` (delay / `Date` / cron) + typed `Actor.get(id)` RPC | Built-in `@cloudflare/actors` alarms/RPC triggering `SignalRHubDO` `/__dispatch` |
| Best fit | High-throughput SignalR hubs, binary MessagePack, streaming, client results, Rust-first teams | TypeScript-first apps needing quick JSON hubs, rich SQLite migrations, cron alarms, and ergonomic Actor RPC | Production SaaS systems where TypeScript Actors own business workflows and Rust `SignalRHubDO` owns real-time fan-out |

See the [Cloudflare Durable Objects reference](../cloudflare/01-getting-started.md) and
[Sharding and `CloudflareHubContext`](../cloudflare/04-sharding-and-hub-context.md) for deep dives
into `dxn-signalr-cloudflare`.

---

## Prerequisites

1. **Node.js 20+** and **pnpm 10+** (`pnpm --version`).
2. **Rust 1.97+** with the WebAssembly target installed for Example 04:

   ```bash
   rustup target add wasm32-unknown-unknown
   ```

3. **.NET 10 SDK** and the **Aspire CLI** (`aspire --version`).
4. No global `wrangler`, CDN access, or `worker-build` installation is required:
   - Each example installs `wrangler` locally in `actor/node_modules/` via `pnpm install --prefer-offline --no-lockfile`.
   - Each `AppHost.cs` stages `web/` plus local `/vendor/signalr.min.js` (and `/vendor/signalr-protocol-msgpack.min.js` in Example 04) from `tools-node/node_modules/@microsoft/` into `artifacts-temp/web-assets/<example>/` and passes `--assets` to `wrangler dev`.
   - Example 04 automatically provisions `worker-build` into `artifacts-temp/tools/worker-build/`.

---

## Quick start with Aspire

Run any example from its own directory:

```bash
cd examples/cloudflare-actors/01-actor-chat-hub
aspire run
```

```powershell
Set-Location examples\cloudflare-actors\01-actor-chat-hub
aspire run
```

1. Open the **Aspire Dashboard** URL printed in the terminal.
2. Click the HTTP endpoint URL of the Actor Worker resource (`actor-chat-hub`, `actor-alert-scheduler`, `actor-multi-room-rpc`, or `actor-order-workflow`) to open the **interactive web frontend** at `GET /`.
3. Watch both the Worker resource (`Running / Healthy`) and `client-driver` (`Running`) stay green while you interact from your browser. (All four Rust clients also support `--once` for CI/scripted one-shot verification.)

---

## Example 01 — `01-actor-chat-hub`

**Directory:** [examples/cloudflare-actors/01-actor-chat-hub](../../examples/cloudflare-actors/01-actor-chat-hub/README.md)

### Run

```bash
cd examples/cloudflare-actors/01-actor-chat-hub
aspire run
```

### Aspire Dashboard resources

| Resource | Role |
|---|---|
| `actor-pnpm-install` | Runs `pnpm install --prefer-offline --no-lockfile` inside `actor/`. |
| `actor-chat-hub` | Serves the interactive Chat & `@Persist` Inspector UI (`GET /`) and `ChatHubActor` (`/chat`, `/stats`, `/health`) via `wrangler dev --local --assets ...`. |
| `client-build` | Builds `client/Cargo.toml` into shared `artifacts-temp/examples-target`. |
| `client-driver` | Runs initial verification and stays **`Running`** as live Rust peers `alice` & `bob` in `#general`, greeting browser users and replying to chat messages (`stats` / `echo` triggers live RPC replies). |

### Interactive workflows & implementation highlights

- **Hibernation & zero-wake SignalR pings:** `ChatHubActor` declares `static configuration` with
  `sockets.upgradePath = "/chat"` and `autoResponse` set to SignalR's JSON ping frame
  (`{"type":6}\x1e`). It also registers `ctx.setWebSocketAutoResponse(...)` in the constructor so
  pings are answered at the Cloudflare edge without waking the Durable Object even on the first
  connection.
- **`@Persist` & SQLite Inspector:** The browser UI displays live `@Persist` counters
  (`totalMessages`, `totalConnections`), `activeSockets`, persisted `chat_messages` count, and
  active `room_memberships` from `GET /stats`. Reloading the page demonstrates state surviving
  hibernation.
- **Interactive Rust peers:** Join `#general` from the browser to see `alice` greet you and `bob`
  reply to your messages (mention `stats` or `echo` to trigger live `GetStats` / `Echo` RPC calls
  from Rust).
- **SignalR JSON v1 wire protocol:** `actor/src/signalr.ts` handles `POST /chat/negotiate`,
  `{"protocol":"json","version":1}\x1e` handshake verification, `0x1e` record splitting,
  case-insensitive hub invocation dispatch, and `Invocation`/`Completion` encoding while preserving
  `@cloudflare/actors`'s `{ connectionId, queryParams }` WebSocket attachment metadata across
  hibernation.

### Expected `client-driver` output

```text
[client] connecting Alice and Bob to http://127.0.0.1:<port>/chat ...
[client] SignalR WebSocket handshake complete for Alice and Bob
[client] Echo verified -> 'hello-cloudflare-actors'
[client] Bob joined room 'general' (history count: 0)
[client] Alice joined room 'general' (history count: 0)
[bob] UserJoined -> room='general', user='alice'
[alice] SendToRoom persisted id=1 at 2026-...
[bob] ReceiveMessage verified -> id=1, room='general', sender='alice', body='Hello from Rust dxn-signalr-client over @cloudflare/actors!'
[client] @Persist stats verified -> actor='default', totalMessages=1, totalConnections=2, activeSockets=2
[client] PASS: 01-actor-chat-hub initial verification succeeded.
[client] staying connected as live Rust peers ('alice' & 'bob') in room 'general' — open http://localhost:<port> in your browser to chat! (Ctrl+C to stop)
```

---

## Example 02 — `02-actor-scheduled-alerts-alarms`

**Directory:** [examples/cloudflare-actors/02-actor-scheduled-alerts-alarms](../../examples/cloudflare-actors/02-actor-scheduled-alerts-alarms/README.md)

### Run

```bash
cd examples/cloudflare-actors/02-actor-scheduled-alerts-alarms
aspire run
```

### Aspire Dashboard resources

| Resource | Role |
|---|---|
| `actor-pnpm-install` | Installs `@cloudflare/actors` and `wrangler` in `actor/`. |
| `actor-alert-scheduler` | Serves the Multi-Alarm Scheduler UI (`GET /`) and `AlertSchedulerActor` (`/alerts`, `/schedules`, `/health`) via `wrangler dev --local --assets ...`. |
| `client-build` | Compiles `cf-actor-alerts-client`. |
| `client-driver` | Runs initial verification across all 3 alarm modes, then stays **`Running`** subscribed to `ops` and logging live browser-scheduled `AlertFired` & `StatusHeartbeat` pushes. |

### Interactive workflows & implementation highlights

Cloudflare Durable Objects expose a single native `alarm()` slot per instance.
`@cloudflare/actors` multiplexes unlimited logical schedules in SQLite (`_actor_alarms`) through
`this.alarms`:

```typescript
// 1. Delay in seconds
await this.alarms.schedule(2, "onAlertTriggered", {
  channel: "ops",
  message: "CPU spike alert (delayed 2s)",
  kind: "delayed",
});

// 2. Explicit Date timestamp
await this.alarms.schedule(new Date(Date.now() + 3000), "onAlertTriggered", {
  channel: "ops",
  message: "Deployment window open (Date +3s)",
  kind: "scheduled",
});

// 3. Recurring 5-field cron expression
await this.alarms.schedule("* * * * *", "onHeartbeatCron", {
  channel: "ops",
  cron: "* * * * *",
});
```

- From the browser UI at `GET /`, schedule delayed alarms (seconds), `Date` timestamp alarms, or
  5-field cron heartbeats (`* * * * *`, `*/2 * * * *`, `*/5 * * * *`).
- Inspect the live `this.alarms.getSchedules()` table with countdowns and cancel individual
  schedules (`this.alarms.cancelSchedule(id)`).
- Watch real-time `AlertFired` and `StatusHeartbeat` SignalR pushes arrive in both the browser feed
  and the always-running Rust `client-driver` logs, backed by SQLite `fired_alerts` history.

### Expected `client-driver` output

```text
[client] connecting alert subscriber to http://127.0.0.1:<port>/alerts ...
[client] subscribed to 'ops' (activeSchedules=0, alertsFired=0)
[client] scheduled delayed alarm id='...' type='delayed' callback='onAlertTriggered' epoch=...
[client] scheduled timestamp alarm id='...' type='scheduled' callback='onAlertTriggered' epoch=...
[client] registered cron heartbeat id='...' cron='* * * * *' nextEpoch=...
[client] ListSchedules confirmed 3 queued @cloudflare/actors alarms
[client] AlertFired id=1 scheduleId='...' kind='delayed' channel='ops' message='CPU spike alert (delayed 2s)' at ...
[client] AlertFired id=2 scheduleId='...' kind='scheduled' channel='ops' message='Deployment window open (Date +3s)' at ...
[client] SQLite fired_alerts history verified (2 records persisted)
[client] cancelled initial verification cron heartbeat '...'
[client] PASS: 02-actor-scheduled-alerts-alarms initial verification succeeded.
[client] staying connected as live Rust alert subscriber on channel 'ops' — open http://localhost:<port> to schedule delayed/Date/cron alarms! (Ctrl+C to stop)
```

---

## Example 03 — `03-actor-rpc-multi-room-fanout`

**Directory:** [examples/cloudflare-actors/03-actor-rpc-multi-room-fanout](../../examples/cloudflare-actors/03-actor-rpc-multi-room-fanout/README.md)

### Run

```bash
cd examples/cloudflare-actors/03-actor-rpc-multi-room-fanout
aspire run
```

### Aspire Dashboard resources

| Resource | Role |
|---|---|
| `actor-pnpm-install` | Installs Node dependencies in `actor/`. |
| `actor-multi-room-rpc` | Hosts the Multi-Room RPC Console (`GET /`), `RoomActor`, and `DirectoryActor` under one `wrangler dev --local --assets ...` instance. |
| `client-build` | Compiles `cf-actor-multi-room-client`. |
| `client-driver` | Connects Alice (`/rooms/alpha`) and Bob (`/rooms/beta`), proves presence, global fan-out, and peer whispers, then stays **`Running`** replying via direct `WhisperRoom` RPC whenever the browser broadcasts or whispers `alpha`/`beta`. |

### Interactive workflows & implementation highlights

- **Named per-room Actors:** `RoomActor.nameFromRequest` extracts `<roomId>` from
  `/rooms/<roomId>`, giving `"alpha"`, `"beta"`, `"gamma"`, and custom rooms independent Durable
  Object instances and SQLite databases.
- **Typed inter-actor RPC via `Actor.get(id)`:**
  - `RoomActor` updates global presence with
    `await DirectoryActor.get("global").updateRoomPresence(roomId, memberCount)`.
  - `DirectoryActor.broadcastGlobalAnnouncement` fans out in parallel with
    `Promise.all(rooms.map((r) => RoomActor.get(r.roomId).deliverCrossRoomAnnouncement(payload)))`.
  - `RoomActor` sends direct room-to-room messages via
    `await RoomActor.get(targetRoom).deliverRoomWhisper(...)` without hopping through a central
    coordinator.
- **Browser console workflows:** Switch rooms from the sidebar or live `DirectoryActor` table, fire
  parallel global broadcasts (`AnnounceGlobally`) and see exact `roomsReached` / `socketsDelivered`
  counts, or whisper `alpha` / `beta` directly and watch the live Rust peers reply back across
  Durable Object boundaries.
- **Binding invariant:** Every Actor class used with `Actor.get(id)` declares a matching binding
  `name`, `class_name`, and `new_sqlite_classes` entry in `actor/wrangler.toml`:

  ```toml
  [[durable_objects.bindings]]
  name = "RoomActor"
  class_name = "RoomActor"

  [[durable_objects.bindings]]
  name = "DirectoryActor"
  class_name = "DirectoryActor"

  [[migrations]]
  tag = "v1"
  new_sqlite_classes = ["RoomActor", "DirectoryActor"]
  ```

### Expected `client-driver` output

```text
[client] connecting Alice to http://127.0.0.1:<port>/rooms/alpha and Bob to http://127.0.0.1:<port>/rooms/beta ...
[alice] identified in room='alpha' user='alice' members=1 (directory rooms=1)
[bob] identified in room='beta' user='bob' members=1 (directory rooms=2)
[directory] room='alpha' members=1 updatedAt=...
[directory] room='beta' members=1 updatedAt=...
[alice] AnnounceGlobally reached 2 rooms (2 sockets)
[bob] GlobalAnnouncement received from 'alpha' by 'alice' at ...: Cluster maintenance complete across all rooms
[alice] RoomWhisper received from 'beta' -> 'alpha' by 'bob' at ...: Direct Actor.get("alpha") RPC whisper from beta!
[client] PASS: 03-actor-rpc-multi-room-fanout initial verification succeeded.
[client] staying connected as live Rust peers: Alice in '/rooms/alpha' & Bob in '/rooms/beta' — open http://localhost:<port> to test cross-room RPC! (Ctrl+C to stop)
```

---

## Example 04 — `04-actor-bridge-to-rust-signalr-do`

**Directory:** [examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do](../../examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do/README.md)

### Run

```bash
cd examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do
aspire run
```

### Aspire Dashboard resources

| Resource | Role |
|---|---|
| `worker-build-cli` | Reuses or installs `worker-build 0.9.0` under `artifacts-temp/tools/worker-build/`. |
| `rust-do-build` | Compiles `rust-do/` (`wasm32-unknown-unknown`) via `worker-build --release`. |
| `actor-pnpm-install` | Installs `@cloudflare/actors` and `wrangler` in `actor/`. |
| `rust-signalr-do` | Runs the Rust `dxn-signalr-cloudflare` (`SignalRHubDO`) Worker on a dynamic port with `/health` check and generated `BRIDGE_TOKEN`. |
| `actor-order-workflow` | Serves the interactive Hybrid Order Console (`GET /`, `/vendor/signalr.min.js`, `/vendor/signalr-protocol-msgpack.min.js`) and `OrderWorkflowActor` (`/orders`, `/orders/update`, `/api/config`, `/health`) with dynamic `--var RUST_SIGNALR_URL:<rust-do-url>` and matching `BRIDGE_TOKEN`. |
| `client-build` | Compiles `cf-actor-bridge-client` with the `messagepack` feature enabled. |
| `client-driver` | Runs dual-protocol (JSON + MessagePack) verification against both Workers, then stays **`Running`** logging every browser-submitted or updated order across both JSON and MessagePack subscribers. |

### Architecture & data flow

```text
  Browser UI (JSON <-> MessagePack toggle)    dxn-signalr-client (JSON + MessagePack)
                      \                                  /
                       v                                v
                  [ rust-signalr-do: SignalRHubDO ]
                    - /hubs/events/negotiate (0 DO wakes)
                    - /hubs/events WebSocket hibernation (JSON + MessagePack)
                    - POST /__dispatch publicly -> 403 Forbidden (CORS-readable probe)
                    - POST /internal/bridge/dispatch (X-Bridge-Token)
                                  ^
                                  | HubControlCommand (send_group)
                                  | via @cloudflare/actors tryN + isErrorRetryable
                                  |
                [ actor-order-workflow: OrderWorkflowActor ]
                  - GET / (Interactive Order Console SPA) & GET /api/config
                  - POST /orders & POST /orders/update -> SQLite orders + dispatch_audit
                  - @Persist workflow metrics
                  - alarms.schedule(2, "onOrderFollowUp", ...)
```

### Interactive workflows

Open the `actor-order-workflow` endpoint URL from the Aspire Dashboard:

1. **Toggle JSON vs MessagePack live:** Switch the wire protocol pill in the header to reconnect the browser client to `rust-signalr-do` using either JSON text frames or binary `MessagePackHubProtocol` frames.
2. **Submit & update orders:** Create orders (`POST /orders`) to observe both the immediate `OrderEvent` and the 2-second alarm-driven `OrderFollowUp` (`status: "fulfilled"`), or update any order's status inline (`POST /orders/update`) and watch the live `dispatch_audit` table grow.
3. **Verify security guard & RPC:** Click **PingHub RPC** to test the Rust DO over the active protocol, and click **Probe /__dispatch (403)** to verify public access to internal DO control routes is strictly blocked.

### Wire compatibility (`HubControlCommand`)

Because `dxn_signalr_server::EncodedArg` uses `#[serde(untagged)]`, the TypeScript Actor pushes
standard JSON payloads directly inside `HubControlCommand`:

```json
{
  "shard": "events-default",
  "command": {
    "cmd": "send_group",
    "group": "orders-eu",
    "method": "OrderEvent",
    "args": [
      {
        "orderId": "ORD-1001",
        "customer": "Ada Lovelace",
        "topic": "orders-eu",
        "totalCents": 49900,
        "status": "accepted",
        "source": "cloudflare-actors-http"
      }
    ]
  }
}
```

When `SignalRHubDO` processes this command on `https://signalr.internal/__dispatch`,
`dxn-signalr-cloudflare` encodes the arguments once per protocol (`SerializedHubMessage`),
delivering UTF-8 JSON frames to JSON clients and binary MessagePack frames to MessagePack clients
(see [Hub protocols](../client/05-hub-protocols.md)).

### Production Cloudflare binding option

Locally under Aspire, `OrderWorkflowActor` reaches `rust-signalr-do` over an authenticated dynamic
HTTP bridge (`RUST_SIGNALR_URL` + `X-Bridge-Token`). When deploying both Workers to Cloudflare in
production, replace the public HTTP hop with a zero-egress **Service Binding** or cross-worker
**Durable Object `script_name` binding** in `actor/wrangler.toml`:

```toml
# Option A: Direct Durable Object binding into the deployed Rust Worker
[[durable_objects.bindings]]
name = "SIGNALR_HUB"
class_name = "SignalRHubDO"
script_name = "dxn-signalr-actor-bridge-rust-do"

# Option B: Private Service Binding to the Rust Worker's internal bridge
[[services]]
binding = "RUST_SIGNALR_SERVICE"
service = "dxn-signalr-actor-bridge-rust-do"
```

With Option A, `OrderWorkflowActor` can call
`this.env.SIGNALR_HUB.get(this.env.SIGNALR_HUB.idFromName("events-default")).fetch("https://signalr.internal/__dispatch", ...)`
directly without exposing any bridge route on the public internet.

### Expected `client-driver` output

```text
[client] security guard verified -> public POST /__dispatch returned 403 Forbidden
[client] connecting JSON and MessagePack clients to http://127.0.0.1:<port>/hubs/events ...
[client] Rust SignalRHubDO PingHub verified on both JSON and MessagePack
[client] both JSON and MessagePack subscribers joined topic 'orders-eu'
[actor] created 'ORD-1001' -> immediate bridge HTTP 200, follow-up alarm '...' at epoch ...
[client] immediate OrderEvent received on JSON (...) and MessagePack (...) from 'cloudflare-actors-http'
[client] alarm-driven OrderFollowUp received on JSON (...) and MessagePack (...) from 'cloudflare-actors-alarm'
[actor] SQLite + @Persist verified -> actor='default', ordersCreated=1, dispatchesSent=2, followUpsFired=1, auditRows=2
[client] PASS: 04-actor-bridge-to-rust-signalr-do initial verification succeeded.
[client] staying connected as live dual-protocol (JSON + MessagePack) Rust subscribers on topic 'orders-eu' — open http://localhost:<port> to submit & update orders! (Ctrl+C to stop)
```

---

## Verifying all four examples locally

TypeScript typechecking (run in each example's `actor/` directory):

```bash
pnpm install --prefer-offline --no-lockfile
pnpm exec tsc --noEmit
```

Rust formatting and Clippy lints:

```bash
# Native client drivers (01 through 04)
cargo fmt --check
cargo clippy --all-targets -- -D warnings

# Rust SignalR Durable Object worker (04/rust-do)
cargo fmt --check
cargo clippy --target wasm32-unknown-unknown --all-targets -- -D warnings
```

Aspire AppHost builds (0 warnings, 0 errors):

```bash
dotnet build examples/cloudflare-actors/01-actor-chat-hub/apphost/AppHost.csproj
dotnet build examples/cloudflare-actors/02-actor-scheduled-alerts-alarms/apphost/AppHost.csproj
dotnet build examples/cloudflare-actors/03-actor-rpc-multi-room-fanout/apphost/AppHost.csproj
dotnet build examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do/apphost/AppHost.csproj
```

For client connection configuration, callbacks, and reconnection options used by the Rust drivers,
see the [Rust Client Getting Started guide](../client/01-getting-started.md) and
[Hibernation and Storage](../cloudflare/02-hibernation-and-storage.md).
