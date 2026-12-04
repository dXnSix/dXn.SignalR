# Cloudflare Actors (`@cloudflare/actors`) Examples

Four self-contained, Aspire-orchestrated full-stack interactive examples showing how to pair
Cloudflare's TypeScript **`@cloudflare/actors`** framework with **`dxn-signalr-client`** and
**`dxn-signalr-cloudflare`**.

Every example maintains a clean separation in the Aspire Dashboard:

- **Cloudflare Worker backend(s)** (`actor-*`, plus `rust-signalr-do` in Example 04) run pure
  `wrangler dev --local` with zero static-asset bundling; `GET /` returns a `200 OK` JSON discovery
  document describing the Actor/DO endpoints.
- **Rust `client-driver` app** connects live `dxn-signalr-client` session(s) to the Worker backend,
  runs startup verification, and stays **`Running (Healthy)`** on its own clickable
  `http://localhost:<port>` endpoint in Aspire Dashboard hosting a zero-CDN dark-mode interactive
  web UI (`GET /`, `/api/state`, `/events` SSE, and `POST /api/*` actions executed directly by Rust
  `dxn-signalr-client`). All four clients also support `--once` for headless one-shot verification.

| # | Directory | Client-Hosted Interactive UI (`client-driver`) | Key `@cloudflare/actors` & SignalR features |
|---|---|---|---|
| 01 | [01-actor-chat-hub](../../examples/cloudflare-actors/01-actor-chat-hub/README.md) | Chat & `@Persist` Inspector | `Actor`, `handler`, `@Persist`, SQLite migrations, WebSocket hibernation, zero-wake JSON ping auto-response, live Rust UI client + second Rust peer (`bob`) |
| 02 | [02-actor-scheduled-alerts-alarms](../../examples/cloudflare-actors/02-actor-scheduled-alerts-alarms/README.md) | Multi-Alarm Scheduler UI | `this.alarms.schedule` (delay seconds, `Date` timestamp, 5-field cron), live `getSchedules()` table, `cancelSchedule`, SQLite history, live Rust `AlertFired`/`StatusHeartbeat` SSE stream |
| 03 | [03-actor-rpc-multi-room-fanout](../../examples/cloudflare-actors/03-actor-rpc-multi-room-fanout/README.md) | Multi-Room RPC Presence & Broadcast Console | Per-room `RoomActor` + singleton `DirectoryActor`, `Actor.get(id)` RPC, parallel cross-room broadcasts, direct peer room whispers, switchable Rust console + autonomous Rust peers (`alice` in `alpha`, `bob` in `beta`) |
| 04 | [04-actor-bridge-to-rust-signalr-do](../../examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do/README.md) | Hybrid TS Actor + Rust `SignalRHubDO` Order Console | `@cloudflare/actors` domain workflow Actor (`@Persist`, SQLite migrations, 2s follow-up alarms, order updates, `tryN`) pushing `HubControlCommand` into Rust `SignalRHubDO`, driven by dual-protocol (JSON + MessagePack) Rust `dxn-signalr-client` with live `/__dispatch` `403` probe |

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
   - Each Rust `client-driver` serves its own `web/` UI (`index.html`, `style.css`, `app.js`) using pure `fetch('/api/...')` + `EventSource('/events')` with zero JavaScript SignalR SDK dependencies.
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
2. Click the HTTP endpoint URL of the **`client-driver`** resource to open the **interactive web UI** powered directly by Rust `dxn-signalr-client`.
3. Optionally click the Actor/DO Worker endpoint URL (`actor-chat-hub`, `actor-alert-scheduler`, `actor-multi-room-rpc`, `actor-order-workflow`, or `rust-signalr-do`) to inspect the pure JSON backend discovery document at `GET /`.
4. Watch both the Worker resource(s) and `client-driver` stay **`Running (Healthy)`** while you interact. (All four Rust clients also support `--once` for CI/scripted one-shot verification.)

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
| `actor-chat-hub` | Pure `ChatHubActor` backend (`GET /` JSON discovery, `/chat` SignalR WS, `/stats`, `/health`) via `wrangler dev --local`. |
| `client-build` | Builds `client/Cargo.toml` into shared `artifacts-temp/examples-target`. |
| `client-driver` | Runs startup verification and stays **`Running (Healthy)`** on its own `http://localhost:<port>` endpoint serving the interactive Chat & `@Persist` Inspector UI driven by Rust `dxn-signalr-client` alongside live second Rust peer `bob`. |

### Interactive workflows & implementation highlights

- **Hibernation & zero-wake SignalR pings:** `ChatHubActor` declares `static configuration` with
  `sockets.upgradePath = "/chat"` and `autoResponse` set to SignalR's JSON ping frame
  (`{"type":6}\x1e`). It also registers `ctx.setWebSocketAutoResponse(...)` in the constructor so
  pings are answered at the Cloudflare edge without waking the Durable Object even on the first
  connection.
- **Client-hosted `@Persist` & SQLite Inspector:** Open the **`client-driver`** URL in Aspire to
  view `@Persist` counters (`totalMessages`, `totalConnections`), `activeSockets`, persisted
  `chat_messages` count, and active `room_memberships`. Every chat message, room switch, and `Echo`
  probe executes directly over Rust `dxn-signalr-client` and streams live events via SSE (`/events`).
- **Live second Rust peer (`bob`):** Send messages in `#general` (or mention `stats` / `echo`) to
  trigger live `GetStats` / `Echo` RPC replies from the second connected Rust `dxn-signalr-client`.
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
[client] interactive Rust dxn-signalr-client UI listening at http://127.0.0.1:<client-port> (backend: http://localhost:<actor-port>/chat)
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
| `actor-alert-scheduler` | Pure `AlertSchedulerActor` backend (`GET /` JSON discovery, `/alerts` SignalR WS, `/schedules`, `/health`) via `wrangler dev --local`. |
| `client-build` | Compiles `cf-actor-alerts-client`. |
| `client-driver` | Verifies all 3 alarm modes, then stays **`Running (Healthy)`** on its own `http://localhost:<port>` endpoint hosting the interactive Multi-Alarm Scheduler UI backed by Rust `dxn-signalr-client` and SSE. |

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

- Open the **`client-driver`** URL in Aspire to schedule delayed alarms (seconds), `Date` timestamp
  alarms, or 5-field cron heartbeats (`* * * * *`, `*/2 * * * *`, `*/5 * * * *`) via Rust
  `dxn-signalr-client`.
- Inspect the live `this.alarms.getSchedules()` table with countdowns and cancel individual
  schedules (`POST /api/schedule/cancel` → `CancelSchedule`).
- Watch real-time `AlertFired` and `StatusHeartbeat` SignalR pushes arrive directly over SSE from
  the Rust subscriber, alongside persisted SQLite `fired_alerts` history.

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
[client] interactive Multi-Alarm Scheduler UI listening at http://127.0.0.1:<client-port> (backend: http://localhost:<actor-port>/alerts)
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
| `actor-multi-room-rpc` | Pure `RoomActor` + `DirectoryActor` backend (`GET /` JSON discovery, `/rooms/{room}` SignalR WS, `/directory`, `/health`) via `wrangler dev --local`. |
| `client-build` | Compiles `cf-actor-multi-room-client`. |
| `client-driver` | Connects autonomous Rust peers `alice` (`/rooms/alpha`) and `bob` (`/rooms/beta`), verifies presence, global fan-out, and peer whispers, then stays **`Running (Healthy)`** on its own `http://localhost:<port>` endpoint hosting the Multi-Room RPC Console backed by a switchable Rust `dxn-signalr-client` (`rust-console`). |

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
- **Client-hosted console workflows:** Open the **`client-driver`** URL in Aspire to switch the
  console's Rust `dxn-signalr-client` between `RoomActor` Durable Objects, trigger parallel global
  broadcasts (`AnnounceGlobally`), or whisper `alpha` / `beta` directly and watch `alice` and `bob`
  reply back across Durable Object boundaries via SSE.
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
[client] interactive Multi-Room RPC Console UI listening at http://127.0.0.1:<client-port> (backend: http://localhost:<actor-port>/rooms/{room})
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
| `rust-signalr-do` | Pure Rust `dxn-signalr-cloudflare` (`SignalRHubDO`) Worker (`GET /` JSON discovery, `/hubs/events`, `/health`, generated `BRIDGE_TOKEN`). |
| `actor-order-workflow` | Pure TypeScript `@cloudflare/actors` (`OrderWorkflowActor`) Worker (`GET /` JSON discovery, `/orders`, `/orders/update`, `/health`, dynamic `--var RUST_SIGNALR_URL:<rust-do-url>` and matching `BRIDGE_TOKEN`). |
| `client-build` | Compiles `cf-actor-bridge-client` with the `messagepack` feature enabled. |
| `client-driver` | Verifies dual-protocol (JSON + MessagePack) delivery against both Workers, then stays **`Running (Healthy)`** on its own `http://localhost:<port>` endpoint hosting the Hybrid Order Console driven by both live Rust `dxn-signalr-client` connections. |

### Architecture & data flow

```text
                Browser UI (Pure fetch /api/* + EventSource /events)
                                       |
                                       v
           [ client-driver: Dual-Protocol Rust dxn-signalr-client + Axum UI ]
                    /                                        \
  SignalR WS (JSON + MessagePack)                     REST proxy (/orders, /orders/update)
                  v                                            v
     [ rust-signalr-do: SignalRHubDO ]            [ actor-order-workflow: OrderWorkflowActor ]
       - GET / -> JSON discovery                    - GET / -> JSON discovery
       - /hubs/events/negotiate (0 DO wakes)        - POST /orders & /orders/update -> SQLite
       - /hubs/events WS (JSON + MessagePack)       - @Persist workflow metrics
       - POST /__dispatch publicly -> 403           - alarms.schedule(2, "onOrderFollowUp", ...)
       - POST /internal/bridge/dispatch  <--------------- HubControlCommand (send_group)
         (X-Bridge-Token)                                 via tryN + isErrorRetryable
```

### Interactive workflows

Click the **`client-driver`** endpoint URL in the Aspire Dashboard:

1. **Inspect Dual-Protocol (JSON + MessagePack) Delivery:** Switch between **Both**, **JSON**, and **MessagePack** in the header — both Rust `dxn-signalr-client` sessions stay subscribed to `rust-signalr-do` over `/hubs/events` and stream decoded events over SSE (`/events`).
2. **Submit & update orders:** Create orders (`POST /api/orders` → `OrderWorkflowActor`) to observe immediate `OrderEvent` and 2-second alarm-driven `OrderFollowUp` (`status: "fulfilled"`) frames arrive over both JSON and MessagePack, or update any order's status inline (`POST /api/orders/update`) and watch the live `dispatch_audit` table grow.
3. **Verify security guard & RPC:** Click **PingHub RPC** to invoke `PingHub` over the selected Rust `dxn-signalr-client` protocol(s), and click **Probe /__dispatch (403)** to verify public access to internal DO control routes is strictly blocked (`403 Forbidden`).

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
[client] interactive Hybrid Order Console UI listening at http://127.0.0.1:<client-port> (actor: http://localhost:<actor-port>, rust-do: http://localhost:<rust-do-port>/hubs/events)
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
