# 04 — Hybrid `@cloudflare/actors` Domain Actor + Rust `dxn-signalr-cloudflare` (`SignalRHubDO`)

Full-stack polyglot production app pairing two pure Cloudflare Worker backends — a TypeScript `@cloudflare/actors` workflow Worker and a Rust `dxn-signalr-cloudflare` (`SignalRHubDO`) SignalR Worker — with a client-hosted interactive Order Console powered directly by dual-protocol (JSON + MessagePack) Rust `dxn-signalr-client` connections.

## Architecture

1. **`actor-order-workflow` (`actor/` — Pure TypeScript `@cloudflare/actors` Domain Backend)**
   - Runs `wrangler dev --local` with no static assets (`GET /` returns JSON discovery metadata).
   - Manages domain SQLite tables (`orders`, `dispatch_audit`) via `this.storage.migrations` and supports creating (`POST /orders`), updating (`POST /orders/update`), and querying (`GET /orders`) orders.
   - Tracks `@Persist` workflow metrics (`ordersCreated`, `dispatchesSent`, `followUpsFired`).
   - Schedules 2-second follow-up alarms via `this.alarms.schedule(2, "onOrderFollowUp", ...)` and pushes `HubControlCommand` (`send_group`) into `rust-signalr-do` using `tryN` + `isErrorRetryable`.
2. **`rust-signalr-do` (`rust-do/` — Pure Rust `dxn-signalr-cloudflare` Backend)**
   - Runs `wrangler dev --local` with `GET /` returning JSON discovery metadata.
   - Terminates public SignalR WebSockets at `/hubs/events` with full **JSON and MessagePack** support and stateless HMAC-SHA256 `/negotiate`.
   - Strictly rejects public `/__dispatch` and `/__coordinator` with `403 Forbidden`.
   - Accepts token-authenticated `POST /internal/bridge/dispatch` calls from `OrderWorkflowActor` and forwards `HubControlCommand` to `SIGNALR_HUB`'s internal `https://signalr.internal/__dispatch` endpoint.
3. **`client-driver` (`client/` + `web/` — Dual-Protocol Rust `dxn-signalr-client` + Interactive Order Console)**
   - Verifies public `/__dispatch` returns `403 Forbidden`, connects BOTH a **JSON** and a **MessagePack** Rust `dxn-signalr-client` to `/hubs/events`, verifies immediate `OrderEvent` + 2s alarm `OrderFollowUp` on both protocols, then stays **`Running (Healthy)`** serving the interactive Order Console on its own Aspire HTTP endpoint (`GET /`, `/api/state`, `/events` SSE, `/api/orders`, `/api/orders/update`, `/api/topic`, `/api/protocol`, `/api/ping`, `/api/probe-dispatch`). Pass `--once` to run headless verification and exit.

## Run with Aspire

```bash
cd examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do
aspire run
```

## Interactive Workflows to Try

Click the **`client-driver`** endpoint URL in the Aspire Dashboard to open the Hybrid Order Console:

1. **Inspect Dual-Protocol (JSON + MessagePack) Delivery:** Toggle **Both**, **JSON**, or **MessagePack** in the header — both Rust `dxn-signalr-client` instances remain subscribed to `SignalRHubDO` over `/hubs/events` and push tagged frames over SSE (`/events`).
2. **Submit Orders & Watch 2s Workflow Alarms:** Submit an order (`POST /api/orders` → `OrderWorkflowActor`) to watch both JSON and MessagePack `OrderEvent` frames arrive immediately, followed 2 seconds later by the `@cloudflare/actors` alarm-driven `OrderFollowUp` (`status: "fulfilled"`).
3. **Update Order Statuses:** Pick a new status (`packing`, `shipped`, `cancelled`, etc.) in the Orders table and click **Update** (`POST /api/orders/update`) to trigger an immediate `HubControlCommand` fan-out and inspect the new `dispatch_audit` row.
4. **Probe `PingHub` & `/__dispatch` (`403`):** Click **PingHub RPC** to test the active protocol(s) over Rust `dxn-signalr-client`, and click **Probe /__dispatch (403)** to verify the public internal-dispatch security guard.

## Manual checks

```bash
cd actor
pnpm install --prefer-offline --no-lockfile
pnpm exec tsc --noEmit

cd ../rust-do
cargo fmt --check
cargo clippy --target wasm32-unknown-unknown --all-targets -- -D warnings

cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings

cd ../apphost
dotnet build AppHost.csproj
```
