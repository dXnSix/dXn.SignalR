# 04 — Hybrid `@cloudflare/actors` Domain Actor + Rust `dxn-signalr-cloudflare` (`SignalRHubDO`)

Full-stack polyglot production app pairing a TypeScript `@cloudflare/actors` Worker (owning business workflows, SQLite migrations, `@Persist` metrics, retry utilities, multi-alarms, and the interactive Order Console UI) with a Rust `dxn-signalr-cloudflare` (`SignalRHubDO`) Worker (owning high-throughput JSON + MessagePack SignalR WebSocket hibernation) and an always-running dual-protocol Rust `dxn-signalr-client` companion.

## Architecture

1. **`actor/` + `web/` (`OrderWorkflowActor` — TypeScript `@cloudflare/actors` + Interactive Order Console)**
   - Serves the interactive Hybrid Order Console at `GET /` via `wrangler dev --assets` (zero CDN dependencies: stages `/vendor/signalr.min.js` and `/vendor/signalr-protocol-msgpack.min.js`).
   - Exposes `GET /api/config` so the browser discovers the dynamic Aspire URL of `rust-signalr-do`.
   - Manages domain SQLite tables (`orders`, `dispatch_audit`) via `this.storage.migrations` and supports both creating (`POST /orders`) and updating (`POST /orders/update`) orders.
   - Tracks `@Persist` workflow metrics (`ordersCreated`, `dispatchesSent`, `followUpsFired`).
   - Schedules 2-second follow-up alarms via `this.alarms.schedule(2, "onOrderFollowUp", ...)` and pushes `HubControlCommand` (`send_group`) into the Rust SignalR Worker using `tryN` + `isErrorRetryable`.
2. **`rust-do/` (`SignalRHubDO` — Rust `dxn-signalr-cloudflare`)**
   - Terminates public SignalR WebSockets at `/hubs/events` with full **JSON and MessagePack** support and stateless HMAC-SHA256 `/negotiate`.
   - Strictly rejects public `/__dispatch` and `/__coordinator` with `403 Forbidden` (with CORS headers so the browser security probe displays `HTTP 403` cleanly).
   - Accepts token-authenticated `POST /internal/bridge/dispatch` calls from `OrderWorkflowActor` and forwards `HubControlCommand` to `SIGNALR_HUB`'s internal `https://signalr.internal/__dispatch` endpoint.
3. **`client/` (`dxn-signalr-client` with `messagepack` feature)**
   - Verifies public `/__dispatch` returns `403 Forbidden`, connects both a **JSON** and a **MessagePack** client to `/hubs/events`, verifies immediate `OrderEvent` + alarm-driven `OrderFollowUp`, and then stays **`Running`** in Aspire continuously logging dual-protocol events for every order submitted or updated in the browser (pass `--once` to exit after verification).

## Run with Aspire

```bash
cd examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do
aspire run
```

## Interactive Workflows to Try

Open the `actor-order-workflow` endpoint URL from the Aspire Dashboard in your browser:

1. **Toggle JSON vs MessagePack Live:** Switch between **JSON** and **MessagePack** in the top bar — the browser reconnects to the Rust `SignalRHubDO` over `/hubs/events` using either JSON text frames or binary `MessagePackHubProtocol` frames.
2. **Submit Orders & Watch 2s Workflow Alarms:** Submit an order (`POST /orders`) to watch the immediate `OrderEvent` arrive over your selected wire protocol, followed 2 seconds later by the `@cloudflare/actors` alarm-driven `OrderFollowUp` (`status: "fulfilled"`) — simultaneously logged by both the JSON and MessagePack Rust clients in Aspire!
3. **Update Order Statuses:** Pick a new status (`packing`, `shipped`, `cancelled`, etc.) in the Orders table and click **Update** (`POST /orders/update`) to trigger an immediate `HubControlCommand` fan-out and inspect the new `dispatch_audit` row.
4. **Probe `PingHub` & `/__dispatch` (`403`):** Click **PingHub RPC** to test the Rust DO over the active protocol, and click **Probe /__dispatch (403)** to verify the public internal-dispatch security guard live from the browser.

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
