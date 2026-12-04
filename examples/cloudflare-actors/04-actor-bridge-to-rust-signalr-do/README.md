# 04 — Hybrid `@cloudflare/actors` Domain Actor + Rust `dxn-signalr-cloudflare` (`SignalRHubDO`)

Production polyglot architecture pairing a TypeScript `@cloudflare/actors` Worker (owning business workflows, SQLite migrations, `@Persist` metrics, retry utilities, and multi-alarms) with a Rust `dxn-signalr-cloudflare` (`SignalRHubDO`) Worker (owning high-throughput JSON + MessagePack SignalR WebSocket hibernation).

## Architecture

1. **`actor/` (`OrderWorkflowActor` — TypeScript `@cloudflare/actors`)**
   - Manages domain SQLite tables (`orders`, `dispatch_audit`) via `this.storage.migrations`.
   - Tracks `@Persist` workflow metrics (`ordersCreated`, `dispatchesSent`, `followUpsFired`).
   - Schedules delayed follow-up work via `this.alarms.schedule(2, "onOrderFollowUp", ...)`.
   - Pushes `HubControlCommand` messages (`send_group`) into the Rust SignalR Worker using `@cloudflare/actors` `tryN` + `isErrorRetryable`.
2. **`rust-do/` (`SignalRHubDO` — Rust `dxn-signalr-cloudflare`)**
   - Terminates public SignalR WebSockets at `/hubs/events` with full **JSON and MessagePack** support and stateless HMAC-SHA256 `/negotiate`.
   - Strictly rejects public `/__dispatch` and `/__coordinator` with `403 Forbidden`.
   - Accepts token-authenticated `POST /internal/bridge/dispatch` calls from the Actor Worker and forwards `HubControlCommand` to `SIGNALR_HUB`'s internal `https://signalr.internal/__dispatch` endpoint.
3. **`client/` (`dxn-signalr-client` with `messagepack` feature)**
   - Verifies public `/__dispatch` returns `403 Forbidden`.
   - Connects both a **JSON** client and a **MessagePack** client to `/hubs/events`.
   - Submits an order to `OrderWorkflowActor` and verifies both clients receive the immediate `OrderEvent` and the alarm-driven `OrderFollowUp`.

## Run with Aspire

```bash
cd examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do
aspire run
```

## Manual checks

```bash
cd actor
pnpm install
pnpm exec tsc --noEmit

cd ../rust-do
cargo fmt --check
cargo clippy --target wasm32-unknown-unknown --all-targets -- -D warnings

cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```
