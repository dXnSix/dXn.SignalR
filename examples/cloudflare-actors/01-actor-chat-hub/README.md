# 01 — `@cloudflare/actors` Chat Hub (`ChatHubActor`)

Production SignalR JSON Hub built with Cloudflare's `@cloudflare/actors` library, combining `Actor`, `handler`, `@Persist` state, SQLite schema migrations, and WebSocket Hibernation with a live Rust `dxn-signalr-client` driver.

## What this example demonstrates

- **`Actor` + `handler(ChatHubActor)`** entrypoint with `static configuration` configuring WebSocket hibernation (`upgradePath: "/chat"`) and zero-wake SignalR JSON ping auto-response (`{"type":6}\x1e`).
- **`@Persist` deep-proxied properties** (`stats.totalMessages`, `stats.totalConnections`) automatically stored in `_actor_persist` SQLite storage across hibernation and evictions.
- **SQLite schema migrations** (`this.storage.migrations` + `this.storage.runMigrations()`) managing `chat_messages` and `room_memberships`.
- **ASP.NET Core SignalR JSON v1 wire protocol** (`POST /chat/negotiate`, `{}\x1e` handshake, `0x1e` record framing, `Invocation` / `Completion`, room broadcasts).
- **Live `dxn-signalr-client` driver** connecting two Rust clients (`alice` and `bob`), joining room `"general"`, verifying `Echo`, `UserJoined`, `ReceiveMessage`, and `@Persist` `GetStats`.

## Run with Aspire

```bash
cd examples/cloudflare-actors/01-actor-chat-hub
aspire run
```

Aspire orchestrates:

1. `actor-pnpm-install` — installs `@cloudflare/actors` and `wrangler` in `actor/`.
2. `actor-chat-hub` — runs `wrangler dev --local` on a dynamically allocated port with `/health` check.
3. `client-build` — compiles the Rust `dxn-signalr-client` driver into `artifacts-temp/examples-target`.
4. `client-driver` — runs the Rust driver against `SIGNALR_URL` and verifies end-to-end SignalR communication.

## Manual checks

```bash
# TypeScript typecheck
cd actor
pnpm install
pnpm exec tsc --noEmit

# Rust formatting and lints
cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```
