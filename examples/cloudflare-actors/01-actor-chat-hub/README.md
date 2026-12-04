# 01 — `@cloudflare/actors` Chat Hub (`ChatHubActor`)

Full-stack interactive SignalR JSON Hub built with Cloudflare's `@cloudflare/actors` library, combining `Actor`, `handler`, `@Persist` state, SQLite schema migrations, WebSocket Hibernation, an interactive browser frontend, and an always-running Rust `dxn-signalr-client` companion.

## What this example demonstrates

- **Interactive Web Frontend (`GET /`)**: dark-mode `@cloudflare/actors` Chat & `@Persist` Inspector served locally via `wrangler dev --assets` with zero CDN dependencies (`/vendor/signalr.min.js` staged from `tools-node`).
- **`Actor` + `handler(ChatHubActor)`** entrypoint with `static configuration` configuring WebSocket hibernation (`upgradePath: "/chat"`) and zero-wake SignalR JSON ping auto-response (`{"type":6}\x1e`).
- **`@Persist` deep-proxied properties** (`stats.totalMessages`, `stats.totalConnections`) automatically stored in `_actor_persist` SQLite storage across hibernation and page reloads.
- **SQLite schema migrations** (`this.storage.migrations` + `this.storage.runMigrations()`) managing `chat_messages` and `room_memberships`.
- **Always-running Rust `dxn-signalr-client` peers (`alice` & `bob`)** staying **`Running`** in Aspire after initial verification to greet browser users, reply to chat messages, and respond to `stats` and `echo` prompts in real time (pass `--once` to exit after verification).

## Run with Aspire

```bash
cd examples/cloudflare-actors/01-actor-chat-hub
aspire run
```

Aspire orchestrates:

1. `actor-pnpm-install` — installs `@cloudflare/actors` and `wrangler` in `actor/`.
2. `actor-chat-hub` — stages `web/` + `/vendor/signalr.min.js` into `artifacts-temp/web-assets/01-actor-chat-hub` and runs `wrangler dev --local --assets ...` on a dynamic port with `/health` check.
3. `client-build` — compiles the Rust `dxn-signalr-client` companion into `artifacts-temp/examples-target`.
4. `client-driver` — verifies `Echo`, `JoinRoom`, `UserJoined`, `SendToRoom`, `ReceiveMessage`, and `@Persist` `GetStats`, then stays **`Running`** as live peers `alice` and `bob` in `#general`.

## Interactive Workflows to Try

Open the `actor-chat-hub` endpoint URL from the Aspire Dashboard in your browser:

1. **Chat live with Rust peers:** Join `#general` (default) — `alice` automatically greets you, and sending messages triggers live replies from `bob`.
2. **Trigger Rust RPC probes via chat:** Click the quick prompt chips (`Ask Bob for stats` or `Trigger Alice echo`) or type `stats` / `echo` to watch the Rust peers invoke `GetStats` / `Echo` and reply in real time.
3. **Inspect `@Persist` & SQLite survival:** Watch `@Persist Messages`, `@Persist Connections`, `Active Sockets`, and `room_memberships` update live, then reload the page to see SQLite chat history and `@Persist` counters survive.
4. **Run the Echo RPC Probe:** Measure round-trip WebSocket latency with the sidebar `Echo(text)` widget or switch rooms (`#cloudflare`, `#rust`).

## Manual checks

```bash
# TypeScript typecheck
cd actor
pnpm install --prefer-offline --no-lockfile
pnpm exec tsc --noEmit

# Rust formatting and lints
cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings

# Aspire AppHost build
cd ../apphost
dotnet build AppHost.csproj
```
