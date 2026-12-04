# 01 — `@cloudflare/actors` Chat Hub (`ChatHubActor`)

Full-stack interactive SignalR JSON Hub pairing a pure Cloudflare `@cloudflare/actors` backend (`Actor`, `handler`, `@Persist` state, SQLite schema migrations, WebSocket Hibernation) with a client-hosted interactive web UI powered directly by Rust `dxn-signalr-client`.

## Architecture

- **`actor-chat-hub` (Pure Cloudflare Actor Backend):** Runs `wrangler dev --local` with zero static-asset bundling. `GET /` returns a `200 OK` JSON discovery document (`/chat`, `/stats`, `/health`), while `ChatHubActor` owns SignalR WebSocket hibernation, zero-wake JSON ping auto-response (`{"type":6}\x1e`), `@Persist` counters, and SQLite tables (`chat_messages`, `room_memberships`).
- **`client-driver` (Rust `dxn-signalr-client` + Interactive UI):** Connects two live Rust `dxn-signalr-client` peers (`alice` driving the interactive UI and `bob` as the live second peer), verifies `Echo`, `JoinRoom`, `UserJoined`, `SendToRoom`, `ReceiveMessage`, and `@Persist` `GetStats`, then stays **`Running (Healthy)`** serving the interactive browser UI on its own Aspire HTTP endpoint (`GET /`, `/api/state`, `/events` SSE, `/api/join`, `/api/send`, `/api/echo`, `/api/stats`, `/api/reconnect`). Pass `--once` to run headless verification and exit.

## Run with Aspire

```bash
cd examples/cloudflare-actors/01-actor-chat-hub
aspire run
```

Aspire orchestrates:

1. `actor-pnpm-install` — installs `@cloudflare/actors` and `wrangler` in `actor/`.
2. `actor-chat-hub` — runs the pure `ChatHubActor` backend (`wrangler dev --local`) on a dynamic port with `/health` check (`GET /` returns JSON).
3. `client-build` — compiles the Rust `dxn-signalr-client` app into `artifacts-temp/examples-target`.
4. `client-driver` — exposes its own clickable `http://localhost:<port>` endpoint in Aspire Dashboard hosting the interactive Chat & `@Persist` Inspector UI backed by live `dxn-signalr-client` WebSockets.

## Interactive Workflows to Try

Click the **`client-driver`** endpoint URL in the Aspire Dashboard to open the interactive UI:

1. **Chat live via Rust `dxn-signalr-client` with live peer `bob`:** Send messages in `#general` — your browser calls the local Rust client (`POST /api/send`), which invokes `SendToRoom` over SignalR WebSockets and streams `ReceiveMessage` back over SSE (`/events`), triggering live replies from the second Rust peer `bob`.
2. **Trigger Rust RPC probes via chat:** Click the quick prompt chips (`Ask Bob for stats` or `Trigger Bob echo`) or type `stats` / `echo` to watch `bob` invoke `GetStats` / `Echo` and reply in real time.
3. **Inspect `@Persist` & SQLite survival:** Watch `@Persist Messages`, `@Persist Connections`, `Active Sockets`, and `room_memberships` update live, switch rooms (`#cloudflare`, `#rust`), or click **Reconnect Rust Client** to see SQLite chat history and `@Persist` counters survive.
4. **Run the Echo RPC Probe:** Measure round-trip WebSocket latency from the Rust client with the sidebar `Echo(text)` widget.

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
