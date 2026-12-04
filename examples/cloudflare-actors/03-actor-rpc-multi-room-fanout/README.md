# 03 — `@cloudflare/actors` Inter-Actor RPC Multi-Room Fan-Out

Full-stack interactive multi-room console pairing a pure Cloudflare `@cloudflare/actors` backend (`RoomActor` + `DirectoryActor` coordinating via typed `Actor.get(id)` RPC) with a client-hosted Multi-Room Presence & Broadcast Console driven directly by Rust `dxn-signalr-client`.

## Architecture

- **`actor-multi-room-rpc` (Pure Cloudflare Actor Backend):** Runs `wrangler dev --local` with no static assets. `GET /` returns a `200 OK` JSON discovery document (`/rooms/{room}`, `/directory`, `/health`), while each `/rooms/<roomId>` maps to an isolated `RoomActor` Durable Object coordinating with `DirectoryActor.get("global")` and sibling `RoomActor.get(targetRoom)` instances.
- **`client-driver` (Rust `dxn-signalr-client` + Interactive Console UI):** Verifies multi-room presence, parallel global fan-out, and direct room-to-room whispers with `alice` (`/rooms/alpha`) and `bob` (`/rooms/beta`), then stays **`Running (Healthy)`** keeping `alice` and `bob` alive as auto-replying peers AND hosting the interactive console UI backed by a third switchable Rust `dxn-signalr-client` (`rust-console` in `/rooms/gamma`) on its own Aspire HTTP endpoint (`GET /`, `/api/state`, `/api/directory`, `/events` SSE, `/api/connect`, `/api/announce`, `/api/whisper`). Pass `--once` to run headless verification and exit.

## Run with Aspire

```bash
cd examples/cloudflare-actors/03-actor-rpc-multi-room-fanout
aspire run
```

## Interactive Workflows to Try

Click the **`client-driver`** endpoint URL in the Aspire Dashboard to open the Multi-Room RPC Console:

1. **Inspect `DirectoryActor` Presence:** View active `RoomActor` instances (`alpha`, `beta`, `gamma`) and live socket counts queried through Rust `dxn-signalr-client`.
2. **Switch `RoomActor` Instances:** Click **Switch** in the directory table or pick a room chip (`alpha`, `beta`, `gamma`, `lobby`) to reconnect the console's Rust `dxn-signalr-client` to a separate Durable Object instance and invoke `Identify`.
3. **Fire Parallel Global Announcements:** Submit an announcement in **Parallel Global Broadcast** (`POST /api/announce` → `AnnounceGlobally`) to see `roomsReached` and `socketsDelivered`, plus a live cross-room whisper acknowledgment from Rust peer `bob` in `/rooms/beta` pushed over SSE.
4. **Send Direct Cross-Room Whispers:** Whisper `alpha` (handled by live Rust peer `alice`) or `beta` (handled by `bob`) via `POST /api/whisper` (`WhisperRoom`) and watch their direct peer-to-peer `RoomActor.get(...)` RPC replies arrive in real time.

## Manual checks

```bash
cd actor
pnpm install --prefer-offline --no-lockfile
pnpm exec tsc --noEmit

cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings

cd ../apphost
dotnet build AppHost.csproj
```
