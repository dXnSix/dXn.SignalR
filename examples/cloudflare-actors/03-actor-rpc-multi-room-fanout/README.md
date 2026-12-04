# 03 — `@cloudflare/actors` Inter-Actor RPC Multi-Room Fan-Out

Full-stack interactive multi-room console built with `@cloudflare/actors` inter-actor RPC (`Actor.get(id)`), coordinating isolated per-room `RoomActor` Durable Object instances with a global `DirectoryActor` for multi-room presence, parallel cross-room SignalR broadcasts, direct room-to-room whispers, a live browser console, and always-running Rust `dxn-signalr-client` peers.

## What this example demonstrates

- **Interactive Multi-Room Presence & Broadcast Console (`GET /`)**: switch between isolated `RoomActor` Durable Objects (`/rooms/<roomId>`), inspect the live `DirectoryActor` global presence table, trigger parallel global broadcasts, and send direct cross-room whispers (zero CDN dependencies).
- **Per-room Durable Object partitioning** via `RoomActor.nameFromRequest` mapping `/rooms/<roomId>` to dedicated `RoomActor` instances (`alpha`, `beta`, `gamma`, `lobby`, or custom).
- **Actor-to-Actor RPC (`DirectoryActor.get("global")`)** updating and querying SQLite-backed presence across rooms.
- **Parallel cross-room SignalR fan-out** from `DirectoryActor.broadcastGlobalAnnouncement` calling `RoomActor.get(roomId).deliverCrossRoomAnnouncement(...)` across every active room.
- **Direct peer-to-peer Actor RPC** from one `RoomActor` to `RoomActor.get(targetRoom).deliverRoomWhisper(...)`.
- **Always-running Rust `dxn-signalr-client` peers** staying **`Running`** in Aspire (`alice` in `/rooms/alpha` and `bob` in `/rooms/beta`) after initial verification — automatically replying via direct cross-room `WhisperRoom` RPC whenever you broadcast globally or whisper `alpha` or `beta` (pass `--once` to exit after verification).

## Run with Aspire

```bash
cd examples/cloudflare-actors/03-actor-rpc-multi-room-fanout
aspire run
```

## Interactive Workflows to Try

Open the `actor-multi-room-rpc` endpoint URL from the Aspire Dashboard in your browser:

1. **Inspect `DirectoryActor` Presence:** View active `RoomActor` instances (`alpha`, `beta`, `gamma`) and live socket counts.
2. **Switch `RoomActor` Instances:** Click **Switch** in the directory table or pick a room chip (`alpha`, `beta`, `gamma`, `lobby`) to reconnect to a separate Durable Object instance and invoke `Identify`.
3. **Fire Parallel Global Announcements:** Submit an announcement in **Parallel Global Broadcast** to see `roomsReached` and `socketsDelivered` from `DirectoryActor`, plus a live cross-room whisper acknowledgment from Rust peer `bob` in `/rooms/beta`.
4. **Send Direct Cross-Room Whispers:** Whisper `alpha` (handled by live Rust peer `alice`) or `beta` (handled by `bob`) and watch their direct peer-to-peer `RoomActor.get(...)` RPC replies arrive in your stream.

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
