# 03 — `@cloudflare/actors` Inter-Actor RPC Multi-Room Fan-Out

Demonstrates `@cloudflare/actors` inter-actor RPC (`Actor.get(id)`) coordinating isolated per-room `RoomActor` Durable Object instances with a global `DirectoryActor` for multi-room presence, parallel cross-room SignalR broadcasts, and direct room-to-room whispers.

## What this example demonstrates

- **Per-room Durable Object partitioning** via `RoomActor.nameFromRequest` mapping `/rooms/<roomId>` to dedicated `RoomActor` instances (`alpha`, `beta`).
- **Actor-to-Actor RPC (`DirectoryActor.get("global")`)** updating and querying SQLite-backed presence across rooms.
- **Parallel cross-room SignalR fan-out** from `DirectoryActor.broadcastGlobalAnnouncement` calling `RoomActor.get(roomId).deliverCrossRoomAnnouncement(...)` across every active room.
- **Direct peer-to-peer Actor RPC** from `RoomActor("beta")` to `RoomActor.get("alpha").deliverRoomWhisper(...)` triggered from a SignalR hub method.
- **Multi-client `dxn-signalr-client` driver** connecting Alice (`/rooms/alpha`) and Bob (`/rooms/beta`) and proving presence, global fan-out, and peer whisper delivery end to end.

## Run with Aspire

```bash
cd examples/cloudflare-actors/03-actor-rpc-multi-room-fanout
aspire run
```

## Manual checks

```bash
cd actor
pnpm install
pnpm exec tsc --noEmit

cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```
