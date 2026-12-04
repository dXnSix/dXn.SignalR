# Example 02: Room-Sharded Collaborative Workspace

Room/tenant-partitioned Cloudflare Durable Objects using `PathPartitionShardRouter`, SQLite `signalr_groups` sub-channels, and automatic SQLite spill for oversized `HubCallerContext.Items`, complete with an interactive collaborative board UI and always-running Rust companion clients.

## What this demonstrates

- **Room/tenant isolation (`PathPartitionShardRouter`)**: `/hubs/rooms/{room}` routes each room to its own independent SQLite Durable Object (`design`, `engineering`, etc.) without a coordinator.
- **SQLite sub-channels (`signalr_groups`)**: clients join/leave channels inside their room DO; group membership survives DO hibernation.
- **16 KiB attachment limit & transparent SQLite spill (`signalr_connection_items`)**: small per-connection `Items` stay inline in the WebSocket attachment, while larger payloads transparently spill into SQLite and rehydrate automatically on subsequent hub calls.

## Run with Aspire

```bash
cd examples/cloudflare-do/02-room-sharded-collab
aspire run
```

Aspire launches the Cloudflare Worker (`cf-room-sharded-collab`) with the interactive frontend staged at `GET /` and keeps the Rust `signalr-client-demo` companion connected live to both `design` and `engineering` rooms (pass `--once` to exit after initial verification).

### Try the interactive UI

1. Open the **`cf-room-sharded-collab`** endpoint URL from the Aspire Dashboard (`GET /`).
2. Switch rooms between **`design`** (where Rust `alice` & `bob` are live), **`engineering`** (where Rust `carol` is live), or any custom room name — observe strict per-room DO isolation.
3. Join/leave channels (`whiteboard`, `review`, etc.) and publish updates to watch SQLite `signalr_groups` fan-out.
4. In the **`HubCallerContext.Items` Spill Lab**, save a 48 B inline note vs a 4 KiB or 18 KiB (>16 KiB Cloudflare ceiling) payload, watch the live badge flip to **Spilled to SQLite**, and click **LoadDraft** to verify byte-for-byte rehydration.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/02-room-sharded-collab/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
