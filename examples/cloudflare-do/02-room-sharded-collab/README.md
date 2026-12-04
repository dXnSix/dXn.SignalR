# Example 02: Room-Sharded Collaborative Workspace

Room/tenant-partitioned Cloudflare Durable Objects using `PathPartitionShardRouter`, SQLite `signalr_groups` sub-channels, and automatic SQLite spill for oversized `HubCallerContext.Items`.

## What this demonstrates

- **Room/tenant isolation (`PathPartitionShardRouter`)**: `/hubs/rooms/{room}` routes each room to its own independent SQLite Durable Object (`design`, `engineering`, etc.) without a coordinator.
- **SQLite sub-channels (`signalr_groups`)**: clients join/leave channels inside their room DO; group membership survives DO hibernation.
- **16 KiB attachment limit & transparent SQLite spill (`signalr_connection_items`)**: small per-connection `Items` stay inline in the WebSocket attachment, while larger payloads transparently spill into SQLite and rehydrate automatically on subsequent hub calls.

## Run with Aspire

```bash
cd examples/cloudflare-do/02-room-sharded-collab
aspire run
```

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/02-room-sharded-collab/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
