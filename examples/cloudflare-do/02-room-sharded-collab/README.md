# Example 02: Room-Sharded Collaborative Workspace

Room/tenant-partitioned Cloudflare Durable Objects using `PathPartitionShardRouter`, SQLite `signalr_groups` sub-channels, and automatic SQLite spill for oversized `HubCallerContext.Items`, paired with a dedicated Rust `dxn-signalr-client` interactive board UI (`signalr-client-demo`) on its own Aspire HTTP endpoint.

## What this demonstrates

- **Pure Cloudflare DO Backend (`cf-room-sharded-collab`)**: routes `/hubs/rooms/{room}` to independent per-room SQLite Durable Objects (`design`, `engineering`, etc.) via `PathPartitionShardRouter` (`GET /` returns JSON metadata; zero static assets).
- **SQLite sub-channels (`signalr_groups`)**: clients join/leave channels inside their room DO; group membership survives DO hibernation.
- **16 KiB attachment limit & transparent SQLite spill (`signalr_connection_items`)**: small per-connection `Items` stay inline in the WebSocket attachment, while larger payloads transparently spill into SQLite and rehydrate automatically on subsequent hub calls.

## Run with Aspire

```bash
cd examples/cloudflare-do/02-room-sharded-collab
aspire run
```

Aspire launches the pure Cloudflare DO backend (`cf-room-sharded-collab`) and the interactive Rust `dxn-signalr-client` web UI (`signalr-client-demo` on its own `http://localhost:<port>` endpoint, keeping Rust peers connected in both `design` and `engineering` rooms; pass `--once` to exit after startup verification).

### Try the interactive UI

1. In the Aspire Dashboard, click the **`signalr-client-demo`** HTTP endpoint URL (`GET /`) to open the collaborative board powered by Rust `dxn-signalr-client`.
2. Switch rooms between **`design`** (where Rust `bob-rust` is live), **`engineering`** (where Rust `carol-rust` is live), or any custom room name — observe strict per-room DO isolation.
3. Join/leave channels (`whiteboard`, `review`, etc.) and publish updates to watch SQLite `signalr_groups` fan-out stream over SSE `/events`.
4. In the **`HubCallerContext.Items` Spill Lab**, save a 48 B inline note vs a 4 KiB or 18 KiB (>16 KiB Cloudflare ceiling) payload via Rust `dxn-signalr-client`, watch the live badge flip to **Spilled to SQLite**, and click **LoadDraft** to verify byte-for-byte rehydration.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/02-room-sharded-collab/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
