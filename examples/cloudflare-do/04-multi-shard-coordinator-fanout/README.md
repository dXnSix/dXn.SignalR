# Example 04: Multi-Shard Coordinator & Global Fan-Out

Global scale-out SignalR over Cloudflare Durable Objects combining `StickyPoolShardRouter` (with interactive shard pinning), `SignalRCoordinatorDO`, `MultiShardCloudflareLifetimeManager`, cross-shard `InvokeAsync`, and external global `CloudflareHubContext`, paired with a dedicated Rust `dxn-signalr-client` interactive console (`signalr-client-demo`) on its own Aspire HTTP endpoint.

## What this demonstrates

- **Pure Cloudflare DO Backend (`cf-multi-shard-fanout`)**: distributes clients across `pool-0`, `pool-1`, `pool-2` during stateless `/negotiate` (with optional `?shard=` or `x-target-shard` pinning), exposing `GET /` JSON metadata, `GET /api/directory`, `POST /admin/announce`, and `/hubs/global`.
- **SQLite shard directory (`SignalRCoordinatorDO`)**: tracks active shards, connections, group-to-shard memberships (`0 -> 1` and `1 -> 0` transitions), and user-to-shard mappings.
- **Parallel cross-shard fan-out**: `All`, `Group`, and `User` calls fan out across peer Durable Objects via internal `/__dispatch`.
- **Cross-shard `InvokeAsync` client results**: a hub method running on one shard invokes a client hosted on a peer DO shard and awaits its typed return value.
- **External global `CloudflareHubContext`**: `POST /admin/announce` pushes system announcements across every shard through the coordinator.

## Run with Aspire

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout
aspire run
```

Aspire launches the pure Cloudflare DO backend (`cf-multi-shard-fanout`) and the interactive Rust `dxn-signalr-client` web UI (`signalr-client-demo` on its own `http://localhost:<port>` endpoint, keeping Rust peers `alice`, `bob`, `carol`, and your interactive client live across shards; pass `--once` to exit after startup verification).

### Try the interactive UI

1. In the Aspire Dashboard, click the **`signalr-client-demo`** HTTP endpoint URL (`GET /`) to open the Multi-Shard Console powered by Rust `dxn-signalr-client`.
2. Pick **`pool-0`**, **`pool-1`**, **`pool-2`**, or **Auto (StickyPool)** and reconnect the Rust client to land on any shard in the pool.
3. Inspect the live **`SignalRCoordinatorDO` SQLite Shard Directory** showing `alice`, `bob`, `carol`, and your interactive Rust client across shards.
4. Click **Ask Peer** on a Rust peer hosted on a *different* shard to trigger cross-shard `InvokeAsync` (`ApproveQuestion`) and see its typed response return across Durable Objects.
5. Trigger **`POST /admin/announce`** to broadcast a global `CloudflareHubContext` `SystemAnnouncement` to all shards simultaneously.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
