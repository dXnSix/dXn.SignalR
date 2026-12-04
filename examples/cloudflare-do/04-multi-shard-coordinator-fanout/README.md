# Example 04: Multi-Shard Coordinator & Global Fan-Out

Global scale-out SignalR over Cloudflare Durable Objects combining `StickyPoolShardRouter` (with interactive shard pinning), `SignalRCoordinatorDO`, `MultiShardCloudflareLifetimeManager`, cross-shard `InvokeAsync`, and external global `CloudflareHubContext`, complete with an interactive Multi-Shard Console and always-running Rust clients across all 3 shards.

## What this demonstrates

- **Sticky & selectable shard pool**: distributes clients across `pool-0`, `pool-1`, `pool-2` during stateless `/negotiate` (or lets the browser UI pin `?shard=pool-0|pool-1|pool-2`), keeping upgrades sticky via HMAC-SHA256 `connectionToken`.
- **SQLite shard directory (`SignalRCoordinatorDO`)**: tracks active shards, connections, group-to-shard memberships (`0 -> 1` and `1 -> 0` transitions), and user-to-shard mappings, surfaced live via `GET /api/directory`.
- **Parallel cross-shard fan-out**: `All`, `Group`, and `User` calls fan out across peer Durable Objects via internal `/__dispatch`.
- **Cross-shard `InvokeAsync` client results**: a hub method running on one shard invokes a client hosted on a peer DO shard and awaits its typed return value.
- **External global `CloudflareHubContext`**: `POST /admin/announce` pushes system announcements across every shard through the coordinator.

## Run with Aspire

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout
aspire run
```

Aspire launches `cf-multi-shard-fanout` with the interactive console at `GET /` and keeps Rust peers `alice`, `bob`, and `carol` connected live across `pool-0`, `pool-1`, and `pool-2` (pass `--once` to exit after initial verification).

### Try the interactive UI

1. Open the **`cf-multi-shard-fanout`** endpoint URL from the Aspire Dashboard (`GET /`).
2. Pick **`pool-0`**, **`pool-1`**, **`pool-2`**, or **Auto (StickyPool)** in the shard selector and reconnect to land on any shard in the pool.
3. Inspect the live **`SignalRCoordinatorDO` SQLite Shard Directory** showing `alice`, `bob`, `carol`, and your browser session across shards.
4. Click **Ask Peer** on a Rust client hosted on a *different* shard to trigger cross-shard `InvokeAsync` (`ApproveQuestion`) and see its typed response return across Durable Objects.
5. Trigger **`POST /admin/announce`** to broadcast a global `CloudflareHubContext` `SystemAnnouncement` to all shards simultaneously.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
