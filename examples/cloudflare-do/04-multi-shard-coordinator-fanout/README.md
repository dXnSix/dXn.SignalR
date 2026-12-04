# Example 04: Multi-Shard Coordinator & Global Fan-Out

Global scale-out SignalR over Cloudflare Durable Objects combining `StickyPoolShardRouter`, `SignalRCoordinatorDO`, `MultiShardCloudflareLifetimeManager`, cross-shard `InvokeAsync`, and external global `CloudflareHubContext`.

## What this demonstrates

- **Sticky shard pool (`StickyPoolShardRouter`)**: distributes clients across `pool-0`, `pool-1`, `pool-2` during stateless `/negotiate`, keeping upgrades sticky via HMAC-SHA256 `connectionToken`.
- **SQLite shard directory (`SignalRCoordinatorDO`)**: tracks active shards, connections, group-to-shard memberships (`0 -> 1` and `1 -> 0` transitions), and user-to-shard mappings.
- **Parallel cross-shard fan-out**: `All`, `Group`, and `User` calls fan out across peer Durable Objects via internal `/__dispatch`.
- **Cross-shard `InvokeAsync` client results**: a hub method running on Alice's shard invokes Bob's client on a different DO shard and awaits Bob's typed return value.
- **External global `CloudflareHubContext`**: `POST /admin/announce` pushes system announcements across every shard through the coordinator.

## Run with Aspire

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout
aspire run
```

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/04-multi-shard-coordinator-fanout/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
