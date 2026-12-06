---
title: Sharding and HubContext
description: Route connections with ShardRouter, issue zero-DO-wake HMAC-SHA256 negotiate tokens, sanitize edge headers, push via CloudflareHubContext, and fan out with SignalRCoordinatorDO.
group: Scale & Operations
order: 40
---

`dxn-signalr-cloudflare` supports single-shard, room/tenant-partitioned, and horizontally scaled multi-shard topologies through one pluggable `ShardRouter` trait, stateless HMAC-SHA256 `/negotiate` tokens, edge authentication, and `CloudflareHubContext`.

## `ShardRouter` strategies

| Strategy | Behavior | Best for |
|---|---|---|
| `SingleShardRouter::new("default")` | Routes all hub connections to one named Durable Object. | Prototypes, small/medium hubs, single-room apps. |
| `PathPartitionShardRouter::new("/hubs/rooms/", "lobby")` | Extracts the path segment after the prefix (or `?shard=` / `?room=` / `?tenant=`) and routes to that named DO shard. | Multi-tenant SaaS, chat rooms, game lobbies, collaborative docs. |
| `StickyPoolShardRouter::new("pool", 16)` | Round-robins `/negotiate` across `pool-0`..`pool-15`; the signed `connectionToken` pins the WebSocket upgrade to that exact shard. | Horizontally scaled global hubs paired with `SignalRCoordinatorDO`. |

```rust
use std::sync::Arc;
use dxn_signalr_cloudflare::{
    ConnectionTokenSigner, CorsConfig, EdgeWorkerRouter, JwtHs256Validator,
    PathPartitionShardRouter, StickyPoolShardRouter,
};

fn build_sharded_routers(
    token_secret: &[u8],
    jwt_secret: &[u8],
) -> Result<(EdgeWorkerRouter, EdgeWorkerRouter), dxn_signalr_cloudflare::CloudflareError> {
    let room_router = EdgeWorkerRouter::new(
        ConnectionTokenSigner::new(token_secret.to_vec())?,
        Arc::new(PathPartitionShardRouter::new("/hubs/rooms/", "lobby")),
    )
    .with_auth(Arc::new(JwtHs256Validator::new(jwt_secret.to_vec(), true)), true)
    .with_cors(CorsConfig::default());

    let pool_router = EdgeWorkerRouter::new(
        ConnectionTokenSigner::new(token_secret.to_vec())?,
        Arc::new(StickyPoolShardRouter::new("chat-shard", 8)),
    )
    .with_cors(CorsConfig::default());

    Ok((room_router, pool_router))
}
```

## Stateless HMAC-SHA256 `/negotiate` tokens

`ConnectionTokenSigner` signs a compact `ConnectionTokenPayload` (`shard_id`, `conn_id`, `user_id`, `auth_type`, `claims`, `exp_ms`, `hub_path`) with HMAC-SHA256 (`DEFAULT_TOKEN_TTL_MS = 60_000` ms):

- `POST <hub>/negotiate` completes **100% at the Edge Worker with zero Durable Object wake-ups**.
- On WebSocket upgrade (`?id=<connectionToken>`), `EdgeWorkerRouter` verifies the signature in constant time, checks expiration and `hub_path`, and routes directly to `shard_id`.
- `skipNegotiation` direct upgrades are also supported: `EdgeWorkerRouter` resolves the shard and mints a fresh connection ID on the spot.

## Edge authentication and header sanitization

Authenticate callers at the Edge Worker before waking any Durable Object using `EdgeAuthValidator` (`AllowAnonymousValidator`, `StaticBearerValidator`, `JwtHs256Validator`, or a custom validator using `extract_bearer_or_query_token`):

- Unauthenticated or invalid requests receive `401 Unauthorized` at the edge at zero DO cost.
- `sanitize_and_inject_headers` **strips every client-supplied `x-signalr-*` header** before injecting verified `x-signalr-connection-id`, `x-signalr-user-id`, `x-signalr-auth-type`, `x-signalr-claims`, `x-signalr-shard-id`, and `x-signalr-hub-path` headers.

:::danger Block internal control paths publicly
Never expose `/__dispatch` or `/__coordinator` to the public internet. `EdgeWorkerRouter` rejects requests matching `is_internal_dispatch_path` with `403 Forbidden`; always run the same check at the top of custom `#[event(fetch)]` handlers before custom route matching.
:::

## External `CloudflareHubContext`

Push messages into connected SignalR clients from external Workers, Cloudflare Queues consumers, Cron Triggers, or webhooks using `CloudflareHubContext`:

- **Single shard:** `CloudflareHubContext::for_shard(client, "room-42")` (on `wasm32`: `CloudflareHubContext::for_partition(&env, "SIGNALR_HUB", "room-42")`).
- **Global multi-shard fan-out:** `CloudflareHubContext::global(client)` (on `wasm32`: `CloudflareHubContext::global_from_env(&env, "SIGNALR_HUB", "SIGNALR_COORDINATOR")`).

```rust
use std::sync::Arc;
use dxn_signalr_cloudflare::{CloudflareHubContext, DoShardClient};
use dxn_signalr_server::{ClientProxy, EncodedArg, ServerError};

async fn push_room_announcement(
    shard_client: Arc<dyn DoShardClient>,
    room: &str,
    text: &str,
) -> Result<(), ServerError> {
    let cf_ctx = CloudflareHubContext::for_shard(shard_client, room);
    let hub_ctx = cf_ctx.as_hub_context::<()>();
    hub_ctx
        .clients()
        .all()
        .send_core("Announcement", &[EncodedArg::from(text)])
        .await
}
```

## Multi-shard fan-out (`SignalRCoordinatorDO`)

When connections in the same group or belonging to the same user span multiple DO shards:

1. Construct `SignalRHubDoCore::with_multi_shard(...)` with a `WorkerShardClient` bound to `"SIGNALR_HUB"` and `Some("SIGNALR_COORDINATOR")`.
2. Export `SignalRCoordinatorDO` wrapping `SignalRCoordinatorCore` and register it in `wrangler.toml` under `[[migrations]] new_sqlite_classes`.
3. `MultiShardCloudflareLifetimeManager` reports only `0 -> 1` and `1 -> 0` local group and user transitions to `SignalRCoordinatorDO` (stored durably in coordinator SQLite).
4. Cross-shard `All`, `AllExcept`, `Group`, `GroupExcept`, `Groups`, `User`, `Users`, `Clients`, and `InvokeAsync` fan out in parallel (`join_all`) strictly to the shards hosting target recipients.

Next: [Testing and deployment](./testing-and-deployment.md) or run [Example 04 — Multi-shard coordinator fan-out](../examples/cloudflare-do-examples.md#04--multi-shard-coordinator--global-fan-out-04-multi-shard-coordinator-fanout).
