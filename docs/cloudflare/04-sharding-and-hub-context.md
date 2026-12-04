# Sharding and `CloudflareHubContext`

`dxn-signalr-cloudflare` supports three deployment topologies through one pluggable `ShardRouter`
trait, stateless HMAC-SHA256 `/negotiate` tokens, edge authentication with header sanitization,
external `CloudflareHubContext` broadcasting, and multi-shard global fan-out via
`SignalRCoordinatorDO`.

## `ShardRouter` strategies

Configure `EdgeWorkerRouter` with any implementation of `ShardRouter`:

| Strategy | Behavior | Best for |
|---|---|---|
| `SingleShardRouter::new("default")` | Routes all connections for a hub to one named Durable Object instance. | Small/medium hubs, prototypes, single-room hubs. |
| `PathPartitionShardRouter::new("/hubs/sharded/", "default")` | Extracts the path segment after the prefix (or `?shard=` / `?room=` / `?tenant=` query parameter) and routes to that named DO shard. | Multi-tenant SaaS, chat rooms, game lobbies, collaborative documents. |
| `StickyPoolShardRouter::new("pool", 16)` | Round-robins new `/negotiate` calls across `pool-0`..`pool-15`; the signed `connectionToken` pins the subsequent WebSocket upgrade to that exact shard. | Horizontally scaled global hubs paired with `SignalRCoordinatorDO`. |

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

`ConnectionTokenSigner` signs a compact `ConnectionTokenPayload` (`{ shard_id, conn_id, user_id,
auth_type, claims, exp_ms, hub_path }`) using HMAC-SHA256 (`DEFAULT_TOKEN_TTL_MS = 60_000` ms):

- `POST <hub>/negotiate` completes **100% at the Edge Worker with zero Durable Object wake-ups**.
- When the client opens the WebSocket with `?id=<connectionToken>`, `EdgeWorkerRouter` verifies
  the signature in constant time, checks expiration and `hub_path`, and forwards the upgrade
  directly to the embedded `shard_id`.
- `skipNegotiation` direct WebSocket upgrades are also supported: `EdgeWorkerRouter` runs
  `ShardRouter::resolve_shard` and mints a fresh connection ID on the spot.

## Edge authentication and `X-SignalR-*` header sanitization

Authenticate requests at the Edge Worker **before** waking any Durable Object using
`EdgeAuthValidator` (`AllowAnonymousValidator`, `StaticBearerValidator`, `JwtHs256Validator`, or a
custom validator reading `extract_bearer_or_query_token`):

- Unauthenticated or invalid requests receive `401 Unauthorized` at the edge without touching DO
  compute or storage.
- Before forwarding a WebSocket upgrade to a Durable Object, `sanitize_and_inject_headers`
  **strips every client-supplied `x-signalr-*` header** so external callers cannot spoof
  `x-signalr-connection-id`, `x-signalr-user-id`, `x-signalr-auth-type`, `x-signalr-claims`,
  `x-signalr-shard-id`, or `x-signalr-hub-path`, and then injects only the edge-verified values.

## Blocking `/__dispatch` and `/__coordinator` publicly

Internal Durable Object control endpoints (`https://signalr.internal/__dispatch` and
`https://signalr.internal/__coordinator`) must **never** be reachable from the public internet:

- `EdgeWorkerRouter` automatically rejects public requests matching `is_internal_dispatch_path`
  with `403 Forbidden`.
- Always check `if is_internal_dispatch_path(&path) { return Response::error("Forbidden", 403); }`
  at the top of custom `#[event(fetch)]` entrypoints before any custom route matching.

## External `CloudflareHubContext`

Push messages into connected SignalR clients from external Workers, Cloudflare Queues consumers,
Cron Triggers, or REST API endpoints using `CloudflareHubContext`:

- **Single shard:** `CloudflareHubContext::for_shard(client, "room-42")` (or on `wasm32`:
  `CloudflareHubContext::for_partition(&env, "SIGNALR_HUB", "room-42")`).
- **Global multi-shard fan-out:** `CloudflareHubContext::global(client)` (or on `wasm32`:
  `CloudflareHubContext::global_from_env(&env, "SIGNALR_HUB", "SIGNALR_COORDINATOR")`).

`CloudflareHubContext` implements `dxn_signalr_server::HubLifetimeManager` and provides
`.as_hub_context::<H>()` to expose the standard `HubContext` API (`clients().all()`, `.group(...)`,
`.user(...)`, `.client(...)`):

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

## Multi-shard fan-out (`SignalRCoordinatorDO` & `MultiShardCloudflareLifetimeManager`)

When clients in the same group or belonging to the same user span multiple Durable Object shards:

1. Construct `SignalRHubDoCore::with_multi_shard(...)` passing a `WorkerShardClient` bound to both
   `"SIGNALR_HUB"` and `Some("SIGNALR_COORDINATOR")`.
2. Export `SignalRCoordinatorDO` wrapping `SignalRCoordinatorCore` in your Worker crate and declare
   it in `wrangler.toml` under `[[migrations]] new_sqlite_classes`.
3. `MultiShardCloudflareLifetimeManager` registers connections and reports only `0 -> 1` and
   `1 -> 0` local group/user transitions to `SignalRCoordinatorDO` (kept durably in coordinator
   SQLite).
4. Cross-shard `All`, `AllExcept`, `Group`, `GroupExcept`, `Groups`, `User`, `Users`, `Clients`,
   and `InvokeAsync` fan out in parallel (`join_all`) strictly to the shards hosting target
   recipients.
