# Hubs and dispatch

This chapter covers the hub lifecycle trait, caller context, client proxies, groups, out-of-band
`HubContext` broadcasts, hub activation, `HubOptions` defaults, and lifetime management.

## The `Hub` trait

Every hub implements `dxn_signalr_server::Hub`. All three lifecycle hooks have default no-op
implementations:

- `on_connected(&self, ctx: &HubMethodContext)` — runs after the SignalR handshake succeeds and the
  connection is registered with the `HubLifetimeManager`.
- `on_disconnected(&self, ctx: &HubMethodContext, error: Option<ServerError>)` — runs once when the
  connection terminates (whether cleanly or with a transport/protocol error).
- `on_authentication_refreshed(&self, ctx: &HubMethodContext)` — runs when a client refreshes its
  credentials via `POST <pattern>/refresh`.

For hubs defined exclusively through `HubBuilder` without custom lifecycle hooks, use the built-in
unit struct `DynamicHub`.

```rust
use dxn_signalr_server::{protocol::BoxFuture, EncodedArg, Hub, HubMethodContext, ServerError};

#[derive(Default)]
pub struct GreetingHub;

impl Hub for GreetingHub {
    fn on_connected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            ctx.clients
                .caller()
                .send_core("Welcome", &[EncodedArg::from(ctx.context.connection_id())])
                .await
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
        error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            log::info!(
                "disconnected {}: {:?}",
                ctx.context.connection_id(),
                error.map(|e| e.to_string())
            );
            Ok(())
        })
    }
}
```

## `HubCallerContext`

`ctx.context` (`HubCallerContext`) mirrors ASP.NET Core's `HubCallerContext`:

| Method | Meaning |
|---|---|
| `connection_id()` | Public SignalR connection ID (`&str`). |
| `user_identifier()` | Resolved `UserIdentifier` from `UserIdProvider` (`Option<String>`). |
| `user()` | Bound `ClaimsPrincipal` (anonymous or authenticated). |
| `get_item(key)` / `set_item(key, value)` / `remove_item(key)` | Per-connection JSON key-value bag (`HubCallerContext.Items`). On Cloudflare DO, large maps automatically spill to SQLite. |
| `features()` / `get_http_context()` | Access to `FeatureCollection` and `HttpContextFeature` (path, headers, query). |
| `connection_aborted()` | `CancellationToken` signaled when the transport drops or `abort()` is called. |
| `abort()` | Immediately terminates the connection. |

## `HubClients`, `HubCallerClients`, and `GroupManager`

Inside a hub invocation, `ctx.clients` (`Arc<dyn HubCallerClients>`) targets connected clients:

- **Caller-relative:** `caller()`, `others()`, `others_in_group(group)`
- **Broadcast & exclusion:** `all()`, `all_except(excluded_ids)`
- **Direct & multi-target:** `client(connection_id)` (returns `Arc<dyn SingleClientProxy>`),
  `clients(connection_ids)`
- **Groups:** `group(name)`, `groups(names)`, `group_except(name, excluded_ids)`
- **Users:** `user(user_id)`, `users(user_ids)`

Manage group memberships via `ctx.groups` (`Arc<dyn GroupManager>`):
`add_to_group(connection_id, group_name)` and `remove_from_group(connection_id, group_name)`.
Memberships are automatically cleaned up when a connection disconnects.

## Out-of-band broadcasts (`HubContext` & `TypedHubContext`)

Share a `HubContext` (or strongly-typed `TypedHubContext<TClient>`) with background tasks, queue
consumers, or regular Axum HTTP handlers to push messages outside a hub method call:

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    ClientProxy, DefaultHubLifetimeManager, EncodedArg, HubContext, ServerError,
};

async fn broadcast_alert(lifetime: Arc<DefaultHubLifetimeManager>) -> Result<(), ServerError> {
    let hub_context = HubContext::<()>::new(lifetime);
    hub_context
        .clients()
        .all()
        .send_core("Alert", &[EncodedArg::from("deployment complete")])
        .await
}
```

`HubContext` also exposes `.groups()` (`Arc<dyn GroupManager>`) for managing memberships outside a
hub invocation.

## `HubActivator` and `ServiceProvider`

ASP.NET Core activates a hub per invocation. `DefaultHubActivator::new(|| MyHub::new(...))` (or
`DefaultHubActivator::<MyHub>::default()` when `MyHub: Default`) creates a fresh hub instance per
invocation or lifecycle event, and `DefaultHubActivator` calls `Hub::dispose()` on drop.

`ServiceProvider` provides lightweight typed dependency lookup (`register_arc` / `get::<T>()`)
available in `HubMethodContext::services`, `HubInvocationContext::service_provider`, and
`HubLifetimeContext::service_provider`.

## `HubOptions` defaults

`HubOptions::new()` (and `HubOptions::default()`) matches ASP.NET Core SignalR defaults verbatim:

| Field | Constant | Default |
|---|---|---|
| `handshake_timeout` | `DEFAULT_HANDSHAKE_TIMEOUT` | `15s` |
| `keep_alive_interval` | `DEFAULT_KEEP_ALIVE_INTERVAL` | `15s` |
| `client_timeout_interval` | `DEFAULT_CLIENT_TIMEOUT_INTERVAL` | `30s` |
| `maximum_receive_message_size` | `DEFAULT_MAXIMUM_RECEIVE_MESSAGE_SIZE` | `Some(32_768)` (32 KiB) |
| `enable_detailed_errors` | — | `Some(false)` |
| `stream_buffer_capacity` | `DEFAULT_STREAM_BUFFER_CAPACITY` | `Some(10)` |
| `maximum_parallel_invocations_per_client` | `DEFAULT_MAXIMUM_PARALLEL_INVOCATIONS_PER_CLIENT` | `1` |
| `stateful_reconnect_buffer_size` | `DEFAULT_STATEFUL_RECONNECT_BUFFER_SIZE` | `100_000` bytes |

`enable_detailed_errors`: when `false` (default), non-`HubException` internal errors are masked to
the standard ASP.NET Core client message (`"An unexpected error occurred invoking '<method>' on the server."`).
`ServerError::Hub(HubException::new(...))` messages are always forwarded to the client.

## `DefaultHubLifetimeManager` and `SerializedHubMessage`

`DefaultHubLifetimeManager` tracks live connections in `HubConnectionStore` and group memberships
in `HubGroupList` (supporting concurrent multi-connection broadcasts and user/group routing).

When broadcasting to multiple connections, `SerializedHubMessage` lazily serializes the
`ServerHubMessage` **once per distinct hub protocol** (e.g., once for JSON and once for
MessagePack) and caches the resulting `SerializedFrame` across all recipients sharing that
protocol. Custom scaleout backends implementing `HubLifetimeManager` get the same protocol-level
deduplication automatically.
