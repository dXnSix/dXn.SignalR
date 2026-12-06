# Getting started with the Rust SignalR server

This chapter shows how to add the server crates, define your first hub (using either procedural
macros or the macro-free `HubBuilder`), and host it on Axum or Hyper.

## Installation

All workspace crates are released in lockstep under git tags `vX.Y.Z` (not on crates.io). Pin a
release tag from the [Releases page](https://github.com/dXnSix/dXn.SignalR/releases); see
[Releasing](../releasing.md):

```toml
[dependencies]
dxn-signalr-server = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.2.0", features = ["macros", "messagepack"] }
dxn-signalr-server-tokio = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.2.0", features = ["axum", "messagepack", "tls"] }
```

### Cargo features

| Crate | Feature | Default | Effect |
|---|---|---|---|
| `dxn-signalr-server` | `macros` | on | Re-exports `#[hub]`, `#[hub_method]`, and `#[hub_client]` from `dxn-signalr-macros`. |
| `dxn-signalr-server` | `messagepack` | off | Enables `MessagePackHubProtocol` and MessagePack encoding/decoding. |
| `dxn-signalr-server` | `test-support` | off | Exposes reusable upstream `Specification.Tests` runners (for custom lifetime manager / scaleout adapters). |
| `dxn-signalr-server-tokio` | `axum` | on | Enables `SignalRRouterExt` (`map_hub`, `map_connection_handler`) on `axum::Router`. |
| `dxn-signalr-server-tokio` | `messagepack` | off | Enables MessagePack hub protocol support in the Tokio host. |
| `dxn-signalr-server-tokio` | `tls` | off | Enables `axum::tls::build_tls_acceptor` and `serve_tls_connection` via `rustls` (`ring` provider, ALPN `h2` + `http/1.1`). |

## Option A: Defining a hub with `#[hub]` and `#[hub_client]`

Use `#[hub_client]` on a trait to generate a strongly-typed client proxy (mirroring ASP.NET Core's
`Hub<T>`), and `#[hub]` on an `impl` block to generate `build_hub_descriptor` with compile-time
validation against overloading and generic hub methods:

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    hub, hub_client, protocol::BoxFuture, GroupManager, Hub, HubCallerClients, HubCallerContext,
    ServerError, TypedHubCallerClients,
};

#[hub_client]
pub trait ChatClient {
    #[hub_method("ReceiveMessage")]
    fn receive_message(&self, user: &str, text: &str) -> BoxFuture<'_, Result<(), ServerError>>;
}

pub struct ChatHub;

impl Hub for ChatHub {}

#[hub]
impl ChatHub {
    #[hub_method("SendMessage")]
    pub async fn send_message(
        &self,
        clients: Arc<dyn HubCallerClients>,
        user: String,
        text: String,
    ) -> Result<(), ServerError> {
        let typed = TypedHubCallerClients::<ChatClientProxy>::new(clients);
        typed.all().receive_message(&user, &text).await
    }

    #[hub_method("JoinRoom")]
    pub async fn join_room(
        &self,
        ctx: &HubCallerContext,
        groups: Arc<dyn GroupManager>,
        room: String,
    ) -> Result<(), ServerError> {
        groups.add_to_group(ctx.connection_id(), &room).await
    }
}
```

Then produce the runtime `HubDescriptor` with `ChatHub::build_hub_descriptor("ChatHub", Arc::new(ChatHub))?`.
See [Macros and typed clients](03-macros-and-typed-clients.md) for all supported attributes and
injected parameter types.

## Option B: Defining a hub without macros (`HubBuilder`)

Every server feature is also available through the macro-free `Hub` trait and `HubBuilder`:

```rust
use dxn_signalr_server::{EncodedArg, HubBuilder, HubDescriptor, ServerError};

fn build_echo_hub() -> Result<HubDescriptor, ServerError> {
    Ok(HubBuilder::new("EchoHub")
        .method("Echo", |_ctx, args, _streams| {
            Box::pin(async move {
                let text: String = args
                    .first()
                    .ok_or_else(|| ServerError::InvalidArguments("missing text".into()))?
                    .decode()?;
                Ok(Some(EncodedArg::from(text)))
            })
        })?
        .build())
}
```

## Hosting on Axum (`SignalRRouterExt`)

Mount any `HubConnectionHandler` on an `axum::Router` using `SignalRRouterExt::map_hub`. This
registers `<pattern>`, `<pattern>/negotiate`, and (when `enable_authentication_refresh` is enabled)
`<pattern>/refresh`:

```rust
use std::sync::Arc;
use axum::Router;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg, HubBuilder,
    HubConnectionHandler, HubOptions, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
    SignalRRouterExt,
};

fn build_router() -> Result<Router, dxn_signalr_server::ServerError> {
    let descriptor = Arc::new(
        HubBuilder::new("DemoHub")
            .method("Ping", |_ctx, _args, _streams| {
                Box::pin(async move { Ok(Some(EncodedArg::from("pong"))) })
            })?
            .build(),
    );

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let services = Arc::new(ServiceProvider::new());
    let activator = Arc::new(DefaultHubActivator::new(|| DynamicHub));
    let hub_options = HubOptions::new();

    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        hub_dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        hub_options,
        Arc::new(SystemClock),
    ));

    let manager = Arc::new(HttpConnectionManager::default());
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let mut transport_options = HttpConnectionDispatcherOptions::new();
    transport_options.allow_stateful_reconnects = true;

    Ok(Router::new().map_hub("/hubs/demo", http_dispatcher, handler, transport_options))
}
```

## Hosting directly on Hyper (`SignalRHyperService`)

When you need HTTP/2 Extended `CONNECT` (RFC 8441) WebSockets or direct `rustls` ALPN serving
without Axum, construct a `SignalRHyperService` and pass it to `serve_http1_connection`,
`serve_http2_connection`, or `axum::tls::serve_tls_connection`. See
[Transports and Tokio host](06-transports-and-tokio-host.md#hyper-and-tls-hosting).

## Where to go next

- [Hubs and dispatch](02-hubs-and-dispatch.md) explains `Hub`, `HubCallerContext`, `HubClients`,
  `GroupManager`, `HubContext`, and `HubOptions`.
- [Transports and Tokio host](06-transports-and-tokio-host.md) covers WebSockets, SSE, Long
  Polling, Stateful Reconnect, and `rustls` TLS.
