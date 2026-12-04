# SignalR server (Rust Tokio)

`dxn-signalr-server`, `dxn-signalr-macros`, and `dxn-signalr-server-tokio` implement an ASP.NET Core
SignalR server in Rust with full wire compatibility for the official .NET client, the
`@microsoft/signalr` JavaScript client, and `dxn-signalr-client`.

## Crate split

| Crate | Purpose | Runtime dependencies |
|---|---|---|
| `dxn-signalr-protocol` | Wire codecs (JSON & MessagePack), framing, handshake, negotiate, stateful reconnect buffer | None (compiles on `wasm32-unknown-unknown`) |
| `dxn-signalr-server` | Sans-I/O `ConnectionMachine`, `Hub`, `HubBuilder`, `DefaultHubDispatcher`, `DefaultHubLifetimeManager`, filters, streaming, client results, auth | None (compiles on `wasm32-unknown-unknown`) |
| `dxn-signalr-macros` | Optional `#[hub]`, `#[hub_method("...")]`, and `#[hub_client]` procedural macros | Proc-macro crate |
| `dxn-signalr-server-tokio` | Native Tokio/Hyper/Axum HTTP Connections host: WebSockets (HTTP/1.1 Upgrade & HTTP/2 RFC 8441 Extended CONNECT), Server-Sent Events, Long Polling, `/negotiate`, `/refresh`, optional `rustls` TLS | Tokio, Hyper, Axum (feature `axum`), rustls (feature `tls`) |

## Installation

Pin a single lockstep release tag from the
[Releases page](https://github.com/dXnSix/dXn.SignalR/releases):

```toml
[dependencies]
dxn-signalr-server = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["macros", "messagepack"] }
dxn-signalr-server-tokio = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["axum", "messagepack", "tls"] }
```

## Defining a hub with `#[hub]` and `#[hub_client]`

Use `#[hub_client]` on a trait to generate a strongly-typed client proxy (mirroring ASP.NET Core's
`Hub<T>`), and `#[hub]` on an `impl` block to generate wire method dispatch with compile-time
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

## Defining a hub without macros (`HubBuilder`)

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
exposes `<pattern>`, `<pattern>/negotiate`, and (when `enable_authentication_refresh` is enabled)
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

## Out-of-band broadcasts (`HubContext`)

Share a `HubContext` (or strongly-typed `TypedHubContext`) with background tasks or HTTP handlers
to push messages outside a hub invocation:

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

## Defaults and transports

`HubOptions::new()` and `HttpConnectionDispatcherOptions::new()` match ASP.NET Core SignalR
defaults verbatim:

| Option | Default |
|---|---|
| `handshake_timeout` | `15s` |
| `keep_alive_interval` | `15s` |
| `client_timeout_interval` | `30s` |
| `maximum_receive_message_size` | `Some(32_768)` (32 KiB) |
| `enable_detailed_errors` | `Some(false)` |
| `stream_buffer_capacity` | `Some(10)` |
| `maximum_parallel_invocations_per_client` | `1` |
| `stateful_reconnect_buffer_size` | `100_000` bytes |
| `application_max_buffer_size` / `transport_max_buffer_size` | `65_536` bytes |
| `long_polling.poll_timeout` | `90s` |
| `web_sockets.close_timeout` | `5s` |
| `ConnectionOptions::disconnect_timeout` | `15s` |

All three ASP.NET Core transports are supported:

- **WebSockets:** HTTP/1.1 `Upgrade` and HTTP/2 Extended `CONNECT` (RFC 8441), negotiated or
  direct (`skipNegotiation`), with optional `SubProtocolSelector` and stateful reconnect socket
  swapping.
- **Server-Sent Events:** Text-only (`TransferFormat::Text`) with `POST` send channel.
- **Long Polling:** `GET` poll (`200` data/timeout, `204` closed/superseded), `POST` send, and
  `DELETE` graceful termination (`202 Accepted`).
- **Authentication refresh:** Enable `transport_options.enable_authentication_refresh = true` to
  expose `POST <pattern>/refresh` (enforcing the `X-SignalR-Connection-Token` header).

## TLS with `rustls`

Enable the `tls` feature on `dxn-signalr-server-tokio` to use `axum::tls::build_tls_acceptor`
(which negotiates ALPN `h2` and `http/1.1` with the `ring` provider) and
`axum::tls::serve_tls_connection`.
