# Transports and Tokio host

`dxn-signalr-server-tokio` implements ASP.NET Core's `Microsoft.AspNetCore.Http.Connections` host
layer on top of Tokio, Hyper, optional Axum (`axum` feature, enabled by default), and optional
`rustls` (`tls` feature).

## `HttpConnectionDispatcher` and `HttpConnectionManager`

- `HttpConnectionManager` tracks active and inactive connections, runs heartbeat/expiration scans
  (`scan()`), enforces `ConnectionOptions::disconnect_timeout` (`15s` default), and performs
  graceful shutdown.
- `HttpConnectionDispatcher` handles `POST /negotiate` (`NegotiateHandler`), `POST /refresh`
  (`RefreshHandler`), endpoint isolation (`404` if a token is used on a different hub path),
  transport filtering (`404` for disabled transports), principal binding (`403` for mismatched
  users), and unsupported HTTP methods (`405`).

## Transport defaults

`HttpConnectionDispatcherOptions::new()` and `ConnectionOptions::default()` match ASP.NET Core
defaults verbatim:

| Option | Constant | Default |
|---|---|---|
| `transports` | — | `Transports::all()` (WebSockets, SSE, Long Polling) |
| `application_max_buffer_size` | `DEFAULT_APPLICATION_MAX_BUFFER_SIZE` | `65_536` bytes (64 KiB) |
| `transport_max_buffer_size` | `DEFAULT_TRANSPORT_MAX_BUFFER_SIZE` | `65_536` bytes (64 KiB) |
| `transport_send_timeout` | `DEFAULT_TRANSPORT_SEND_TIMEOUT` | `10s` |
| `minimum_protocol_version` | — | `0` |
| `allow_stateful_reconnects` | — | `false` |
| `close_on_authentication_expiration` | — | `false` |
| `enable_authentication_refresh` | — | `false` |
| `long_polling.poll_timeout` | `DEFAULT_LONG_POLLING_POLL_TIMEOUT` | `90s` |
| `web_sockets.close_timeout` | `DEFAULT_WEBSOCKET_CLOSE_TIMEOUT` | `5s` |
| `ConnectionOptions::disconnect_timeout` | `DEFAULT_DISCONNECT_TIMEOUT` | `15s` |

## Supported transports

### WebSockets (`WebSocketsTransport`)

- **HTTP/1.1 Upgrade:** Standard `GET` with `Upgrade: websocket` and `Sec-WebSocket-Key`.
- **HTTP/2 Extended `CONNECT` (RFC 8441):** Supported when served via `serve_http2_connection` or
  `axum::tls::serve_tls_connection` with ALPN `h2`.
- **Negotiated and direct (`skipNegotiation`):** Accepts both negotiated `?id=<connectionToken>`
  connections and direct WebSocket upgrades with no `?id=` parameter.
- **Sub-protocols:** Set `web_sockets.sub_protocol_selector` (`SubProtocolSelector`) to pick a
  `Sec-WebSocket-Protocol` from the client's offered list.

### Server-Sent Events (`ServerSentEventsTransport`)

- Text-only (`TransferFormat::Text`, JSON hub protocol only).
- `GET <pattern>?id=<token>` with `Accept: text/event-stream` responds with
  `Content-Type: text/event-stream`, sends the initial `:\r\n` frame, and streams `data: ...\r\n\r\n`
  messages.
- Clients send outbound messages over `POST <pattern>?id=<token>`.

### Long Polling (`LongPollingTransport`)

- Supports both `TransferFormat::Text` (JSON) and `TransferFormat::Binary` (MessagePack).
- First `GET <pattern>?id=<token>` returns `200 OK` with an empty body and
  `Cache-Control: no-cache, no-store`.
- Subsequent `GET` polls return `200 OK` with buffered messages (or empty after `poll_timeout`), or
  `204 No Content` when the connection closes or a concurrent poll supersedes it.
- `POST <pattern>?id=<token>` delivers client-to-server frames (`200 OK`).
- `DELETE <pattern>?id=<token>` gracefully terminates the connection (`202 Accepted`).

## Stateful reconnect

Enable stateful reconnect on the hub endpoint by setting:

```rust
use dxn_signalr_server_tokio::HttpConnectionDispatcherOptions;

fn stateful_options() -> HttpConnectionDispatcherOptions {
    let mut options = HttpConnectionDispatcherOptions::new();
    options.allow_stateful_reconnects = true;
    options
}
```

When a client negotiates with `UseStatefulReconnect=true`:

1. `/negotiate` returns `"useStatefulReconnect": true` and `HubConnectionContext` enables
   `ServerMessageBuffer` (default `100_000` bytes).
2. If the physical WebSocket drops ungracefully (TCP EOF without a WebSocket Close frame), the
   manager marks the connection `HttpConnectionStatus::Inactive` instead of disposing the hub
   handler.
3. When the client reconnects with the **same** `?id=<connectionToken>`, `WebSocketsTransport`
   swaps the new physical socket onto the existing logical connection without restarting
   `HubConnectionHandler`, exchanges `Sequence`/`Ack` frames, and replays unacknowledged frames.

## Axum routing (`SignalRRouterExt`)

With the default `axum` feature enabled, call `Router::new().map_hub(pattern, dispatcher, handler, options)`
(or `map_connection_handler` for a custom `ConnectionHandler`).

## Hyper and TLS hosting

For raw Hyper hosting (including HTTP/2 RFC 8441 WebSockets and ALPN TLS), construct a
`SignalRHyperService` and serve connections with `serve_http1_connection`,
`serve_http2_connection`, or (with the `tls` feature) `axum::tls::build_tls_acceptor` and
`axum::tls::serve_tls_connection`:

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, HubBuilder,
    HubConnectionHandler, HubOptions, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
    SignalRHyperService,
};

fn build_hyper_service() -> SignalRHyperService {
    let descriptor = Arc::new(HubBuilder::new("RawHub").build());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let options = HubOptions::new();
    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        Arc::new(DefaultHubActivator::new(|| DynamicHub)),
        lifetime.clone(),
        options.clone(),
        Arc::new(ServiceProvider::new()),
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        hub_dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        options,
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(Arc::new(
        HttpConnectionManager::default(),
    )));
    SignalRHyperService::new(
        "/hub",
        http_dispatcher,
        handler,
        HttpConnectionDispatcherOptions::new(),
    )
}
```

With the `tls` feature enabled:

```rust
use dxn_signalr_server::ServerError;
use dxn_signalr_server_tokio::axum::tls::build_tls_acceptor;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

fn create_tls_acceptor(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<TlsAcceptor, ServerError> {
    // Negotiates ALPN `h2` and `http/1.1` using rustls's `ring` provider.
    build_tls_acceptor(certs, key, true)
}
```
