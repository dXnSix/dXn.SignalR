---
title: Transports and Tokio host
description: Configure HttpConnectionDispatcher, WebSockets (HTTP/1.1 and HTTP/2 RFC 8441), SSE, Long Polling, Stateful Reconnect, Axum routing, Hyper, and rustls TLS.
group: Hosting
order: 60
---

`dxn-signalr-server-tokio` implements ASP.NET Core's `Microsoft.AspNetCore.Http.Connections` layer on top of Tokio, Hyper, optional Axum (`axum`, on by default), and optional `rustls` (`tls`).

## `HttpConnectionDispatcher` and `HttpConnectionManager`

- `HttpConnectionManager` tracks active and inactive connections, runs heartbeat and expiration scans (`scan()`), enforces `ConnectionOptions::disconnect_timeout` (`15s` default), and drains connections on graceful shutdown.
- `HttpConnectionDispatcher` serves `POST /negotiate` (`NegotiateHandler`), `POST /refresh` (`RefreshHandler`), endpoint isolation (`404` if a token is used on another hub path), transport filtering (`404` for disabled transports), principal binding (`403` for mismatched users), and method enforcement (`405`).

## Transport defaults

`HttpConnectionDispatcherOptions::new()` and `ConnectionOptions::default()` match ASP.NET Core defaults:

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
- **HTTP/2 Extended `CONNECT` (RFC 8441):** Supported via `serve_http2_connection` or `axum::tls::serve_tls_connection` with ALPN `h2`.
- **Negotiated and direct (`skipNegotiation`):** Accepts both negotiated `?id=<connectionToken>` and direct WebSocket upgrades with no `?id=`.
- **Sub-protocols:** Set `web_sockets.sub_protocol_selector` (`SubProtocolSelector`) to choose a `Sec-WebSocket-Protocol` from the client's offered list.

### Server-Sent Events (`ServerSentEventsTransport`)

- Text-only (`TransferFormat::Text`, JSON hub protocol only).
- `GET <pattern>?id=<token>` with `Accept: text/event-stream` responds with `Content-Type: text/event-stream`, sends the initial `:\r\n` comment, and streams `data: ...\r\n\r\n` frames.
- Clients send outbound frames via `POST <pattern>?id=<token>`.

### Long Polling (`LongPollingTransport`)

- Supports both `TransferFormat::Text` (JSON) and `TransferFormat::Binary` (MessagePack).
- First `GET <pattern>?id=<token>` returns `200 OK` with an empty body and `Cache-Control: no-cache, no-store`.
- Subsequent `GET` polls return `200 OK` with buffered frames (or empty on `poll_timeout`), or `204 No Content` when the connection closes or a newer poll supersedes it.
- `POST <pattern>?id=<token>` delivers client-to-server frames (`200 OK`); `DELETE <pattern>?id=<token>` terminates gracefully (`202 Accepted`).

## Stateful reconnect

Enable stateful reconnect on an endpoint:

```rust
use dxn_signalr_server_tokio::HttpConnectionDispatcherOptions;

fn stateful_options() -> HttpConnectionDispatcherOptions {
    let mut options = HttpConnectionDispatcherOptions::new();
    options.allow_stateful_reconnects = true;
    options
}
```

When a client negotiates with `UseStatefulReconnect=true`:

1. `/negotiate` responds with `"useStatefulReconnect": true` and `HubConnectionContext` enables `ServerMessageBuffer` (default `100_000` bytes).
2. On an ungraceful WebSocket drop (TCP EOF without a WebSocket Close frame), `HttpConnectionManager` transitions the connection to `HttpConnectionStatus::Inactive` instead of disposing the hub handler.
3. When the client reconnects with the same `?id=<connectionToken>`, `WebSocketsTransport` attaches the new physical socket to the existing logical connection, exchanges `Sequence`/`Ack` messages, and replays unacknowledged frames.

## Axum, Hyper, and TLS hosting

With the default `axum` feature, call `Router::new().map_hub(pattern, dispatcher, handler, options)` (or `map_connection_handler` for a raw `ConnectionHandler`).

For raw Hyper hosting (including HTTP/2 RFC 8441 WebSockets and ALPN TLS), construct a `SignalRHyperService` and pass it to `serve_http1_connection`, `serve_http2_connection`, or (with the `tls` feature) `axum::tls::serve_tls_connection`:

```rust
use dxn_signalr_server::ServerError;
use dxn_signalr_server_tokio::axum::tls::build_tls_acceptor;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

fn create_tls_acceptor(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<TlsAcceptor, ServerError> {
    // Negotiates ALPN `h2` and `http/1.1` using rustls with the `ring` provider.
    build_tls_acceptor(certs, key, true)
}
```

Next: [Sans-I/O and parity](./sans-io-and-parity.md) or run [Example 06 — All transports, TLS, and HTTP/2](../examples/server-examples.md#06--all-transports-stateful-reconnect-rustls-tls--http2-rfc-8441-06-all-transports-tls-h2).
