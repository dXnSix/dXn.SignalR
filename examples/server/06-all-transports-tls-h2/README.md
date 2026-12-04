# 06 — All Transports, Stateful Reconnect, rustls TLS & HTTP/2 (RFC 8441)

A full-transport production server demonstrating every ASP.NET Core SignalR transport supported
by `dxn-signalr-server-tokio`, along with `rustls` TLS (`--features tls`), HTTP/2 Extended
`CONNECT` (RFC 8441) WebSockets, Stateful Reconnect, and graceful shutdown.

## What this example demonstrates

- **WebSockets** over both HTTP/1.1 `Upgrade` and HTTP/2 Extended `CONNECT` (RFC 8441).
- **Server-Sent Events (SSE)** text streaming (`GET` event stream + `POST` sends).
- **Long Polling** over JSON and MessagePack (`GET` polls, `POST` sends, `DELETE` graceful close).
- **Stateful Reconnect** (`allow_stateful_reconnects = true`) with `StatefulMessageBuffer`,
  `Sequence`/`Ack` framing, and per-connection state (`HubCallerContext` items).
- **`rustls` TLS** (`axum::tls::build_tls_acceptor` with ALPN `h2` + `http/1.1`) using an
  ephemeral Aspire-generated development CA and server certificate under `artifacts-temp/`.
- **Graceful shutdown** draining connections via `HttpConnectionManager::close_connections()`.

## Run with Aspire

```bash
cd examples/server/06-all-transports-tls-h2
aspire run
```
