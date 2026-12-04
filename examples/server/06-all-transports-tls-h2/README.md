# 06 — All Transports, Stateful Reconnect, rustls TLS & HTTP/2 (RFC 8441)

A full-stack multi-transport production server demonstrating every ASP.NET Core SignalR transport
supported by `dxn-signalr-server-tokio`, along with `rustls` TLS (`--features tls`), HTTP/2
Extended `CONNECT` (RFC 8441) WebSockets, Stateful Reconnect, and graceful shutdown, serving an
interactive Multi-Transport & TLS/HTTP2 Tester at `GET /`.

## What this example demonstrates

- **WebSockets** over both HTTP/1.1 `Upgrade` and HTTP/2 Extended `CONNECT` (RFC 8441).
- **Server-Sent Events (SSE)** text streaming (`GET` event stream + `POST` sends).
- **Long Polling** over JSON and MessagePack (`GET` polls, `POST` sends, `DELETE` graceful close).
- **Stateful Reconnect** (`allow_stateful_reconnects = true`) with `StatefulMessageBuffer`,
  `Sequence`/`Ack` framing, and per-connection state (`HubCallerContext` items).
- **`rustls` TLS** (`axum::tls::build_tls_acceptor` with ALPN `h2` + `http/1.1`) using an
  ephemeral Aspire-generated development CA and server certificate under `artifacts-temp/`.
- **Graceful shutdown** draining connections via `HttpConnectionManager::close_connections()`.
- Both `all-transports-tls-h2-server` and `all-transports-tls-h2-client` stay **`Running`**
  continuously under `aspire run` (the Rust client verifies all 5 transports and then keeps a live
  TLS+HTTP/2 Stateful Reconnect monitor running; pass `--once` for single-shot runs).

## Run with Aspire

```bash
cd examples/server/06-all-transports-tls-h2
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the
`all-transports-tls-h2-server` HTTP URL** to open the Multi-Transport & TLS/HTTP2 Tester.

## Interactive Web UI Workflows

- **Transport Switcher**: Switch live between **WebSockets**, **Server-Sent Events (SSE)**, and
  **Long Polling** and inspect the server-reported transport and transfer format (`InspectConnection`).
- **Protocol & Stateful Reconnect Toggles**: Toggle **JSON** vs **MessagePack** (SSE automatically
  enforces Text/JSON) and toggle **Stateful Reconnect** (`.withStatefulReconnect()`).
- **Echo, Latency, Counter & Broadcast**: Measure round-trip latency with **Echo**, increment
  per-connection `HubCallerContext` state with **Increment Per-Connection Counter**, and send
  cross-transport broadcasts (`BroadcastMessage`) shared with the live Rust TLS/HTTP2 monitor.
- **TLS / HTTP/2 Endpoint Info**: Inspect the dynamic HTTP/1.1 and `https://` ALPN `h2` endpoints,
  ephemeral CA path, and live `HttpConnectionManager` connection counters from `GET /api/info`.
