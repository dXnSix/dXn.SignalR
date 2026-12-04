# 06 — All Transports, Stateful Reconnect, rustls TLS & HTTP/2 (RFC 8441)

A full-stack multi-transport production server demonstrating every ASP.NET Core SignalR transport
supported by `dxn-signalr-server-tokio`, along with `rustls` TLS (`--features tls`), HTTP/2
Extended `CONNECT` (RFC 8441) WebSockets, Stateful Reconnect, and graceful shutdown, cleanly
separated into a **pure SignalR backend API** (`all-transports-tls-h2-server`) and a **Rust
`dxn-signalr-client` Multi-Transport & TLS/HTTP2 Workbench** (`all-transports-tls-h2-client`).

## What this example demonstrates

- **Pure SignalR backend (`all-transports-tls-h2-server`):** Listens on dynamic HTTP (`PORT`) and
  dynamic HTTPS (`HTTPS_PORT`), serves `/hubs/transport`, `GET /api/info`, `GET /health`, and JSON
  service metadata at `GET /`.
- **WebSockets** over both HTTP/1.1 `Upgrade` and HTTP/2 Extended `CONNECT` (RFC 8441).
- **Server-Sent Events (SSE)** text streaming (`GET` event stream + `POST` sends).
- **Long Polling** over JSON and MessagePack (`GET` polls, `POST` sends, `DELETE` graceful close).
- **Stateful Reconnect** (`allow_stateful_reconnects = true`) with `StatefulMessageBuffer`,
  `Sequence`/`Ack` framing, and per-connection state (`HubCallerContext` items).
- **`rustls` TLS** (`axum::tls::build_tls_acceptor` with ALPN `h2` + `http/1.1`) using an
  ephemeral Aspire-generated development CA and server certificate under `artifacts-temp/`.
- **Graceful shutdown** draining connections via `HttpConnectionManager::close_connections()`.
- **Client-hosted interactive UI (`all-transports-tls-h2-client`):** Verifies all 5 transport
  configurations, keeps a background TLS+HTTP/2 monitor running, and hosts the interactive
  Multi-Transport & TLS/HTTP2 Workbench on its own Aspire HTTP URL (`CLIENT_PORT`) powered directly
  by Rust `dxn-signalr-client` — letting you toggle live between HTTP/1.1 and real `rustls`
  HTTPS + HTTP/2 RFC 8441 right from the browser UI (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/06-all-transports-tls-h2
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the
`all-transports-tls-h2-client` HTTP URL** to open the Multi-Transport & TLS/HTTP2 Workbench powered
by `dxn-signalr-client`.

## Interactive Client UI Workflows

- **Transport & Stack Switcher**: Switch the live Rust `dxn-signalr-client` between **WebSockets**,
  **Server-Sent Events (SSE)**, and **Long Polling**, and toggle **HTTP/1.1** vs **HTTPS + HTTP/2
  (TLS RFC 8441)** trusting Aspire's ephemeral dev CA.
- **Protocol & Stateful Reconnect Toggles**: Toggle **JSON** vs **MessagePack** (SSE automatically
  enforces Text/JSON) and toggle **Stateful Reconnect**.
- **Echo, Latency, Counter & Broadcast**: Measure Rust round-trip latency with **Echo**, increment
  per-connection `HubCallerContext` state with **Increment Per-Connection Counter**, and send
  cross-transport broadcasts (`BroadcastMessage`) shared with the live Rust TLS/HTTP2 monitor.
- **TLS / HTTP/2 Endpoint Info**: Inspect the dynamic HTTP/1.1 and `https://` ALPN `h2` endpoints,
  ephemeral CA path, and live `HttpConnectionManager` connection counters proxied from `GET /api/info`.
