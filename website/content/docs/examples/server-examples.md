---
title: Server examples
description: Six interactive Aspire-orchestrated applications demonstrating dxn-signalr-server and dxn-signalr-server-tokio with macros, HubBuilder, streaming, filters, JWT refresh, and TLS/HTTP2.
group: Example Tracks
order: 30
---

Six full-stack Rust applications under `examples/server/` pair pure `dxn-signalr-server-tokio` backends (`*-server`) with clickable interactive Rust `dxn-signalr-client` UIs (`*-client`). Any official `.NET` `Microsoft.AspNetCore.SignalR.Client` or `@microsoft/signalr` client can also connect directly to the backend URL shown in the Aspire Dashboard.

## Matrix

| # | Directory | Hub route | Key server features |
|---|---|---|---|
| 01 | `01-macro-chat-server` | `/hubs/chat` | `#[hub]`, `#[hub_method]`, `#[hub_client]` strongly-typed `TypedHubCallerClients`, `SignalRRouterExt::map_hub`, groups, `caller`/`others_in_group`/`all_except`. |
| 02 | `02-builder-stock-ticker` | `/hubs/ticker` | Macro-free `HubBuilder` (`default-features = false`), `ServerStream` + `CancelInvocation`, simultaneous JSON & MessagePack, `SerializedHubMessage`, out-of-band `HubContext`. |
| 03 | `03-upload-and-client-results` | `/hubs/telemetry` | `ClientStreamReceiver` with race-free `dispatch_action_owned`, server-to-client `SingleClientProxy::invoke_core` (`ConfirmBatch`) & `HubContext::clients().client(...)` (`HealthCheck`). |
| 04 | `04-filters-and-audit-middleware` | `/hubs/orders` | 3-stage `HubFilter` chain (`AuditLoggingFilter`, `ValidationAndRateLimitFilter`, `ArgumentNormalizationFilter`), `HubException` short-circuiting, error masking. |
| 05 | `05-auth-jwt-and-refresh` | `/hubs/enterprise` | HS256 JWT `RequestPrincipalExtension(ClaimsPrincipal)`, `AuthorizePolicy` (`#[authorize]`, `#[authorize("Admin")]`, `#[allow_anonymous]`), live `POST /refresh`, `Clients.User(...)`. |
| 06 | `06-all-transports-tls-h2` | `/hubs/transport` | WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling (`GET`/`POST`/`DELETE`), Stateful Reconnect, `rustls` TLS (`--features tls`), graceful shutdown. |

## 01 — Macro chat server (`01-macro-chat-server`)

```bash
cd examples/server/01-macro-chat-server
aspire run
```

Click **`macro-chat-client`** to switch identities and rooms, chat with the live Rust peer `Alice (Rust)` in `#rust-room`, inspect `GetRooms` member counts, and test `BroadcastExcept` with `all_except`. See [Macros and typed clients](../server/macros-and-typed-clients.md).

## 02 — Macro-free stock ticker (`02-builder-stock-ticker`)

```bash
cd examples/server/02-builder-stock-ticker
aspire run
```

Click **`builder-stock-ticker-client`** to watch live `AAPL`/`MSFT`/`NVDA`/`BTC` quotes pushed every 200 ms by an out-of-band `HubContext`, toggle JSON vs MessagePack and compare frame sizes, cancel `StreamQuotes` mid-stream, and trigger manual market shocks.

## 03 — Upload streaming & client results (`03-upload-and-client-results`)

```bash
cd examples/server/03-upload-and-client-results
aspire run
```

Click **`upload-and-client-results-client`** to run `IngestReadings` and `UploadChunks` upload streams with live progress bars, and trigger server-to-client `ConfirmBatch` and `HealthCheck` RPCs against either the interactive operator console or autonomous Rust worker `edge-worker-01`. See [Streaming and client results](../server/streaming-and-client-results.md).

## 04 — Hub filters & audit middleware (`04-filters-and-audit-middleware`)

```bash
cd examples/server/04-filters-and-audit-middleware
aspire run
```

Click **`filters-audit-client`** to watch the 3-stage pipeline (`AuditLoggingFilter` → `ValidationAndRateLimitFilter` → `ArgumentNormalizationFilter` → `OrderHub`) highlight pass, mutation, rate-limit short-circuit (>3 calls / 2s), and internal error masking in real time. See [Filters and authorization](../server/filters-and-authorization.md).

## 05 — Enterprise auth, policies & token refresh (`05-auth-jwt-and-refresh`)

```bash
cd examples/server/05-auth-jwt-and-refresh
aspire run
```

Click **`auth-jwt-refresh-client`** to connect anonymously or with minted `User`/`Admin` HS256 JWTs, elevate a live connection from `User` to `Admin` via `POST /refresh` without disconnecting, probe `400` (missing `X-SignalR-Connection-Token`) and `403` (cross-user JWT) guards, and message `bob` via `Clients.User("bob")`.

## 06 — All transports, Stateful Reconnect, rustls TLS & HTTP/2 (RFC 8441) (`06-all-transports-tls-h2`)

```bash
cd examples/server/06-all-transports-tls-h2
aspire run
```

Click **`all-transports-tls-h2-client`** to switch live between WebSockets, SSE, and Long Polling, toggle HTTP/1.1 vs HTTPS + HTTP/2 (ALPN `h2` with RFC 8441 Extended `CONNECT`), toggle JSON vs MessagePack and Stateful Reconnect, and inspect live `HttpConnectionManager` metrics. See [Transports and Tokio host](../server/transports-and-tokio-host.md).

Next: [Cloudflare DO examples](./cloudflare-do-examples.md) or [Server getting started](../server/getting-started.md).
