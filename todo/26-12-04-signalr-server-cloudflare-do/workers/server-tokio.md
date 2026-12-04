# Worker Brief: `server-tokio`

- **Role:** Native Tokio HTTP Connections & Transports Engineer
- **Workspace:** `inherit`
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-server-tokio` (per-worker worktree branched from Wave 1 — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 2 — Parallel Track B with `server-core` (depends on: `server-tests` landed on `feat/signalr-server-cloudflare-do`)
- **Thread:** `t-rust-server`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md`
2. Wave 1 board summary and frozen stubs inside `d:\Work\projects\dXn\dXn.SignalR-wt-server-tokio`:
   - `crates/dxn-signalr-protocol/src/`
   - `crates/dxn-signalr-server/src/` (frozen traits/contracts only — read-only for you!)
   - `crates/dxn-signalr-server-tokio/src/` and `crates/dxn-signalr-server-tokio/tests/`
3. Read-only upstream reference (`d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR`):
   - `common/Http.Connections/src/**` (31 files, 4,137 LOC)
   - `server/SignalR/src/**` (6 files, 192 LOC)
   - `docs/specs/TransportProtocols.md`

## Ownership & Boundaries

- **You own (strictly inside `d:\Work\projects\dXn\dXn.SignalR-wt-server-tokio`):**
  - `crates/dxn-signalr-server-tokio/**`
- **Do NOT modify:**
  - The primary checkout `d:\Work\projects\dXn\dXn.SignalR`.
  - `crates/dxn-signalr-server/**` or `crates/dxn-signalr-macros/**` (owned in parallel by `server-core` in Wave 2!).
  - `crates/dxn-signalr-protocol/**`, `crates/dxn-signalr-client/**`, `crates/dxn-signalr-cloudflare/**`, root `Cargo.toml`, `dotnet/**`, or `tests/parity/test-parity-manifest.json`.
  - If you find an unavoidable interface gap in `dxn-signalr-server` or `dxn-signalr-protocol`, post to `@coordinator` immediately instead of editing those crates directly.

## Tasks

1. Verify `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-server-tokio` on branch `feat/signalr-server-cloudflare-do/server-tokio`.
2. **Implement `HttpConnectionManager` (`src/manager.rs`):**
   - Cryptographically secure random `ConnectionId` (public) and `ConnectionToken` (secret, v1) generation using `getrandom` + base64url.
   - Connection lifecycle tracking (`Active`, `Inactive`, `Disposed`), background heartbeat scanning & `DisconnectTimeout` (15s default) reaping, transport-to-application duplex pipe bridging with backpressure (`TransportMaxBufferSize = 65_536`, `ApplicationMaxBufferSize = 65_536`), and `CloseOnAuthenticationExpiration` monitoring.
3. **Implement `HttpConnectionDispatcher` (`src/dispatcher.rs`, `src/negotiate.rs`, `src/refresh.rs`, `src/auth.rs`):**
   - **`POST /{pattern}/negotiate`:**
     - Supports `negotiateVersion=0` and `negotiateVersion=1` (enforcing `MinimumProtocolVersion`, returning `400` on unsupported versions).
     - Negotiates `availableTransports` intersecting configured `HttpTransportType` flags (`WebSockets`, `ServerSentEvents`, `LongPolling`) and supported transfer formats (`Text`, `Binary`).
     - Handles `UseStatefulReconnect=true` (case-insensitive) when `options.allow_stateful_reconnects == true` and WebSockets enabled (returning `useStatefulReconnect: true` and enforcing negotiation).
     - Supports redirect responses (`url`, `accessToken`), error responses, and `tokenLifetimeSeconds` when auth expiration/refresh is enabled.
   - **`POST /{pattern}/refresh`:**
     - Enabled when `options.enable_authentication_refresh == true`.
     - Validates `X-SignalR-Connection-Token` header (rejecting query-string tokens), verifies v1 connection binding, invokes `OnAuthenticationRefresh` policy callback, enforces `MaximumAuthenticationExpiration`, notifies `HubConnectionContext` (`OnAuthenticationRefreshedAsync`), and returns updated `{ tokenLifetimeSeconds?, accessToken? }`.
   - **Connection routing & exact HTTP status codes:**
     - `400 Bad Request` (missing/invalid id, invalid negotiate version, missing refresh header), `404 Not Found` (unknown or disposed connection), `405 Method Not Allowed`, `409 Conflict` (already connected unless stateful reconnect replaces the active WS transport, or concurrent `POST` send in flight), `401`/`403` auth enforcement, `500` startup errors.
4. **Implement All 3 SignalR Server Transports (`src/transports/`):**
   - **WebSockets (`websockets.rs`):**
     - Full-duplex over `tokio-websockets` + `hyper`: supports HTTP/1.1 `GET` Upgrade AND HTTP/2 Extended `CONNECT` (RFC 8441), `Text` & `Binary` frames, `skipNegotiation` direct connect without prior `/negotiate`, `WebSockets.CloseTimeout` (5s), `SubProtocolSelector`, and seamless physical socket swap on Stateful Reconnect!
   - **Server-Sent Events (`sse.rs`):**
     - `GET /{pattern}?id=<token>` with `Accept: text/event-stream` → `200 OK`, `Content-Type: text/event-stream`, initial `:\r\n`, exact `ServerSentEventsMessageFormatter` (`data: <line>\r\n\r\n`, splitting `\n` and trimming `\r`), Text-only enforcement, paired with `POST /{pattern}?id=<token>` (`200 OK` / `409` on concurrent POST).
   - **Long Polling (`long_polling.rs`):**
     - `GET /{pattern}?id=<token>` → `200 OK` with payload or empty `200 OK` on `PollTimeout` (90s default), `204 No Content` when superseded by a newer poll or closed via `DELETE /{pattern}?id=<token>`, supports `Text` & `Binary`, paired with `POST /{pattern}?id=<token>`.
5. **Implement Ergonomic Axum / Hyper Integration (`src/axum.rs`):**
   - Provide `SignalRRouterExt::map_hub` / `map_connection_handler` registering `/{pattern}/negotiate`, `/{pattern}`, and `/{pattern}/refresh` cleanly on `axum::Router` and raw `hyper::service::Service`, plus `rustls` TLS listener support matching `dXn.SignalR`'s TLS conventions.
6. **Make All `Http.Connections` Parity Tests Green:**
   - Pass 100% of `http_connection_dispatcher`, `http_connection_manager`, `negotiate_protocol`, `transports`, and `auth_refresh` unit/transport tests (which run against a mock `ConnectionHandler` so they pass independently of `server-core` during Wave 2!).
   - Note that full-hub `functional_e2e.rs` tests compile cleanly now and will run to 100% green immediately after Wave 2 merges `server-core` + `server-tokio`.

## Acceptance Criteria & Verification

- [ ] 100% of `Http.Connections` unit, transport, negotiate, stateful-reconnect dispatch, and auth-refresh parity tests in `crates/dxn-signalr-server-tokio` pass.
- [ ] All HTTP status codes, SSE formatting, LongPolling `204`/supersede/`DELETE`, WebSockets HTTP/1.1 + HTTP/2 Extended CONNECT, and `/refresh` semantics match ASP.NET Core SignalR 1:1.
- [ ] Run and pass inside `d:\Work\projects\dXn\dXn.SignalR-wt-server-tokio`:
  ```powershell
  cargo fmt --all --check
  cargo clippy -p dxn-signalr-server-tokio --all-targets --all-features -- -D warnings
  cargo test -p dxn-signalr-server-tokio --all-features -- --skip functional_e2e
  $env:RUSTDOCFLAGS="-D warnings"; cargo doc -p dxn-signalr-server-tokio --all-features --no-deps
  ```
- [ ] Commit all changes cleanly on branch `feat/signalr-server-cloudflare-do/server-tokio` ready for merge into `..\dXn.SignalR-wt-server`.

## Reporting & Handoff

When finished, post `@coordinator [done] ...` on the board including:
- Worktree path (`d:\Work\projects\dXn\dXn.SignalR-wt-server-tokio`) and branch/commit hash.
- Exact test pass counts per test file (`http_connection_dispatcher`, `http_connection_manager`, `negotiate_protocol`, `transports`, `auth_refresh`).
- Any notes for the post-Wave-2 `functional_e2e` integration pass with `server-core` and for `aspire-interop` (Wave 3).
