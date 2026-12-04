# 05 — Enterprise Auth, Policies & Token Refresh (JWT + `POST /refresh`)

A full-stack enterprise authentication and authorization console demonstrating Bearer HS256 JWT
verification, `ClaimsPrincipal` identity binding, `AuthorizePolicy` (`#[authorize]`,
`#[authorize("Admin")]`, `#[allow_anonymous]`), live zero-disconnect `POST /refresh` elevation,
and `Clients.User(...)` targeted notifications, cleanly separated into a **pure SignalR backend API**
(`auth-jwt-refresh-server`) and a **Rust `dxn-signalr-client` interactive console**
(`auth-jwt-refresh-client`).

## What this example demonstrates

- **Pure SignalR backend (`auth-jwt-refresh-server`):** Hosts `POST /auth/token`, `/hubs/enterprise`
  (with `/negotiate` and `/refresh`), JSON API metadata at `GET /`, and `GET /health`.
- Axum Bearer JWT middleware attaching `RequestPrincipalExtension(ClaimsPrincipal)` with
  `CLAIM_NAME_IDENTIFIER`, `CLAIM_ROLE`, `token_gen`, and expiration (`with_expiration`).
- Policy-based hub method authorization via `DefaultHubAuthorizationService`,
  `AuthorizationPolicyProvider`, `#[authorize]`, `#[authorize("Admin")]`, and `#[allow_anonymous]`.
- Live `POST /hubs/enterprise/refresh` requiring `X-SignalR-Connection-Token` (rejecting
  query-only `?id=` with `400` and cross-user swaps with `403`), invoking
  `HttpConnectionDispatcherOptions::on_authentication_refresh`, updating the live connection
  principal, and firing `Hub::on_authentication_refreshed`.
- Targeted user delivery via `clients.user(target_user_id)` (`Clients.User(...)`).
- **Client-hosted interactive UI (`auth-jwt-refresh-client`):** Runs the initial verification
  showcase, keeps background Rust peers `alice` and `bob` connected, and hosts the interactive JWT
  Auth & Elevation Console on its own Aspire HTTP URL (`CLIENT_PORT`) powered directly by Rust
  `dxn-signalr-client` + SSE (`/events`) (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/05-auth-jwt-and-refresh
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the `auth-jwt-refresh-client`
HTTP URL** to open the JWT Auth & Live Elevation Console powered by `dxn-signalr-client`.

## Interactive Client UI Workflows

- **Mint JWT & Connect**: Connect the Rust `dxn-signalr-client` as **Anonymous**, **Reader (`User`)**,
  or **Admin** using the server's `POST /auth/token` and inspect the live `ConnectionId`, captured
  `X-SignalR-Connection-Token`, token generation, and expiration countdown.
- **Test Authorization Policies**: Invoke `PublicStatus` (`#[allow_anonymous]`), `WhoAmI`
  (`#[authorize]`), and `BroadcastAdminAlert` (`#[authorize("Admin")]` — denied as Reader).
- **Elevate to Admin via `POST /refresh`**: Click **Elevate to Admin via POST /refresh** WITHOUT
  disconnecting the live Rust WebSocket, watch the server push `AuthRefreshed(Admin, gen+1)`, and
  immediately invoke `BroadcastAdminAlert` on the exact same `ConnectionId`.
- **Security Guards**: Click **Test 400 (Query-Only `?id=`)** and **Test 403 (Cross-User JWT)** to
  verify `/refresh` protections live.
- **Targeted `Clients.User(...)`**: Send a `NotifyUser` message to `bob` and receive an instant
  targeted reply back from the always-running Rust peer!
