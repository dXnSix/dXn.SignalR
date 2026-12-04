# 05 — Enterprise Auth, Policies & Token Refresh (JWT + `POST /refresh`)

A full-stack enterprise authentication and authorization console demonstrating Bearer HS256 JWT
verification, `ClaimsPrincipal` identity binding, `AuthorizePolicy` (`#[authorize]`,
`#[authorize("Admin")]`, `#[allow_anonymous]`), live zero-disconnect `POST /refresh` elevation,
and `Clients.User(...)` targeted notifications, served interactively at `GET /`.

## What this example demonstrates

- Axum Bearer JWT middleware attaching `RequestPrincipalExtension(ClaimsPrincipal)` with
  `CLAIM_NAME_IDENTIFIER`, `CLAIM_ROLE`, `token_gen`, and expiration (`with_expiration`).
- Policy-based hub method authorization via `DefaultHubAuthorizationService`,
  `AuthorizationPolicyProvider`, `#[authorize]`, `#[authorize("Admin")]`, and `#[allow_anonymous]`.
- Live `POST /hubs/enterprise/refresh` requiring `X-SignalR-Connection-Token` (rejecting
  query-only `?id=` with `400` and cross-user swaps with `403`), invoking
  `HttpConnectionDispatcherOptions::on_authentication_refresh`, updating the live connection
  principal, and firing `Hub::on_authentication_refreshed`.
- Targeted user delivery via `clients.user(target_user_id)` (`Clients.User(...)`).
- Both `auth-jwt-refresh-server` and `auth-jwt-refresh-client` stay **`Running`** continuously
  under `aspire run` (Rust peers `alice` and `bob` automatically rotate their JWTs via
  `POST /refresh`, and `bob` replies to any `NotifyUser` you send him; pass `--once` for
  single-shot runs).

## Run with Aspire

```bash
cd examples/server/05-auth-jwt-and-refresh
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the `auth-jwt-refresh-server`
HTTP URL** to open the JWT Auth & Live Elevation Console.

## Interactive Web UI Workflows

- **Mint JWT & Connect**: Connect as **Anonymous**, **Reader (`User`)**, or **Admin** using
  `POST /auth/token` and view the live `ConnectionId`, captured `X-SignalR-Connection-Token`,
  token generation, and expiration countdown.
- **Test Authorization Policies**: Invoke `PublicStatus` (`#[allow_anonymous]`), `WhoAmI`
  (`#[authorize]`), and `BroadcastAdminAlert` (`#[authorize("Admin")]` — denied as Reader).
- **Elevate to Admin via `POST /refresh`**: Click **Elevate to Admin via POST /refresh** WITHOUT
  disconnecting the WebSocket, watch the server push `AuthRefreshed(Admin, gen+1)`, and immediately
  invoke `BroadcastAdminAlert` on the exact same `ConnectionId`.
- **Security Guards**: Click **Test 400 (Query-Only `?id=`)** and **Test 403 (Cross-User JWT)** to
  verify `/refresh` protections live.
- **Targeted `Clients.User(...)`**: Send a `NotifyUser` message to `bob` and receive an instant
  targeted reply back from the always-running Rust client!
