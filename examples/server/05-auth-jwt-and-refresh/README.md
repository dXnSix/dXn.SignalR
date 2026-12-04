# 05 — Enterprise Auth, Policies & Token Refresh (JWT + `POST /refresh`)

An enterprise authentication and authorization server demonstrating Bearer HS256 JWT verification,
`ClaimsPrincipal` identity binding, `AuthorizePolicy` (`#[authorize("Admin")]` and
`#[allow_anonymous]`), live `POST /refresh` token renewal (`enable_authentication_refresh`,
`OnAuthenticationRefresh`, `Hub::on_authentication_refreshed`), and `Clients.User(...)` targeted
notifications.

## What this example demonstrates

- Axum Bearer JWT middleware attaching `RequestPrincipalExtension(ClaimsPrincipal)` with
  `CLAIM_NAME_IDENTIFIER`, `CLAIM_ROLE`, and expiration (`with_expiration`).
- Policy-based hub method authorization via `DefaultHubAuthorizationService`,
  `AuthorizationPolicyProvider`, `#[authorize]`, `#[authorize("Admin")]`, and `#[allow_anonymous]`.
- Live `POST /hubs/enterprise/refresh` requiring `X-SignalR-Connection-Token` (rejecting
  query-only `?id=` with `400` and cross-user swaps with `403`), invoking
  `HttpConnectionDispatcherOptions::on_authentication_refresh`, updating the live connection
  principal, and firing `Hub::on_authentication_refreshed`.
- Targeted user delivery via `clients.user(target_user_id)` (`Clients.User(...)`).

## Run with Aspire

```bash
cd examples/server/05-auth-jwt-and-refresh
aspire run
```
