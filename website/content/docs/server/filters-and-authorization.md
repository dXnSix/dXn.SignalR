---
title: Filters and authorization
description: Intercept invocations with HubFilter middleware, enforce AuthorizePolicy rules, bind ClaimsPrincipal identities, and refresh tokens via POST /refresh.
group: Security & Middleware
order: 50
---

`dxn-signalr-server` implements ASP.NET Core's hub filter pipeline (`IHubFilter`), policy-based hub and method authorization (`AuthorizePolicy`, `HubAuthorizationService`), claims principal binding, and live `POST /refresh` token rotation.

## Hub filter middleware (`HubFilter`)

Implement `HubFilter` to intercept hub invocations (`invoke_method`), `on_connected`, and `on_disconnected`. Every method has a default pass-through implementation, so a filter overrides only the hooks it needs. Filters run in registration order (outermost first) and can inspect or mutate `HubInvocationContext::hub_method_arguments`, short-circuit with a `HubException`, or log timings.

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    protocol::BoxFuture, EncodedArg, HubFilter, HubFilterNext, HubInvocationContext, HubOptions,
    ServerError,
};

struct LoggingFilter;

impl HubFilter for LoggingFilter {
    fn invoke_method<'a>(
        &'a self,
        invocation_context: HubInvocationContext,
        next: HubFilterNext<'a>,
    ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
        Box::pin(async move {
            let method = invocation_context.hub_method_name.clone();
            log::info!("invoking {method}");
            let result = next(invocation_context).await;
            log::info!("completed {method}: ok={}", result.is_ok());
            result
        })
    }
}

fn configure_filters() -> HubOptions {
    let mut options = HubOptions::new();
    options.add_filter(Arc::new(LoggingFilter));
    options
}
```

Use `HubFilterFactory` when a filter needs transient per-invocation construction from `ServiceProvider` instead of a shared singleton.

## Policy-based authorization (`AuthorizePolicy`)

Attach `AuthorizationMetadata` at the hub level (`HubBuilder::with_authorization`), per method (`HubMethodDescriptor`), or via `#[authorize]`, `#[authorize("PolicyName")]`, and `#[allow_anonymous]` inside `#[hub]`. Wire `DefaultHubAuthorizationService` and an `AuthorizationPolicyProvider` into `DefaultHubDispatcher::with_authorization`:

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    protocol::BoxFuture, AuthorizationPolicyProvider, AuthorizePolicy,
    DefaultHubAuthorizationService, ServerError, CLAIM_ROLE,
};

struct StaticPolicyProvider;

impl AuthorizationPolicyProvider for StaticPolicyProvider {
    fn get_policy<'a>(
        &'a self,
        policy_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
        Box::pin(async move {
            match policy_name {
                "AdminOnly" => Ok(Some(
                    AuthorizePolicy::new()
                        .require_authenticated_user()
                        .require_claim_value(CLAIM_ROLE, "admin"),
                )),
                _ => Ok(None),
            }
        })
    }

    fn get_default_policy<'a>(&'a self) -> BoxFuture<'a, Result<AuthorizePolicy, ServerError>> {
        Box::pin(async move { Ok(AuthorizePolicy::new().require_authenticated_user()) })
    }

    fn get_fallback_policy<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
        Box::pin(async move { Ok(None) })
    }
}
```

`AuthorizePolicy` composes `DenyAnonymousRequirement`, `ClaimRequirement`, or custom `AuthorizationRequirement` implementations. Matching ASP.NET Core SignalR, explicit authentication schemes on a hub method policy are rejected because authentication already happened on the HTTP transport connection.

## Claims principal identity binding

`dxn-signalr-server-tokio` reads the authenticated `ClaimsPrincipal` from the `RequestPrincipalExtension` HTTP request extension (attached by your Axum or Hyper auth middleware). `DefaultUserIdProvider` resolves `HubCallerContext::user_identifier()` from `CLAIM_NAME_IDENTIFIER`.

During `/negotiate`, `HttpConnectionDispatcher` binds the issued connection token to the negotiating principal (`principals_match_default` and `compute_user_identity_key`):

- Preferred identity claim precedence: `sub`, then `NameIdentifier`, then `UPN` (with issuer matching).
- Fallback all-claims comparison ignores claim order and unauthenticated identities.
- Claimless named identities compare case-insensitively (except HTTP/HTTPS URI names, which are case-sensitive) and never match a claim-based `Name` identity.
- A transport request presenting a different user receives `403 Forbidden`.

## Authentication refresh (`POST /refresh`)

For long-lived connections using expiring JWTs or cookies, enable live credential rotation on `HttpConnectionDispatcherOptions`:

| Option | Effect |
|---|---|
| `enable_authentication_refresh = true` | Exposes `POST <pattern>/refresh` and returns `tokenLifetimeSeconds` from `/negotiate` when the principal carries `expires_utc_ms`. |
| `close_on_authentication_expiration = true` | `HttpConnectionManager::scan()` signals `connection_closed_requested` when an authentication ticket expires. |

Clients send `POST <pattern>/refresh` with refreshed credentials and the `X-SignalR-Connection-Token` header (`HEADER_CONNECTION_TOKEN`; query-only `?id=` is rejected with `400 Bad Request`). `validate_authentication_refresh` checks that the refreshed principal matches the original user (rejecting `IdentityKind::Windows` unless overridden by `on_authentication_refresh`), updates the connection's `ClaimsPrincipal`, and invokes `Hub::on_authentication_refreshed`.

Next: [Transports and Tokio host](./transports-and-tokio-host.md) or try [Example 05 — Enterprise auth, policies, and token refresh](../examples/server-examples.md#05--enterprise-auth-policies--token-refresh-05-auth-jwt-and-refresh).
