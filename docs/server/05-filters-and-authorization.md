# Filters and authorization

`dxn-signalr-server` provides ASP.NET Core's hub filter pipeline (`IHubFilter`), policy-based hub
and method authorization (`AuthorizePolicy`, `HubAuthorizationService`), claims principal identity
binding, and `POST /refresh` authentication refresh.

## Hub filter middleware (`HubFilter`)

Implement `HubFilter` to intercept hub method invocations (`invoke_method`), `on_connected`, and
`on_disconnected`. Every method has a default pass-through implementation, so a filter only needs
to override the hooks it cares about.

Filters execute in registration order (outermost first) and can inspect or modify
`HubInvocationContext::hub_method_name` and `hub_method_arguments`, short-circuit invocations with
a `HubException`, or log timings and failures.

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

Use `HubFilterFactory` when a filter needs transient per-invocation instantiation from
`ServiceProvider` rather than a shared singleton.

## Policy-based authorization (`AuthorizePolicy` & `HubAuthorizationService`)

Attach `AuthorizationMetadata` at the hub level (`HubBuilder::with_authorization(...)`), per
method (`HubMethodDescriptor`), or via `#[authorize]`, `#[authorize("PolicyName")]`, and
`#[allow_anonymous]` attributes inside `#[hub]`.

Wire `DefaultHubAuthorizationService` and an `AuthorizationPolicyProvider` into
`DefaultHubDispatcher::with_authorization(...)`:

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

fn build_auth_components() -> (Arc<DefaultHubAuthorizationService>, Arc<StaticPolicyProvider>) {
    (
        Arc::new(DefaultHubAuthorizationService),
        Arc::new(StaticPolicyProvider),
    )
}
```

`AuthorizePolicy` composes `DenyAnonymousRequirement`, `ClaimRequirement`, or custom
`AuthorizationRequirement` implementations. Per ASP.NET Core SignalR semantics, specifying
explicit authentication schemes on a hub method policy is rejected because authentication already
occurred on the HTTP transport connection.

## Claims principal identity binding

`dxn-signalr-server-tokio` attaches an authenticated `ClaimsPrincipal` to requests via the
`RequestPrincipalExtension` HTTP request extension (for example, from an Axum authentication
middleware layer). `DefaultUserIdProvider` resolves `HubCallerContext::user_identifier()` from
`CLAIM_NAME_IDENTIFIER`.

When a connection is established through `/negotiate`, `HttpConnectionDispatcher` binds the
connection token to the negotiating principal (`principals_match_default` and
`compute_user_identity_key`):

- Preferred identity claim precedence: `sub` → `NameIdentifier` → `UPN` (with issuer matching).
- Fallback all-claims comparison ignores claim order and unauthenticated identities.
- Claimless named identities compare case-insensitively (except HTTP/HTTPS URI names, which are
  case-sensitive) and never match a claim-based `Name` identity.
- A transport request presenting a different user receives `403 Forbidden`.

## Authentication refresh (`POST /refresh`)

For long-lived connections using expiring tokens (JWTs or cookies), enable authentication refresh
on `HttpConnectionDispatcherOptions`:

- Set `transport_options.enable_authentication_refresh = true` to expose `POST <pattern>/refresh`
  and include `tokenLifetimeSeconds` in `/negotiate` responses when the principal carries
  `expires_utc_ms`.
- Optionally set `transport_options.close_on_authentication_expiration = true` so
  `HttpConnectionManager::scan()` signals `connection_closed_requested` when a connection's
  authentication ticket expires.
- Clients send `POST <pattern>/refresh` with the refreshed credentials and the required
  `X-SignalR-Connection-Token` header (`HEADER_CONNECTION_TOKEN`; query-only `?id=` is rejected
  with `400 Bad Request`).
- `validate_authentication_refresh` verifies the refreshed principal belongs to the same identity
  (and rejects `IdentityKind::Windows` by default unless overridden via
  `on_authentication_refresh`), updates the connection's `ClaimsPrincipal`, and invokes
  `Hub::on_authentication_refreshed`.
