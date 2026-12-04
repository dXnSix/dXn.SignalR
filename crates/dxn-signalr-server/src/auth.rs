//! Principal, identity, user ID provider, authorization policy, and authentication refresh types.

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync};

use crate::{connection::HubConnectionContext, error::ServerError};

/// Standard `NameIdentifier` claim URI used by ASP.NET Core's `DefaultUserIdProvider`.
pub const CLAIM_NAME_IDENTIFIER: &str =
    "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/nameidentifier";
/// Standard `Name` claim URI.
pub const CLAIM_NAME: &str = "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name";
/// Standard `UPN` claim URI.
pub const CLAIM_UPN: &str = "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/upn";
/// Standard `Role` claim URI.
pub const CLAIM_ROLE: &str = "http://schemas.microsoft.com/ws/2008/06/identity/claims/role";
/// Default local authority issuer name.
pub const DEFAULT_ISSUER: &str = "LOCAL AUTHORITY";

/// A single identity claim (`type`, `value`, `issuer`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Claim {
    /// Claim type (e.g. `"sub"`, `CLAIM_NAME_IDENTIFIER`, `"role"`).
    pub claim_type: String,
    /// Claim value.
    pub value: String,
    /// Claim issuer (defaults to [`DEFAULT_ISSUER`]).
    pub issuer: String,
}

impl Claim {
    /// Creates a claim with the default issuer.
    pub fn new(claim_type: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            claim_type: claim_type.into(),
            value: value.into(),
            issuer: DEFAULT_ISSUER.to_string(),
        }
    }

    /// Creates a claim with an explicit issuer.
    pub fn with_issuer(
        claim_type: impl Into<String>,
        value: impl Into<String>,
        issuer: impl Into<String>,
    ) -> Self {
        Self {
            claim_type: claim_type.into(),
            value: value.into(),
            issuer: issuer.into(),
        }
    }
}

/// Kind of identity carried by [`ClaimsIdentity`], preserving ASP.NET Core identity binding rules.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IdentityKind {
    /// Standard `ClaimsIdentity` (Bearer/JWT/Cookie/etc.).
    Standard,
    /// Generic named identity (`GenericIdentity`).
    Generic,
    /// Windows/Negotiate/NTLM identity (`WindowsIdentity`, rejected by auth refresh by default).
    Windows,
    /// Custom `IIdentity` implementation with a custom type name.
    Custom(String),
}

/// A single identity within a [`ClaimsPrincipal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimsIdentity {
    /// Optional identity name.
    pub name: Option<String>,
    /// Authentication scheme / type (non-empty means authenticated unless overridden).
    pub authentication_type: Option<String>,
    /// Explicit authentication flag.
    pub is_authenticated: bool,
    /// Identity kind (Standard, Generic, Windows, Custom).
    pub kind: IdentityKind,
    /// Claims belonging to this identity.
    pub claims: Vec<Claim>,
}

impl ClaimsIdentity {
    /// Creates an unauthenticated anonymous identity.
    pub fn anonymous() -> Self {
        Self {
            name: None,
            authentication_type: None,
            is_authenticated: false,
            kind: IdentityKind::Standard,
            claims: Vec::new(),
        }
    }

    /// Creates a standard authenticated identity with the given scheme and claims.
    pub fn authenticated(auth_type: impl Into<String>, claims: Vec<Claim>) -> Self {
        let name = claims
            .iter()
            .find(|c| c.claim_type == CLAIM_NAME || c.claim_type == "name")
            .map(|c| c.value.clone());
        Self {
            name,
            authentication_type: Some(auth_type.into()),
            is_authenticated: true,
            kind: IdentityKind::Standard,
            claims,
        }
    }

    /// Creates a named claimless authenticated identity (e.g. `GenericIdentity` or custom).
    pub fn named(
        name: impl Into<String>,
        auth_type: impl Into<String>,
        kind: IdentityKind,
    ) -> Self {
        Self {
            name: Some(name.into()),
            authentication_type: Some(auth_type.into()),
            is_authenticated: true,
            kind,
            claims: Vec::new(),
        }
    }
}

/// Security principal attached to a SignalR connection (ASP.NET Core `ClaimsPrincipal`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClaimsPrincipal {
    /// Ordered identities belonging to this principal.
    pub identities: Vec<ClaimsIdentity>,
    /// Optional authentication ticket expiration timestamp in Unix epoch milliseconds.
    pub expires_utc_ms: Option<i64>,
    /// Optional authentication scheme that produced this principal.
    pub authentication_scheme: Option<String>,
}

impl ClaimsPrincipal {
    /// Creates an anonymous (unauthenticated) principal.
    pub fn anonymous() -> Self {
        Self {
            identities: vec![ClaimsIdentity::anonymous()],
            expires_utc_ms: None,
            authentication_scheme: None,
        }
    }

    /// Creates an authenticated principal with a single standard identity and claims.
    pub fn authenticated(auth_type: impl Into<String>, claims: Vec<Claim>) -> Self {
        let scheme = auth_type.into();
        Self {
            identities: vec![ClaimsIdentity::authenticated(scheme.clone(), claims)],
            expires_utc_ms: None,
            authentication_scheme: Some(scheme),
        }
    }

    /// Creates an authenticated principal with a `NameIdentifier` (`sub`) claim and optional name.
    pub fn with_user_id(user_id: impl Into<String>) -> Self {
        let uid = user_id.into();
        Self::authenticated(
            "Bearer",
            vec![
                Claim::new(CLAIM_NAME_IDENTIFIER, uid.clone()),
                Claim::new(CLAIM_NAME, uid),
            ],
        )
    }

    /// Creates a Windows-identity principal (`WindowsIdentity`).
    pub fn windows(account_name: impl Into<String>) -> Self {
        Self {
            identities: vec![ClaimsIdentity::named(
                account_name,
                "Negotiate",
                IdentityKind::Windows,
            )],
            expires_utc_ms: None,
            authentication_scheme: Some("Negotiate".to_string()),
        }
    }

    /// Attaches an authentication expiration timestamp in epoch milliseconds.
    pub fn with_expiration(mut self, expires_utc_ms: i64) -> Self {
        self.expires_utc_ms = Some(expires_utc_ms);
        self
    }

    /// Returns `true` if any identity on this principal is authenticated.
    pub fn is_authenticated(&self) -> bool {
        self.identities.iter().any(|i| i.is_authenticated)
    }

    /// Returns `true` if any identity on this principal is a Windows identity.
    pub fn is_windows(&self) -> bool {
        self.identities
            .iter()
            .any(|i| matches!(i.kind, IdentityKind::Windows))
    }

    /// Returns the first matching claim value across all identities.
    pub fn find_first(&self, claim_type: &str) -> Option<&Claim> {
        self.identities
            .iter()
            .flat_map(|i| i.claims.iter())
            .find(|c| c.claim_type == claim_type)
    }

    /// Returns whether the principal carries a claim of `claim_type` (optionally matching `value`).
    pub fn has_claim(&self, claim_type: &str, value: Option<&str>) -> bool {
        self.identities
            .iter()
            .flat_map(|i| i.claims.iter())
            .any(|c| c.claim_type == claim_type && value.is_none_or(|v| c.value == v))
    }

    /// Returns the primary identity's name, if any.
    pub fn name(&self) -> Option<&str> {
        self.identities
            .iter()
            .find_map(|i| i.name.as_deref())
            .or_else(|| self.find_first(CLAIM_NAME).map(|c| c.value.as_str()))
    }
}

/// Resolves the SignalR `UserIdentifier` for a connection (ASP.NET Core `IUserIdProvider`).
pub trait UserIdProvider: MaybeSendSync {
    /// Returns the user identifier string for `connection`, or `None` if unmapped.
    fn get_user_id(&self, connection: &HubConnectionContext) -> Option<String>;
}

/// Default [`UserIdProvider`] reading `CLAIM_NAME_IDENTIFIER` (ASP.NET Core `DefaultUserIdProvider`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultUserIdProvider;

impl UserIdProvider for DefaultUserIdProvider {
    fn get_user_id(&self, connection: &HubConnectionContext) -> Option<String> {
        connection
            .user()
            .find_first(CLAIM_NAME_IDENTIFIER)
            .map(|c| c.value.clone())
    }
}

/// A single authorization requirement evaluated against a [`ClaimsPrincipal`] and optional resource.
pub trait AuthorizationRequirement: MaybeSendSync + std::fmt::Debug {
    /// Human-readable requirement identifier for policy combination tests.
    fn name(&self) -> &str;
    /// Evaluates whether `user` satisfies this requirement for the given hub invocation resource.
    fn is_satisfied(
        &self,
        user: &ClaimsPrincipal,
        resource: Option<&HubInvocationResource>,
    ) -> bool;
}

/// Resource passed to authorization handlers during hub method authorization (ASP.NET Core
/// `HubInvocationContext` resource).
#[derive(Debug, Clone)]
pub struct HubInvocationResource {
    /// Hub type or logical name.
    pub hub_name: String,
    /// Invoked method name.
    pub method_name: String,
    /// Connection ID.
    pub connection_id: String,
    /// Optional metadata properties.
    pub properties: BTreeMap<String, String>,
}

/// A built-in claim requirement.
#[derive(Debug, Clone)]
pub struct ClaimRequirement {
    /// Required claim type.
    pub claim_type: String,
    /// Optional required claim value.
    pub allowed_values: Vec<String>,
}

impl AuthorizationRequirement for ClaimRequirement {
    fn name(&self) -> &str {
        &self.claim_type
    }

    fn is_satisfied(
        &self,
        user: &ClaimsPrincipal,
        _resource: Option<&HubInvocationResource>,
    ) -> bool {
        if self.allowed_values.is_empty() {
            user.has_claim(&self.claim_type, None)
        } else {
            self.allowed_values
                .iter()
                .any(|v| user.has_claim(&self.claim_type, Some(v)))
        }
    }
}

/// A built-in authenticated-user requirement.
#[derive(Debug, Default, Clone)]
pub struct DenyAnonymousRequirement;

impl AuthorizationRequirement for DenyAnonymousRequirement {
    fn name(&self) -> &str {
        "DenyAnonymous"
    }

    fn is_satisfied(
        &self,
        user: &ClaimsPrincipal,
        _resource: Option<&HubInvocationResource>,
    ) -> bool {
        user.is_authenticated()
    }
}

/// Composable authorization policy (ASP.NET Core `AuthorizationPolicy`).
#[derive(Debug, Clone, Default)]
pub struct AuthorizePolicy {
    /// Optional policy name.
    pub name: Option<String>,
    /// Authentication schemes specified on this policy (rejected on hub methods per ASP.NET Core).
    pub authentication_schemes: Vec<String>,
    /// Requirements that must all succeed.
    pub requirements: Vec<Arc<dyn AuthorizationRequirement>>,
}

impl AuthorizePolicy {
    /// Creates an empty policy builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Requires an authenticated principal.
    pub fn require_authenticated_user(mut self) -> Self {
        self.requirements.push(Arc::new(DenyAnonymousRequirement));
        self
    }

    /// Requires a claim of `claim_type` (with any value).
    pub fn require_claim(mut self, claim_type: impl Into<String>) -> Self {
        self.requirements.push(Arc::new(ClaimRequirement {
            claim_type: claim_type.into(),
            allowed_values: Vec::new(),
        }));
        self
    }

    /// Requires a claim of `claim_type` matching one of `values`.
    pub fn require_claim_value(
        mut self,
        claim_type: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.requirements.push(Arc::new(ClaimRequirement {
            claim_type: claim_type.into(),
            allowed_values: vec![value.into()],
        }));
        self
    }

    /// Adds a custom requirement.
    pub fn require(mut self, requirement: Arc<dyn AuthorizationRequirement>) -> Self {
        self.requirements.push(requirement);
        self
    }

    /// Adds an explicit authentication scheme.
    pub fn with_scheme(mut self, scheme: impl Into<String>) -> Self {
        self.authentication_schemes.push(scheme.into());
        self
    }

    /// Combines multiple policies into one.
    pub fn combine(policies: &[AuthorizePolicy]) -> AuthorizePolicy {
        let mut combined = AuthorizePolicy::new();
        for p in policies {
            combined
                .authentication_schemes
                .extend(p.authentication_schemes.iter().cloned());
            combined.requirements.extend(p.requirements.iter().cloned());
        }
        combined
    }
}

/// Authorization metadata attached to a hub or hub method.
#[derive(Debug, Clone)]
pub enum AuthorizationMetadata {
    /// Default `[Authorize]` (requires default policy / authenticated user).
    DefaultAuthorize,
    /// Named policy `[Authorize("PolicyName")]`.
    NamedPolicy(String),
    /// Explicit authentication scheme `[Authorize(AuthenticationSchemes = "...")]`.
    Schemes(Vec<String>),
    /// Inline [`AuthorizePolicy`].
    ExplicitPolicy(AuthorizePolicy),
    /// Requirement-data metadata (`IAuthorizationRequirementData`).
    Requirement(Arc<dyn AuthorizationRequirement>),
    /// `[AllowAnonymous]`.
    AllowAnonymous,
}

/// Resolves named and fallback authorization policies (ASP.NET Core `IAuthorizationPolicyProvider`).
pub trait AuthorizationPolicyProvider: MaybeSendSync {
    /// Whether combined policies may be cached per `(provider, method)` pair.
    fn allows_caching_policies(&self) -> bool {
        true
    }
    /// Looks up a named policy.
    fn get_policy<'a>(
        &'a self,
        policy_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>>;
    /// Returns the default authorization policy.
    fn get_default_policy<'a>(&'a self) -> BoxFuture<'a, Result<AuthorizePolicy, ServerError>>;
    /// Returns the optional fallback authorization policy.
    fn get_fallback_policy<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>>;
}

/// Evaluates an [`AuthorizePolicy`] for a principal and invocation resource (ASP.NET Core
/// `IAuthorizationService`).
pub trait HubAuthorizationService: MaybeSendSync {
    /// Returns `Ok(true)` if authorized, `Ok(false)` if forbidden.
    fn authorize<'a>(
        &'a self,
        user: &'a ClaimsPrincipal,
        resource: Option<&'a HubInvocationResource>,
        policy: &'a AuthorizePolicy,
    ) -> BoxFuture<'a, Result<bool, ServerError>>;
}

/// Default [`HubAuthorizationService`] evaluating every requirement in the policy.
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultHubAuthorizationService;

impl HubAuthorizationService for DefaultHubAuthorizationService {
    fn authorize<'a>(
        &'a self,
        user: &'a ClaimsPrincipal,
        resource: Option<&'a HubInvocationResource>,
        policy: &'a AuthorizePolicy,
    ) -> BoxFuture<'a, Result<bool, ServerError>> {
        Box::pin(async move {
            if !policy.authentication_schemes.is_empty() {
                let matches_scheme = policy.authentication_schemes.iter().any(|scheme| {
                    user.authentication_scheme
                        .as_deref()
                        .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
                        || user.identities.iter().any(|id| {
                            id.authentication_type
                                .as_deref()
                                .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
                        })
                });
                if !matches_scheme {
                    return Err(ServerError::InvalidOperation(
                        "AuthenticationSchemes cannot be used for hub method authorization when the scheme does not match the connection authentication scheme."
                            .to_string(),
                    ));
                }
            }
            Ok(policy
                .requirements
                .iter()
                .all(|req| req.is_satisfied(user, resource)))
        })
    }
}

/// Context passed to `OnAuthenticationRefresh` callbacks when a connection refreshes credentials.
#[derive(Debug, Clone)]
pub struct AuthenticationRefreshContext {
    /// Connection identifier.
    pub connection_id: String,
    /// Principal currently bound to the connection.
    pub current_user: Option<ClaimsPrincipal>,
    /// Candidate replacement principal from the refresh request.
    pub new_user: Option<ClaimsPrincipal>,
    /// Optional new token expiration in Unix epoch milliseconds.
    pub new_expiration_ms: Option<i64>,
}

/// Callback invoked before swapping a connection's principal during authentication refresh.
pub type AuthenticationRefreshCallback = Arc<
    dyn Fn(AuthenticationRefreshContext) -> BoxFuture<'static, Result<bool, ServerError>>
        + Send
        + Sync,
>;

/// Callback invoked after a connection's principal has been updated.
pub type AuthenticationRefreshedCallback =
    Arc<dyn Fn(ClaimsPrincipal) -> BoxFuture<'static, Result<(), ServerError>> + Send + Sync>;

fn stable_identity_key(user: &ClaimsPrincipal) -> Option<(String, String)> {
    for claim_type in ["sub", CLAIM_NAME_IDENTIFIER, CLAIM_UPN] {
        if let Some(claim) = user.find_first(claim_type) {
            return Some((claim.issuer.clone(), claim.value.clone()));
        }
    }
    None
}

/// Evaluates ASP.NET Core SignalR's default authentication-refresh user-binding policy:
///
/// 1. If `user_id_provider` returns a non-`None` identifier for the current connection or candidate
///    principal, both identifiers must be equal (allowing other claims to change when the user
///    identifier remains stable, and rejecting user-identifier changes before publication).
/// 2. If `user_id_provider` returns `None` for both, falls back to standard identity claim
///    comparison (`sub`, `NameIdentifier`, `UPN` with matching issuer).
/// 3. Distinct anonymous (unauthenticated) principals are permitted; authenticated principals
///    lacking any stable identity claim are rejected.
pub fn validate_authentication_refresh(
    connection: &HubConnectionContext,
    new_user: &ClaimsPrincipal,
    user_id_provider: &dyn UserIdProvider,
) -> bool {
    let current_user = connection.user();
    let current_uid = connection
        .user_identifier()
        .or_else(|| user_id_provider.get_user_id(connection));

    // Evaluate candidate user ID against a temporary view of the connection context.
    let probe = HubConnectionContext::new(
        connection.connection_id(),
        connection.sink().clone(),
        connection.options().clone(),
    );
    probe.set_user(new_user.clone());
    let new_uid = user_id_provider.get_user_id(&probe);

    if current_uid.is_some() || new_uid.is_some() {
        return current_uid == new_uid;
    }

    if !current_user.is_authenticated() && !new_user.is_authenticated() {
        return true;
    }

    if current_user.is_windows() || new_user.is_windows() {
        return false;
    }

    match (
        stable_identity_key(&current_user),
        stable_identity_key(new_user),
    ) {
        (Some(cur), Some(next)) => cur == next,
        _ => false,
    }
}
