//! Transport-level user binding and authentication refresh identity validation helpers.

use dxn_signalr_server::{ClaimsPrincipal, ServerError};

/// Canonical identity key used to bind a negotiated connection token to its original principal
/// across `/negotiate`, initial `GET`, Long Polling polls, `POST` sends, `DELETE`, and `/refresh`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UserIdentityKey {
    /// Authentication scheme / type of the first authenticated identity.
    pub authentication_type: String,
    /// Stable claim or name key (issuer + claim type + normalized value).
    pub key: String,
}

/// Computes the canonical [`UserIdentityKey`] for `principal`, if it has a stable authenticated
/// identity.
pub fn compute_user_identity_key(_principal: &ClaimsPrincipal) -> Option<UserIdentityKey> {
    todo!("Wave 2 (server-tokio): compute_user_identity_key")
}

/// Evaluates whether `incoming` matches the connection's `bound` principal under ASP.NET Core's
/// default connection-binding rules (preferred claims, fallback claims, issuer matching, claimless
/// named identities, and anonymous handling).
pub fn principals_match_default(
    _bound: Option<&ClaimsPrincipal>,
    _incoming: Option<&ClaimsPrincipal>,
) -> Result<bool, ServerError> {
    todo!("Wave 2 (server-tokio): principals_match_default")
}
