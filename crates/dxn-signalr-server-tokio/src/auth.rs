//! Transport-level user binding and authentication refresh identity validation helpers,
//! matching ASP.NET Core's `UserIdentitySnapshot` and principal comparison rules.

use dxn_signalr_server::{
    Claim, ClaimsIdentity, ClaimsPrincipal, ServerError, CLAIM_NAME_IDENTIFIER, CLAIM_UPN,
};

/// Preferred identity claim types evaluated in exact ASP.NET Core precedence order.
const PREFERRED_CLAIM_TYPES: [&str; 3] = ["sub", CLAIM_NAME_IDENTIFIER, CLAIM_UPN];

/// Canonical identity key used to bind a negotiated connection token to its original principal
/// across `/negotiate`, initial `GET`, Long Polling polls, `POST` sends, `DELETE`, and `/refresh`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UserIdentityKey {
    /// Authentication scheme / type of the first authenticated identity.
    pub authentication_type: String,
    /// Stable claim or name key (issuer + claim type + normalized value).
    pub key: String,
}

/// Immutable snapshot of a principal's identity captured eagerly at negotiate or bind time,
/// mirroring ASP.NET Core's internal `UserIdentitySnapshot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserIdentitySnapshot {
    /// Matched one of the preferred identity claims (`sub`, `NameIdentifier`, `Upn`).
    PreferredClaim {
        /// Exact claim type.
        claim_type: String,
        /// Non-empty claim value.
        value: String,
        /// Claim issuer.
        issuer: String,
    },
    /// No preferred claim was present; all authenticated claims sorted canonically by
    /// `(claim_type, value, issuer)`.
    AllAuthenticatedClaims(Vec<(String, String, String)>),
    /// No authenticated claims were present; fell back to the first authenticated identity's
    /// non-empty `name`.
    Name(String),
}

impl UserIdentitySnapshot {
    /// Captures `principal`'s identity, or `None` when the principal has no authenticated claims
    /// or non-empty authenticated identity name.
    pub fn capture(principal: Option<&ClaimsPrincipal>) -> Option<Self> {
        let user = principal?;

        if let Some((claim_type, value, issuer)) = find_preferred_claim(user) {
            return Some(Self::PreferredClaim {
                claim_type,
                value,
                issuer,
            });
        }

        let mut first_authenticated_identity: Option<&ClaimsIdentity> = None;
        let mut authenticated_claims: Vec<(String, String, String)> = Vec::new();

        for identity in &user.identities {
            if !identity.is_authenticated {
                continue;
            }
            if first_authenticated_identity.is_none() {
                first_authenticated_identity = Some(identity);
            }
            for claim in &identity.claims {
                authenticated_claims.push((
                    claim.claim_type.clone(),
                    claim.value.clone(),
                    claim.issuer.clone(),
                ));
            }
        }

        if authenticated_claims.is_empty() {
            let name = first_authenticated_identity.and_then(|id| id.name.as_deref())?;
            if name.is_empty() {
                return None;
            }
            return Some(Self::Name(name.to_string()));
        }

        authenticated_claims.sort_unstable();
        Some(Self::AllAuthenticatedClaims(authenticated_claims))
    }

    /// Determines whether two captured identity snapshots refer to the same user.
    ///
    /// Two principals that both lack an identifiable authenticated identity (`None` / `None`)
    /// match because neither is bound to a user.
    pub fn matches(current: Option<&Self>, incoming: Option<&Self>) -> bool {
        match (current, incoming) {
            (None, None) => true,
            (Some(a), Some(b)) => match (a, b) {
                (
                    Self::PreferredClaim {
                        claim_type: t1,
                        value: v1,
                        issuer: i1,
                    },
                    Self::PreferredClaim {
                        claim_type: t2,
                        value: v2,
                        issuer: i2,
                    },
                ) => t1 == t2 && v1 == v2 && i1 == i2,
                (Self::AllAuthenticatedClaims(c1), Self::AllAuthenticatedClaims(c2)) => c1 == c2,
                (Self::Name(n1), Self::Name(n2)) => {
                    if is_http_uri(n2) {
                        n1 == n2
                    } else {
                        n1.eq_ignore_ascii_case(n2)
                    }
                }
                _ => false,
            },
            _ => false,
        }
    }
}

fn find_preferred_claim(user: &ClaimsPrincipal) -> Option<(String, String, String)> {
    for identity in &user.identities {
        if !identity.is_authenticated {
            continue;
        }
        for claim_type in PREFERRED_CLAIM_TYPES {
            if let Some(claim) = identity
                .claims
                .iter()
                .find(|c| c.claim_type == claim_type && !c.value.is_empty())
            {
                return Some((
                    claim.claim_type.clone(),
                    claim.value.clone(),
                    claim.issuer.clone(),
                ));
            }
        }
    }
    None
}

fn is_http_uri(value: &str) -> bool {
    let prefix7 = value.get(..7).unwrap_or_default();
    let prefix8 = value.get(..8).unwrap_or_default();
    prefix7.eq_ignore_ascii_case("http://") || prefix8.eq_ignore_ascii_case("https://")
}

/// Computes the canonical [`UserIdentityKey`] for `principal`, if it has a stable authenticated
/// identity.
pub fn compute_user_identity_key(principal: &ClaimsPrincipal) -> Option<UserIdentityKey> {
    let first_auth = principal.identities.iter().find(|i| i.is_authenticated)?;
    let auth_type = first_auth.authentication_type.clone().unwrap_or_default();

    let snapshot = UserIdentitySnapshot::capture(Some(principal))?;
    let key = match snapshot {
        UserIdentitySnapshot::PreferredClaim {
            claim_type,
            value,
            issuer,
        } => {
            // Find the authentication_type of the identity that carried the preferred claim.
            let matched_auth_type = principal
                .identities
                .iter()
                .find(|id| {
                    id.is_authenticated
                        && id.claims.iter().any(|c| {
                            c.claim_type == claim_type && c.value == value && c.issuer == issuer
                        })
                })
                .and_then(|id| id.authentication_type.clone())
                .unwrap_or(auth_type);
            return Some(UserIdentityKey {
                authentication_type: matched_auth_type,
                key: format!("preferred:{issuer}\0{claim_type}\0{value}"),
            });
        }
        UserIdentitySnapshot::AllAuthenticatedClaims(claims) => {
            let mut buf = String::from("claims:");
            for (ct, val, iss) in claims {
                buf.push_str(&iss);
                buf.push('\0');
                buf.push_str(&ct);
                buf.push('\0');
                buf.push_str(&val);
                buf.push('\x1f');
            }
            buf
        }
        UserIdentitySnapshot::Name(name) => {
            if is_http_uri(&name) {
                format!("name:{name}")
            } else {
                format!("name:{}", name.to_ascii_lowercase())
            }
        }
    };

    Some(UserIdentityKey {
        authentication_type: auth_type,
        key,
    })
}

/// Evaluates whether `incoming` matches the connection's `bound` principal under ASP.NET Core's
/// default connection-binding rules (preferred claims, fallback claims, issuer matching, claimless
/// named identities, and anonymous handling).
pub fn principals_match_default(
    bound: Option<&ClaimsPrincipal>,
    incoming: Option<&ClaimsPrincipal>,
) -> Result<bool, ServerError> {
    let current_snapshot = UserIdentitySnapshot::capture(bound);
    let incoming_snapshot = UserIdentitySnapshot::capture(incoming);
    Ok(UserIdentitySnapshot::matches(
        current_snapshot.as_ref(),
        incoming_snapshot.as_ref(),
    ))
}

/// Compares two [`ClaimsPrincipal`] values for full identity and claim content equality
/// (mirroring ASP.NET Core `HttpConnectionContext.ClaimsPrincipalContentEquals`).
pub fn claims_principal_content_equals(
    current: &ClaimsPrincipal,
    incoming: &ClaimsPrincipal,
) -> bool {
    if current.identities.len() != incoming.identities.len() {
        return false;
    }
    current
        .identities
        .iter()
        .zip(&incoming.identities)
        .all(|(a, b)| claims_identity_content_equals(a, b))
}

fn claims_identity_content_equals(current: &ClaimsIdentity, incoming: &ClaimsIdentity) -> bool {
    if current.authentication_type != incoming.authentication_type
        || current.is_authenticated != incoming.is_authenticated
        || current.kind != incoming.kind
        || current.name != incoming.name
        || current.claims.len() != incoming.claims.len()
    {
        return false;
    }
    current
        .claims
        .iter()
        .zip(&incoming.claims)
        .all(|(a, b)| claim_content_equals(a, b))
}

fn claim_content_equals(current: &Claim, incoming: &Claim) -> bool {
    current.claim_type == incoming.claim_type
        && current.value == incoming.value
        && current.issuer == incoming.issuer
}
