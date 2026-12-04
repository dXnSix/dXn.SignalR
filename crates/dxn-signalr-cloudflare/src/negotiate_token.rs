//! Stateless HMAC-SHA256 signed `connectionToken` minting and verification.
//!
//! Signing the negotiate `connectionToken` at the Edge Worker allows `POST /{hub}/negotiate`
//! to stay 100% stateless (**zero Durable Object wake**) while cryptographically binding
//! `{shard_id, conn_id, user_id, claims, exp_ms, hub_path}` for the subsequent WebSocket upgrade.

use std::sync::atomic::{AtomicU64, Ordering};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::error::CloudflareError;

type HmacSha256 = Hmac<Sha256>;

static CONNECTION_SEQ: AtomicU64 = AtomicU64::new(1);

/// Default lifetime of a signed `/negotiate` `connectionToken` (60 seconds).
pub const DEFAULT_TOKEN_TTL_MS: i64 = 60_000;

/// Claims embedded inside an HMAC-SHA256–signed Cloudflare SignalR `connectionToken`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionTokenPayload {
    /// Target Durable Object shard name.
    pub shard_id: String,
    /// Public SignalR connection identifier (`connectionId`).
    pub conn_id: String,
    /// Verified user identifier, if authenticated during `/negotiate`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    /// Verified authentication type (e.g. `"Bearer"`, `"Basic"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_type: Option<String>,
    /// Compact verified `(claim_type, claim_value)` pairs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub claims: Vec<(String, String)>,
    /// Absolute Unix epoch expiration timestamp in milliseconds.
    pub exp_ms: i64,
    /// Normalized hub path (e.g. `"/test"`, `"/hubs/sharded/room-1"`).
    pub hub_path: String,
}

/// Stateless HMAC-SHA256 signer and verifier for SignalR `connectionToken`s.
#[derive(Clone)]
pub struct ConnectionTokenSigner {
    secret: Vec<u8>,
    ttl_ms: i64,
}

impl std::fmt::Debug for ConnectionTokenSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionTokenSigner")
            .field("ttl_ms", &self.ttl_ms)
            .finish_non_exhaustive()
    }
}

impl ConnectionTokenSigner {
    /// Creates a new signer using `secret` (must be non-empty).
    pub fn new(secret: impl Into<Vec<u8>>) -> Result<Self, CloudflareError> {
        let secret = secret.into();
        if secret.is_empty() {
            return Err(CloudflareError::InvalidConfig(
                "connection token signing secret must not be empty".to_string(),
            ));
        }
        Ok(Self {
            secret,
            ttl_ms: DEFAULT_TOKEN_TTL_MS,
        })
    }

    /// Overrides the default token validity period in milliseconds.
    pub fn with_ttl_ms(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = ttl_ms.max(1);
        self
    }

    /// Returns the configured token TTL in milliseconds.
    pub fn ttl_ms(&self) -> i64 {
        self.ttl_ms
    }

    /// Signs `payload` into a compact URL-safe token `<base64url(payload)>.<base64url(mac)>`.
    pub fn sign(&self, payload: &ConnectionTokenPayload) -> Result<String, CloudflareError> {
        let json = serde_json::to_vec(payload)?;
        let encoded_payload = URL_SAFE_NO_PAD.encode(json);
        let mut mac = HmacSha256::new_from_slice(&self.secret)
            .map_err(|e| CloudflareError::InvalidConfig(e.to_string()))?;
        mac.update(encoded_payload.as_bytes());
        let sig = mac.finalize().into_bytes();
        let encoded_sig = URL_SAFE_NO_PAD.encode(sig);
        Ok(format!("{encoded_payload}.{encoded_sig}"))
    }

    /// Verifies `token` signature (constant-time) and expiration against `now_ms`.
    pub fn verify(
        &self,
        token: &str,
        now_ms: i64,
    ) -> Result<ConnectionTokenPayload, CloudflareError> {
        let Some((encoded_payload, encoded_sig)) = token.split_once('.') else {
            return Err(CloudflareError::InvalidToken(
                "malformed connection token: missing signature separator".to_string(),
            ));
        };
        if encoded_sig.contains('.') {
            return Err(CloudflareError::InvalidToken(
                "malformed connection token: unexpected extra segment".to_string(),
            ));
        }
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(encoded_sig)
            .map_err(|_| CloudflareError::InvalidToken("invalid signature encoding".to_string()))?;

        let mut mac = HmacSha256::new_from_slice(&self.secret)
            .map_err(|e| CloudflareError::InvalidConfig(e.to_string()))?;
        mac.update(encoded_payload.as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| {
            CloudflareError::InvalidToken("connection token signature verification failed".into())
        })?;

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(encoded_payload)
            .map_err(|_| CloudflareError::InvalidToken("invalid payload encoding".to_string()))?;
        let payload: ConnectionTokenPayload = serde_json::from_slice(&payload_bytes)
            .map_err(|e| CloudflareError::InvalidToken(format!("invalid token payload: {e}")))?;

        if now_ms > payload.exp_ms {
            return Err(CloudflareError::InvalidToken(
                "connection token has expired".to_string(),
            ));
        }
        Ok(payload)
    }
}

/// Generates a compact, URL-safe unique SignalR connection identifier without requiring OS
/// `getrandom` bindings on `wasm32-unknown-unknown`.
pub fn generate_connection_id(now_ms: i64) -> String {
    let seq = CONNECTION_SEQ.fetch_add(1, Ordering::Relaxed);
    let entropy = platform_entropy_u64(now_ms, seq);
    let mut raw = [0u8; 16];
    raw[..8].copy_from_slice(&(now_ms as u64).to_be_bytes());
    raw[8..].copy_from_slice(&(entropy ^ seq.rotate_left(17)).to_be_bytes());
    URL_SAFE_NO_PAD.encode(raw)
}

#[cfg(target_arch = "wasm32")]
fn platform_entropy_u64(now_ms: i64, seq: u64) -> u64 {
    let r1 = (js_sys::Math::random() * (u32::MAX as f64)) as u64;
    let r2 = (js_sys::Math::random() * (u32::MAX as f64)) as u64;
    ((r1 << 32) | r2) ^ (now_ms as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ seq
}

#[cfg(not(target_arch = "wasm32"))]
fn platform_entropy_u64(now_ms: i64, seq: u64) -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    let mut hasher = RandomState::new().build_hasher();
    hasher.write_i64(now_ms);
    hasher.write_u64(seq);
    hasher.finish()
}
