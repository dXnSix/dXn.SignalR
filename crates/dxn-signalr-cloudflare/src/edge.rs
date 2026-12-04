//! Stateless Edge Worker router: CORS preflight, JWT/Bearer/`?access_token` auth, header
//! sanitization, pluggable [`ShardRouter`], stateless `/negotiate` (zero DO wake), WebSocket
//! upgrade routing, and strict public blocking of internal `/__dispatch` & `/__coordinator`.

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use dxn_signalr_protocol::{
    MaybeSendSync, NegotiateError, NegotiatePayload, NegotiateProtocol, NegotiateResponseV0,
    NegotiateResponseV1, TransportSpec,
};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::{
    error::CloudflareError,
    negotiate_token::{generate_connection_id, ConnectionTokenPayload, ConnectionTokenSigner},
};

type HmacSha256 = Hmac<Sha256>;

/// Trusted internal header carrying the verified SignalR connection ID from Edge Worker to DO.
pub const HEADER_CONNECTION_ID: &str = "x-signalr-connection-id";
/// Trusted internal header carrying the resolved Durable Object shard ID.
pub const HEADER_SHARD_ID: &str = "x-signalr-shard-id";
/// Trusted internal header carrying the verified user ID.
pub const HEADER_USER_ID: &str = "x-signalr-user-id";
/// Trusted internal header carrying the verified authentication scheme/type.
pub const HEADER_AUTH_TYPE: &str = "x-signalr-auth-type";
/// Trusted internal header carrying JSON-encoded verified `(claim_type, claim_value)` pairs.
pub const HEADER_CLAIMS: &str = "x-signalr-claims";
/// Trusted internal header carrying the normalized hub path.
pub const HEADER_HUB_PATH: &str = "x-signalr-hub-path";

/// Runtime-agnostic HTTP request representation processed by [`EdgeWorkerRouter`].
#[derive(Debug, Clone)]
pub struct EdgeHttpRequest {
    /// HTTP method (`"GET"`, `"POST"`, `"OPTIONS"`, etc.).
    pub method: String,
    /// Request path without query string (e.g. `"/test/negotiate"`).
    pub path: String,
    /// Parsed query string key/value pairs.
    pub query: BTreeMap<String, String>,
    /// Case-insensitive HTTP headers (normalized to lowercase keys).
    pub headers: BTreeMap<String, String>,
}

impl EdgeHttpRequest {
    /// Creates a new [`EdgeHttpRequest`] from method and path (optionally including `?query`).
    pub fn new(method: impl Into<String>, path_and_query: &str) -> Self {
        let (path, query) = split_path_and_query(path_and_query);
        Self {
            method: method.into().to_ascii_uppercase(),
            path,
            query,
            headers: BTreeMap::new(),
        }
    }

    /// Inserts a header (normalized to lowercase name).
    pub fn with_header(mut self, name: impl AsRef<str>, value: impl Into<String>) -> Self {
        self.headers
            .insert(name.as_ref().to_ascii_lowercase(), value.into());
        self
    }

    /// Reads a header case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// Reads a query parameter by key.
    pub fn query_param(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(String::as_str)
    }
}

/// Runtime-agnostic HTTP response returned directly by [`EdgeWorkerRouter`] (for CORS preflight,
/// `/negotiate`, auth errors, and blocked internal routes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeHttpResponse {
    /// HTTP status code.
    pub status: u16,
    /// Response headers.
    pub headers: BTreeMap<String, String>,
    /// Response body bytes.
    pub body: Vec<u8>,
}

impl EdgeHttpResponse {
    /// Constructs a JSON response with status code and `application/json` content type.
    pub fn json(status: u16, body: Vec<u8>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert(
            "content-type".to_string(),
            "application/json; charset=utf-8".to_string(),
        );
        Self {
            status,
            headers,
            body,
        }
    }

    /// Constructs a plain-text response.
    pub fn text(status: u16, body: impl Into<String>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert(
            "content-type".to_string(),
            "text/plain; charset=utf-8".to_string(),
        );
        Self {
            status,
            headers,
            body: body.into().into_bytes(),
        }
    }

    /// Constructs an empty response with status code.
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: BTreeMap::new(),
            body: Vec::new(),
        }
    }

    /// Returns the response body as a UTF-8 string slice, if valid UTF-8.
    pub fn body_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.body).ok()
    }
}

/// Result of routing an incoming Edge Worker HTTP request.
#[derive(Debug, Clone)]
pub enum EdgeRouteAction {
    /// Respond immediately at the Edge without waking any Durable Object (CORS preflight,
    /// stateless `/negotiate`, auth failure, or blocked `/__dispatch`).
    Respond(EdgeHttpResponse),
    /// Forward the validated WebSocket upgrade request to the exact target Durable Object shard.
    ForwardWebSocketToDo {
        /// Target Durable Object shard identifier.
        shard_id: String,
        /// Verified SignalR connection identifier.
        connection_id: String,
        /// Verified user identifier, if authenticated.
        user_id: Option<String>,
        /// Verified authentication type/scheme.
        auth_type: Option<String>,
        /// Verified `(claim_type, claim_value)` pairs.
        claims: Vec<(String, String)>,
        /// Normalized hub path.
        hub_path: String,
        /// Sanitized headers with all untrusted client `X-SignalR-*` headers stripped and
        /// verified internal headers injected.
        sanitized_headers: BTreeMap<String, String>,
    },
}

/// CORS configuration applied to SignalR Edge Worker responses and `OPTIONS` preflight requests.
#[derive(Debug, Clone)]
pub struct CorsConfig {
    /// Allowed `Origin` values. When empty, reflects the incoming `Origin` header (or `*` when
    /// credentials are disabled).
    pub allowed_origins: Vec<String>,
    /// Whether to emit `Access-Control-Allow-Credentials: true` (required by browser SignalR
    /// clients using cookies or credentials).
    pub allow_credentials: bool,
    /// `Access-Control-Allow-Headers` value.
    pub allow_headers: String,
    /// `Access-Control-Allow-Methods` value.
    pub allow_methods: String,
    /// Optional `Access-Control-Max-Age` seconds.
    pub max_age_seconds: Option<u32>,
}

impl Default for CorsConfig {
    fn default() -> Self {
        Self {
            allowed_origins: Vec::new(),
            allow_credentials: true,
            allow_headers: "x-requested-with, x-signalr-user-agent, authorization, content-type"
                .to_string(),
            allow_methods: "GET, POST, OPTIONS".to_string(),
            max_age_seconds: Some(86_400),
        }
    }
}

impl CorsConfig {
    /// Applies CORS headers to `resp` based on `req`'s `Origin` header.
    pub fn apply(&self, req: &EdgeHttpRequest, resp: &mut EdgeHttpResponse) {
        let Some(origin) = req.header("origin") else {
            return;
        };
        let allowed = if self.allowed_origins.is_empty() {
            true
        } else {
            self.allowed_origins
                .iter()
                .any(|o| o == "*" || o.eq_ignore_ascii_case(origin))
        };
        if !allowed {
            return;
        }
        resp.headers.insert(
            "access-control-allow-origin".to_string(),
            origin.to_string(),
        );
        resp.headers
            .insert("vary".to_string(), "Origin".to_string());
        if self.allow_credentials {
            resp.headers.insert(
                "access-control-allow-credentials".to_string(),
                "true".to_string(),
            );
        }
        resp.headers.insert(
            "access-control-allow-headers".to_string(),
            self.allow_headers.clone(),
        );
        resp.headers.insert(
            "access-control-allow-methods".to_string(),
            self.allow_methods.clone(),
        );
        if let Some(max_age) = self.max_age_seconds {
            resp.headers
                .insert("access-control-max-age".to_string(), max_age.to_string());
        }
    }
}

/// Result of authenticating an incoming Edge Worker request before touching any Durable Object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthOutcome {
    /// Request authenticated with verified user identity and claims.
    Authenticated {
        /// Stable user identifier (`uid:<id>` WS tag).
        user_id: String,
        /// Authentication scheme/type (e.g. `"Bearer"`, `"Basic"`).
        auth_type: String,
        /// Compact `(claim_type, claim_value)` pairs propagated to the DO.
        claims: Vec<(String, String)>,
    },
    /// Request is anonymous (allowed only when authentication is not required).
    Anonymous,
    /// Request credentials are invalid or missing where required (`401 Unauthorized`).
    Rejected(String),
}

/// Pluggable Edge authentication validator executed before waking any Durable Object.
pub trait EdgeAuthValidator: MaybeSendSync {
    /// Validates `req` (Authorization header and/or `?access_token=` query parameter).
    fn authenticate(&self, req: &EdgeHttpRequest, now_ms: i64) -> AuthOutcome;
}

/// Permits all requests anonymously without requiring credentials.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAnonymousValidator;

impl EdgeAuthValidator for AllowAnonymousValidator {
    fn authenticate(&self, _req: &EdgeHttpRequest, _now_ms: i64) -> AuthOutcome {
        AuthOutcome::Anonymous
    }
}

/// Validates a static Bearer token (via `Authorization: Bearer <token>` or `?access_token=<token>`).
#[derive(Debug, Clone)]
pub struct StaticBearerValidator {
    expected_token: String,
    user_id: String,
}

impl StaticBearerValidator {
    /// Creates a validator accepting `expected_token` as `user_id`.
    pub fn new(expected_token: impl Into<String>, user_id: impl Into<String>) -> Self {
        Self {
            expected_token: expected_token.into(),
            user_id: user_id.into(),
        }
    }
}

impl EdgeAuthValidator for StaticBearerValidator {
    fn authenticate(&self, req: &EdgeHttpRequest, _now_ms: i64) -> AuthOutcome {
        if let Some((token, source)) = extract_bearer_or_query_token(req) {
            if constant_time_eq(token.as_bytes(), self.expected_token.as_bytes()) {
                return AuthOutcome::Authenticated {
                    user_id: self.user_id.clone(),
                    auth_type: "Bearer".to_string(),
                    claims: vec![
                        ("name".to_string(), self.user_id.clone()),
                        ("auth_source".to_string(), source.to_string()),
                    ],
                };
            }
            return AuthOutcome::Rejected("invalid bearer token".to_string());
        }
        AuthOutcome::Rejected("missing bearer token".to_string())
    }
}

/// Validates standard HS256 JWTs (`Authorization: Bearer <jwt>` or `?access_token=<jwt>`).
#[derive(Clone)]
pub struct JwtHs256Validator {
    secret: Vec<u8>,
    require_auth: bool,
}

impl std::fmt::Debug for JwtHs256Validator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtHs256Validator")
            .field("require_auth", &self.require_auth)
            .finish_non_exhaustive()
    }
}

impl JwtHs256Validator {
    /// Creates an HS256 JWT validator with `secret`.
    pub fn new(secret: impl Into<Vec<u8>>, require_auth: bool) -> Self {
        Self {
            secret: secret.into(),
            require_auth,
        }
    }

    /// Mints an HS256 JWT for testing or tooling convenience.
    pub fn sign_jwt(
        secret: &[u8],
        claims_json: &serde_json::Value,
    ) -> Result<String, CloudflareError> {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims_json)?);
        let signing_input = format!("{header}.{payload}");
        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| CloudflareError::InvalidConfig(e.to_string()))?;
        mac.update(signing_input.as_bytes());
        let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        Ok(format!("{signing_input}.{sig}"))
    }
}

impl EdgeAuthValidator for JwtHs256Validator {
    fn authenticate(&self, req: &EdgeHttpRequest, now_ms: i64) -> AuthOutcome {
        let Some((token, source)) = extract_bearer_or_query_token(req) else {
            return if self.require_auth {
                AuthOutcome::Rejected("missing JWT bearer token".to_string())
            } else {
                AuthOutcome::Anonymous
            };
        };
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return AuthOutcome::Rejected("malformed JWT".to_string());
        }
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let Ok(sig_bytes) = URL_SAFE_NO_PAD.decode(parts[2]) else {
            return AuthOutcome::Rejected("invalid JWT signature encoding".to_string());
        };
        let Ok(mut mac) = HmacSha256::new_from_slice(&self.secret) else {
            return AuthOutcome::Rejected("invalid JWT secret".to_string());
        };
        mac.update(signing_input.as_bytes());
        if mac.verify_slice(&sig_bytes).is_err() {
            return AuthOutcome::Rejected("JWT signature verification failed".to_string());
        }
        let Ok(payload_bytes) = URL_SAFE_NO_PAD.decode(parts[1]) else {
            return AuthOutcome::Rejected("invalid JWT payload encoding".to_string());
        };
        let Ok(payload_val) = serde_json::from_slice::<serde_json::Value>(&payload_bytes) else {
            return AuthOutcome::Rejected("invalid JWT JSON payload".to_string());
        };
        let Some(obj) = payload_val.as_object() else {
            return AuthOutcome::Rejected("JWT payload must be a JSON object".to_string());
        };
        if let Some(exp) = obj.get("exp").and_then(|v| v.as_i64()) {
            let now_secs = now_ms / 1_000;
            if now_secs > exp {
                return AuthOutcome::Rejected("JWT has expired".to_string());
            }
        }
        let user_id = obj
            .get("sub")
            .and_then(|v| v.as_str())
            .or_else(|| obj.get("name").and_then(|v| v.as_str()))
            .unwrap_or("jwt-user")
            .to_string();
        let mut claims = Vec::new();
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                claims.push((k.clone(), s.to_string()));
            } else if v.is_i64() || v.is_u64() || v.is_boolean() {
                claims.push((k.clone(), v.to_string()));
            }
        }
        claims.push(("auth_source".to_string(), source.to_string()));
        AuthOutcome::Authenticated {
            user_id,
            auth_type: "Bearer".to_string(),
            claims,
        }
    }
}

/// Pluggable Durable Object shard resolver supporting Single DO, Room/Tenant Sharding, and
/// Token-Encoded Sticky Sharding.
pub trait ShardRouter: MaybeSendSync {
    /// Resolves the target Durable Object shard identifier for `hub_path` and `req`.
    fn resolve_shard(&self, hub_path: &str, req: &EdgeHttpRequest) -> String;
}

/// Routes all connections for a hub to a single named Durable Object instance.
#[derive(Debug, Clone)]
pub struct SingleShardRouter {
    shard_id: String,
}

impl SingleShardRouter {
    /// Creates a [`SingleShardRouter`] targeting `shard_id`.
    pub fn new(shard_id: impl Into<String>) -> Self {
        Self {
            shard_id: shard_id.into(),
        }
    }
}

impl ShardRouter for SingleShardRouter {
    fn resolve_shard(&self, _hub_path: &str, _req: &EdgeHttpRequest) -> String {
        self.shard_id.clone()
    }
}

/// Routes connections by path partition segment (e.g. `/hubs/sharded/{shard}` -> `"{shard}"`)
/// or optional query parameter fallback (`?shard=` / `?room=` / `?tenant=`).
#[derive(Debug, Clone)]
pub struct PathPartitionShardRouter {
    prefix: String,
    default_shard: String,
}

impl PathPartitionShardRouter {
    /// Creates a [`PathPartitionShardRouter`] extracting the segment immediately following
    /// `prefix` (e.g. `"/hubs/sharded/"`).
    pub fn new(prefix: impl Into<String>, default_shard: impl Into<String>) -> Self {
        let mut prefix = prefix.into();
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        Self {
            prefix,
            default_shard: default_shard.into(),
        }
    }
}

impl ShardRouter for PathPartitionShardRouter {
    fn resolve_shard(&self, hub_path: &str, req: &EdgeHttpRequest) -> String {
        if let Some(rest) = hub_path.strip_prefix(&self.prefix) {
            if let Some(seg) = rest.split('/').next() {
                if !seg.is_empty() {
                    return seg.to_string();
                }
            }
        }
        if let Some(q) = req
            .query_param("shard")
            .or_else(|| req.query_param("room"))
            .or_else(|| req.query_param("tenant"))
        {
            if !q.is_empty() {
                return q.to_string();
            }
        }
        self.default_shard.clone()
    }
}

/// Distributes connections across a fixed pool of `pool_size` Durable Object shards during
/// `/negotiate`, relying on the signed `connectionToken` to keep the subsequent WebSocket upgrade
/// sticky to that exact shard.
#[derive(Debug)]
pub struct StickyPoolShardRouter {
    prefix: String,
    pool_size: usize,
    next: AtomicUsize,
}

impl StickyPoolShardRouter {
    /// Creates a [`StickyPoolShardRouter`] cycling across `{prefix}-0` .. `{prefix}-{pool_size-1}`.
    pub fn new(prefix: impl Into<String>, pool_size: usize) -> Self {
        Self {
            prefix: prefix.into(),
            pool_size: pool_size.max(1),
            next: AtomicUsize::new(0),
        }
    }
}

impl ShardRouter for StickyPoolShardRouter {
    fn resolve_shard(&self, _hub_path: &str, _req: &EdgeHttpRequest) -> String {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.pool_size;
        format!("{}-{idx}", self.prefix)
    }
}

/// Stateless Edge Worker router implementing SignalR `/negotiate`, CORS, authentication, header
/// sanitization, WebSocket upgrade forwarding, and strict blocking of `/__dispatch`.
pub struct EdgeWorkerRouter {
    signer: ConnectionTokenSigner,
    shard_router: Arc<dyn ShardRouter>,
    auth_validator: Arc<dyn EdgeAuthValidator>,
    cors: CorsConfig,
    require_auth: bool,
}

impl EdgeWorkerRouter {
    /// Creates a new [`EdgeWorkerRouter`] with `signer` and `shard_router`.
    pub fn new(signer: ConnectionTokenSigner, shard_router: Arc<dyn ShardRouter>) -> Self {
        Self {
            signer,
            shard_router,
            auth_validator: Arc::new(AllowAnonymousValidator),
            cors: CorsConfig::default(),
            require_auth: false,
        }
    }

    /// Configures an [`EdgeAuthValidator`] and whether anonymous connections are rejected.
    pub fn with_auth(mut self, validator: Arc<dyn EdgeAuthValidator>, require_auth: bool) -> Self {
        self.auth_validator = validator;
        self.require_auth = require_auth;
        self
    }

    /// Overrides the default [`CorsConfig`].
    pub fn with_cors(mut self, cors: CorsConfig) -> Self {
        self.cors = cors;
        self
    }

    /// Returns a reference to the token signer.
    pub fn signer(&self) -> &ConnectionTokenSigner {
        &self.signer
    }

    /// Routes an incoming Edge Worker HTTP request against `now_ms`.
    pub fn route(&self, req: &EdgeHttpRequest, now_ms: i64) -> EdgeRouteAction {
        // 1. Strictly block public access to internal DO dispatch / coordinator routes.
        if is_internal_dispatch_path(&req.path) {
            let mut resp = EdgeHttpResponse::text(403, "Forbidden: internal dispatch endpoint");
            self.cors.apply(req, &mut resp);
            return EdgeRouteAction::Respond(resp);
        }

        // 2. Handle CORS preflight without waking any Durable Object.
        if req.method == "OPTIONS" {
            let mut resp = EdgeHttpResponse::empty(204);
            self.cors.apply(req, &mut resp);
            return EdgeRouteAction::Respond(resp);
        }

        // 3. Stateless `POST /{hub}/negotiate` (zero DO wake!).
        if req.method == "POST" && is_negotiate_path(&req.path) {
            let mut resp = self.handle_negotiate(req, now_ms);
            self.cors.apply(req, &mut resp);
            return EdgeRouteAction::Respond(resp);
        }

        // 4. WebSocket upgrade `GET /{hub}` (supports both negotiated `?id=` and `skipNegotiation`).
        if req.method == "GET" && is_websocket_upgrade(req) {
            return self.handle_websocket_upgrade(req, now_ms);
        }

        let mut resp = EdgeHttpResponse::text(404, "Not Found");
        self.cors.apply(req, &mut resp);
        EdgeRouteAction::Respond(resp)
    }

    fn handle_negotiate(&self, req: &EdgeHttpRequest, now_ms: i64) -> EdgeHttpResponse {
        let auth = self.auth_validator.authenticate(req, now_ms);
        let (user_id, auth_type, claims) = match auth {
            AuthOutcome::Authenticated {
                user_id,
                auth_type,
                claims,
            } => (Some(user_id), Some(auth_type), claims),
            AuthOutcome::Anonymous if !self.require_auth => (None, None, Vec::new()),
            AuthOutcome::Anonymous => {
                return EdgeHttpResponse::text(401, "Unauthorized");
            }
            AuthOutcome::Rejected(reason) => {
                return EdgeHttpResponse::text(401, format!("Unauthorized: {reason}"));
            }
        };

        let version: u8 = match req.query_param("negotiateVersion") {
            None => 0,
            Some(raw) => match raw.parse::<u8>() {
                Ok(v) if v <= 1 => v,
                _ => {
                    let payload = NegotiatePayload::Error(NegotiateError {
                        error: format!("The client requested version '{raw}', but the server does not support this version."),
                    });
                    let bytes = NegotiateProtocol::write_response(&payload).unwrap_or_else(|_| {
                        br#"{"error":"Unsupported negotiateVersion"}"#.to_vec()
                    });
                    return EdgeHttpResponse::json(400, bytes);
                }
            },
        };

        let hub_path = strip_negotiate_suffix(&req.path);
        let shard_id = self.shard_router.resolve_shard(&hub_path, req);
        let conn_id = generate_connection_id(now_ms);
        let token_payload = ConnectionTokenPayload {
            shard_id,
            conn_id: conn_id.clone(),
            user_id,
            auth_type,
            claims,
            exp_ms: now_ms.saturating_add(self.signer.ttl_ms()),
            hub_path,
        };
        let connection_token = match self.signer.sign(&token_payload) {
            Ok(tok) => tok,
            Err(err) => {
                return EdgeHttpResponse::text(500, format!("Failed to sign token: {err}"));
            }
        };

        // Cloudflare Durable Objects advertise WebSockets ONLY so open SSE/LongPolling requests
        // never pin a DO awake and break WebSocket hibernation.
        let available_transports = vec![TransportSpec {
            transport: "WebSockets".to_string(),
            transfer_formats: vec!["Text".to_string(), "Binary".to_string()],
        }];

        let payload = if version == 0 {
            NegotiatePayload::V0(NegotiateResponseV0 {
                // In negotiate v0 the client sends `connectionId` directly as `?id=`, so return
                // the signed token in `connectionId` if needed or keep token verifiable.
                connection_id: connection_token,
                negotiate_version: 0,
                available_transports,
                use_stateful_reconnect: false,
                token_lifetime_seconds: None,
            })
        } else {
            NegotiatePayload::V1(NegotiateResponseV1 {
                connection_id: conn_id,
                connection_token,
                negotiate_version: 1,
                available_transports,
                use_stateful_reconnect: false,
                token_lifetime_seconds: None,
            })
        };

        match NegotiateProtocol::write_response(&payload) {
            Ok(bytes) => EdgeHttpResponse::json(200, bytes),
            Err(err) => EdgeHttpResponse::text(500, err.to_string()),
        }
    }

    fn handle_websocket_upgrade(&self, req: &EdgeHttpRequest, now_ms: i64) -> EdgeRouteAction {
        let hub_path = normalize_hub_path(&req.path);

        let (shard_id, connection_id, user_id, auth_type, claims) = if let Some(raw_token) =
            req.query_param("id")
        {
            // Standard negotiated WebSocket upgrade: verify HMAC-SHA256 signed connectionToken.
            let token = match self.signer.verify(raw_token, now_ms) {
                Ok(payload) => payload,
                Err(err) => {
                    let mut resp = EdgeHttpResponse::text(401, err.to_string());
                    self.cors.apply(req, &mut resp);
                    return EdgeRouteAction::Respond(resp);
                }
            };
            if token.hub_path != hub_path {
                let mut resp = EdgeHttpResponse::text(403, "Connection token hub path mismatch");
                self.cors.apply(req, &mut resp);
                return EdgeRouteAction::Respond(resp);
            }
            // If credentials are also present on the WS upgrade, validate them (and allow
            // token-bound identity from negotiate for browsers that cannot set WS headers).
            let has_explicit_creds =
                req.header("authorization").is_some() || req.query_param("access_token").is_some();
            if has_explicit_creds {
                match self.auth_validator.authenticate(req, now_ms) {
                    AuthOutcome::Authenticated {
                        user_id,
                        auth_type,
                        claims,
                    } => (
                        token.shard_id,
                        token.conn_id,
                        Some(user_id),
                        Some(auth_type),
                        claims,
                    ),
                    AuthOutcome::Anonymous => (
                        token.shard_id,
                        token.conn_id,
                        token.user_id,
                        token.auth_type,
                        token.claims,
                    ),
                    AuthOutcome::Rejected(reason) => {
                        let mut resp =
                            EdgeHttpResponse::text(401, format!("Unauthorized: {reason}"));
                        self.cors.apply(req, &mut resp);
                        return EdgeRouteAction::Respond(resp);
                    }
                }
            } else if self.require_auth && token.user_id.is_none() {
                let mut resp = EdgeHttpResponse::text(401, "Unauthorized");
                self.cors.apply(req, &mut resp);
                return EdgeRouteAction::Respond(resp);
            } else {
                (
                    token.shard_id,
                    token.conn_id,
                    token.user_id,
                    token.auth_type,
                    token.claims,
                )
            }
        } else {
            // `skipNegotiation = true` direct WebSocket upgrade.
            let (user_id, auth_type, claims) = match self.auth_validator.authenticate(req, now_ms) {
                AuthOutcome::Authenticated {
                    user_id,
                    auth_type,
                    claims,
                } => (Some(user_id), Some(auth_type), claims),
                AuthOutcome::Anonymous if !self.require_auth => (None, None, Vec::new()),
                AuthOutcome::Anonymous => {
                    let mut resp = EdgeHttpResponse::text(401, "Unauthorized");
                    self.cors.apply(req, &mut resp);
                    return EdgeRouteAction::Respond(resp);
                }
                AuthOutcome::Rejected(reason) => {
                    let mut resp = EdgeHttpResponse::text(401, format!("Unauthorized: {reason}"));
                    self.cors.apply(req, &mut resp);
                    return EdgeRouteAction::Respond(resp);
                }
            };
            let shard_id = self.shard_router.resolve_shard(&hub_path, req);
            let conn_id = generate_connection_id(now_ms);
            (shard_id, conn_id, user_id, auth_type, claims)
        };

        let sanitized_headers = sanitize_and_inject_headers(
            &req.headers,
            &connection_id,
            &shard_id,
            user_id.as_deref(),
            auth_type.as_deref(),
            &claims,
            &hub_path,
        );

        EdgeRouteAction::ForwardWebSocketToDo {
            shard_id,
            connection_id,
            user_id,
            auth_type,
            claims,
            hub_path,
            sanitized_headers,
        }
    }
}

/// Strips all untrusted client `X-SignalR-*` headers (preventing header spoofing) and injects
/// verified internal SignalR metadata headers before forwarding to a Durable Object.
pub fn sanitize_and_inject_headers(
    incoming: &BTreeMap<String, String>,
    connection_id: &str,
    shard_id: &str,
    user_id: Option<&str>,
    auth_type: Option<&str>,
    claims: &[(String, String)],
    hub_path: &str,
) -> BTreeMap<String, String> {
    let mut sanitized = BTreeMap::new();
    for (k, v) in incoming {
        let lower = k.to_ascii_lowercase();
        if lower.starts_with("x-signalr-") {
            continue;
        }
        sanitized.insert(lower, v.clone());
    }
    sanitized.insert(HEADER_CONNECTION_ID.to_string(), connection_id.to_string());
    sanitized.insert(HEADER_SHARD_ID.to_string(), shard_id.to_string());
    sanitized.insert(HEADER_HUB_PATH.to_string(), hub_path.to_string());
    if let Some(uid) = user_id {
        sanitized.insert(HEADER_USER_ID.to_string(), uid.to_string());
    }
    if let Some(at) = auth_type {
        sanitized.insert(HEADER_AUTH_TYPE.to_string(), at.to_string());
    }
    if !claims.is_empty() {
        if let Ok(encoded) = serde_json::to_string(claims) {
            sanitized.insert(HEADER_CLAIMS.to_string(), encoded);
        }
    }
    sanitized
}

/// Returns `true` if `path` targets an internal-only Durable Object dispatch route
/// (`/__dispatch` or `/__coordinator`).
pub fn is_internal_dispatch_path(path: &str) -> bool {
    let normalized = path.trim_end_matches('/');
    normalized == "/__dispatch"
        || normalized.starts_with("/__dispatch/")
        || normalized.ends_with("/__dispatch")
        || normalized == "/__coordinator"
        || normalized.starts_with("/__coordinator/")
        || normalized.ends_with("/__coordinator")
}

fn is_negotiate_path(path: &str) -> bool {
    let trimmed = path.trim_end_matches('/');
    trimmed == "/negotiate" || trimmed.ends_with("/negotiate")
}

fn strip_negotiate_suffix(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    let base = trimmed.strip_suffix("/negotiate").unwrap_or(trimmed);
    normalize_hub_path(base)
}

fn normalize_hub_path(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

fn is_websocket_upgrade(req: &EdgeHttpRequest) -> bool {
    req.header("upgrade")
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// Extracts a Bearer token from `Authorization: Bearer <tok>` or `?access_token=<tok>`, returning
/// `(token, source)` where `source` is `"header"` or `"access_token"`.
pub fn extract_bearer_or_query_token(req: &EdgeHttpRequest) -> Option<(&str, &'static str)> {
    if let Some(auth) = req.header("authorization") {
        if let Some(rest) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            let trimmed = rest.trim();
            if !trimmed.is_empty() {
                return Some((trimmed, "header"));
            }
        }
    }
    if let Some(tok) = req.query_param("access_token") {
        if !tok.is_empty() {
            return Some((tok, "access_token"));
        }
    }
    None
}

fn split_path_and_query(path_and_query: &str) -> (String, BTreeMap<String, String>) {
    let mut query = BTreeMap::new();
    let Some((path, qs)) = path_and_query.split_once('?') else {
        return (path_and_query.to_string(), query);
    };
    for pair in qs.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(percent_decode(k), percent_decode(v));
    }
    (path.to_string(), query)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Real Cloudflare Workers `wasm32` request/response bridge for [`EdgeWorkerRouter`].
#[cfg(target_arch = "wasm32")]
pub mod worker_bridge {
    use worker::{Date, Env, Headers, Method, Request, RequestInit, Response};

    use super::{EdgeHttpRequest, EdgeHttpResponse, EdgeRouteAction, EdgeWorkerRouter};
    use crate::error::CloudflareError;

    /// Converts a `worker::Request` into an [`EdgeHttpRequest`].
    pub fn from_worker_request(req: &Request) -> Result<EdgeHttpRequest, CloudflareError> {
        let url = req.url()?;
        let mut path_and_query = url.path().to_string();
        if let Some(q) = url.query() {
            path_and_query.push('?');
            path_and_query.push_str(q);
        }
        let mut edge_req = EdgeHttpRequest::new(req.method().as_ref(), &path_and_query);
        for (k, v) in req.headers().entries() {
            edge_req.headers.insert(k.to_ascii_lowercase(), v);
        }
        Ok(edge_req)
    }

    /// Converts an [`EdgeHttpResponse`] into a `worker::Response`.
    pub fn to_worker_response(resp: EdgeHttpResponse) -> Result<Response, CloudflareError> {
        let headers = Headers::new();
        for (k, v) in &resp.headers {
            headers.set(k, v)?;
        }
        let worker_resp = Response::from_bytes(resp.body)?
            .with_status(resp.status)
            .with_headers(headers);
        Ok(worker_resp)
    }

    /// Executes `router` on a real `worker::Request`, either responding directly at the edge
    /// (zero DO wake on `/negotiate` / CORS / auth failure / blocked `/__dispatch`) or forwarding
    /// the sanitized WebSocket upgrade to the resolved Durable Object shard in `do_binding`.
    pub async fn handle_worker_request(
        router: &EdgeWorkerRouter,
        req: Request,
        env: &Env,
        do_binding: &str,
    ) -> Result<Response, CloudflareError> {
        let edge_req = from_worker_request(&req)?;
        let now_ms = Date::now().as_millis() as i64;
        match router.route(&edge_req, now_ms) {
            EdgeRouteAction::Respond(resp) => to_worker_response(resp),
            EdgeRouteAction::ForwardWebSocketToDo {
                shard_id,
                sanitized_headers,
                ..
            } => {
                let headers = Headers::new();
                for (k, v) in &sanitized_headers {
                    headers.set(k, v)?;
                }
                let mut init = RequestInit::new();
                init.with_method(Method::Get).with_headers(headers);
                let url = req.url()?;
                let forwarded = Request::new_with_init(url.as_str(), &init)?;
                let ns = env.durable_object(do_binding)?;
                let stub = ns.id_from_name(&shard_id)?.get_stub()?;
                stub.fetch_with_request(forwarded)
                    .await
                    .map_err(CloudflareError::from)
            }
        }
    }
}
