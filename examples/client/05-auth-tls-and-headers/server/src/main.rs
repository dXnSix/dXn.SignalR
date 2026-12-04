use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{Query, Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_macros::hub;
use dxn_signalr_server::{
    Claim, ClaimsIdentity, ClaimsPrincipal, DefaultHubActivator, DefaultHubDispatcher,
    DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, Hub,
    HubCallerContext, HubConnectionHandler, HubException, HubOptions, ServerError, ServiceProvider,
    SystemClock, CLAIM_NAME, CLAIM_ROLE,
};
use dxn_signalr_server_tokio::{
    axum::tls::build_tls_acceptor, ConnectionOptions, HttpConnectionDispatcher,
    HttpConnectionDispatcherOptions, HttpConnectionManager, RequestPrincipalExtension,
    SignalRRouterExt,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use rustls_pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

const TOKEN_PREFIX: &str = "dxn-secret-gen-";
const CLAIM_TOKEN_GEN: &str = "dxn:token_gen";
const CLAIM_CLIENT_APP: &str = "dxn:client_app";
const CLAIM_CORRELATION_ID: &str = "dxn:correlation_id";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SecuritySnapshot {
    pub user: String,
    pub role: String,
    pub token_generation: u32,
    pub client_app: String,
    pub correlation_id: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct MintedClaims {
    user: String,
    role: String,
    token_generation: u32,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct RustClientStatus {
    connected: bool,
    https_endpoint: String,
    user: String,
    role: String,
    token_generation: u32,
    client_app: String,
    correlation_id: String,
    rotations_observed: u32,
    last_seen_ms: u64,
}

#[derive(Clone)]
struct StaticAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

struct AuthState {
    minted_tokens: Mutex<HashMap<String, MintedClaims>>,
    next_jwt_gen: AtomicU32,
    https_endpoint: Mutex<String>,
    rust_status: Mutex<Option<RustClientStatus>>,
}

impl Default for AuthState {
    fn default() -> Self {
        Self {
            minted_tokens: Mutex::new(HashMap::new()),
            next_jwt_gen: AtomicU32::new(1),
            https_endpoint: Mutex::new("not configured".to_string()),
            rust_status: Mutex::new(None),
        }
    }
}

impl AuthState {
    fn set_https_endpoint(&self, endpoint: String) {
        *self.https_endpoint.lock().expect("https_endpoint lock") = endpoint;
    }

    fn mint_jwt(&self, user: String, role: String) -> (String, MintedClaims) {
        let gen = self.next_jwt_gen.fetch_add(1, Ordering::SeqCst);
        let iat = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let header_json = r#"{"alg":"HS256","typ":"JWT"}"#;
        let payload_json = serde_json::json!({
            "sub": user,
            "name": user,
            "role": role,
            "gen": gen,
            "iss": "dxn-signalr-example-05",
            "iat": iat,
            "exp": iat + 3600
        })
        .to_string();
        let sig_input = format!("dxn-demo-sig-{gen}-{iat}-{role}");
        let token = format!(
            "{}.{}.{}",
            base64url_encode(header_json.as_bytes()),
            base64url_encode(payload_json.as_bytes()),
            base64url_encode(sig_input.as_bytes()),
        );
        let claims = MintedClaims {
            user,
            role,
            token_generation: gen,
        };
        self.minted_tokens
            .lock()
            .expect("minted_tokens lock")
            .insert(token.clone(), claims.clone());
        (token, claims)
    }

    fn lookup_jwt(&self, token: &str) -> Option<MintedClaims> {
        self.minted_tokens
            .lock()
            .expect("minted_tokens lock")
            .get(token)
            .cloned()
    }

    fn record_rust_activity(&self, snapshot: &SecuritySnapshot) {
        if !snapshot.client_app.starts_with("dxn-") {
            return;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let https_endpoint = self
            .https_endpoint
            .lock()
            .expect("https_endpoint lock")
            .clone();
        let mut guard = self.rust_status.lock().expect("rust_status lock");
        let rotations = match guard.as_ref() {
            Some(prev) if snapshot.token_generation > prev.token_generation => {
                prev.rotations_observed + 1
            }
            Some(prev) => prev.rotations_observed,
            None => 0,
        };
        *guard = Some(RustClientStatus {
            connected: true,
            https_endpoint,
            user: snapshot.user.clone(),
            role: snapshot.role.clone(),
            token_generation: snapshot.token_generation,
            client_app: snapshot.client_app.clone(),
            correlation_id: snapshot.correlation_id.clone(),
            rotations_observed: rotations,
            last_seen_ms: now_ms,
        });
    }

    fn rust_status_json(&self) -> serde_json::Value {
        let https_endpoint = self
            .https_endpoint
            .lock()
            .expect("https_endpoint lock")
            .clone();
        match self.rust_status.lock().expect("rust_status lock").clone() {
            Some(status) => serde_json::to_value(status).unwrap_or_default(),
            None => serde_json::json!({
                "connected": false,
                "httpsEndpoint": https_endpoint,
                "message": "Waiting for Rust HTTPS/WSS client check-in..."
            }),
        }
    }
}

fn base64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = if chunk.len() > 1 { chunk[1] } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] } else { 0 };
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        }
    }
    out
}

pub struct SecurityHub {
    auth_state: Arc<AuthState>,
}

impl SecurityHub {
    fn new(auth_state: Arc<AuthState>) -> Self {
        Self { auth_state }
    }
}

impl Hub for SecurityHub {}

#[hub]
impl SecurityHub {
    #[hub_method("WhoAmI")]
    pub fn who_am_i(&self, ctx: &HubCallerContext) -> SecuritySnapshot {
        let user_principal = ctx.user();
        let user = user_principal
            .find_first(CLAIM_NAME)
            .map(|c| c.value.clone())
            .unwrap_or_else(|| "anonymous".to_string());
        let role = user_principal
            .find_first(CLAIM_ROLE)
            .map(|c| c.value.clone())
            .unwrap_or_else(|| "user".to_string());
        let token_generation = user_principal
            .find_first(CLAIM_TOKEN_GEN)
            .and_then(|c| c.value.parse::<u32>().ok())
            .unwrap_or(0);
        let client_app = user_principal
            .find_first(CLAIM_CLIENT_APP)
            .map(|c| c.value.clone())
            .unwrap_or_default();
        let correlation_id = user_principal
            .find_first(CLAIM_CORRELATION_ID)
            .map(|c| c.value.clone())
            .unwrap_or_default();

        let snapshot = SecuritySnapshot {
            user,
            role,
            token_generation,
            client_app,
            correlation_id,
        };
        self.auth_state.record_rust_activity(&snapshot);
        snapshot
    }

    #[hub_method("VerifyEcho")]
    pub fn verify_echo(&self, text: String) -> String {
        format!("[secured] {text}")
    }

    #[hub_method("AdminAction")]
    pub fn admin_action(
        &self,
        ctx: &HubCallerContext,
        command: String,
    ) -> Result<String, ServerError> {
        let role = ctx
            .user()
            .find_first(CLAIM_ROLE)
            .map(|c| c.value.clone())
            .unwrap_or_else(|| "user".to_string());
        if role != "admin" && role != "service" {
            return Err(ServerError::Hub(HubException::new(format!(
                "Forbidden: 'admin' role required to run '{command}' (caller role is '{role}')."
            ))));
        }
        let user = ctx
            .user()
            .find_first(CLAIM_NAME)
            .map(|c| c.value.clone())
            .unwrap_or_else(|| "admin".to_string());
        Ok(format!(
            "Admin command '{command}' authorized for {user} (role={role})"
        ))
    }
}

fn parse_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let raw = query?;
    for pair in raw.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case(key) {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn is_public_path(path: &str) -> bool {
    matches!(
        path,
        "/" | "/app.js"
            | "/style.css"
            | "/health"
            | "/api/token"
            | "/api/rust-status"
            | "/vendor/signalr.min.js"
            | "/vendor/signalr-protocol-msgpack.min.js"
    )
}

async fn bearer_auth_middleware(
    State(auth_state): State<Arc<AuthState>>,
    mut req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    if is_public_path(path) {
        return next.run(req).await;
    }

    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|auth| {
            auth.strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
        })
        .map(|s| s.trim().to_string())
        .or_else(|| parse_query_param(req.uri().query(), "access_token"));

    let Some(token) = token else {
        log::warn!("security-server: rejected unauthenticated request to {path}");
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "status": 401,
                "error": "Missing Bearer token"
            })),
        )
            .into_response();
    };

    let (user_name, role, generation) = if let Some(gen_str) = token.strip_prefix(TOKEN_PREFIX) {
        let Ok(generation) = gen_str.parse::<u32>() else {
            return StatusCode::UNAUTHORIZED.into_response();
        };
        (
            "service-client".to_string(),
            "service".to_string(),
            generation,
        )
    } else if let Some(claims) = auth_state.lookup_jwt(&token) {
        (claims.user, claims.role, claims.token_generation)
    } else {
        log::warn!("security-server: rejected invalid bearer token on {path}");
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "status": 401,
                "error": "Invalid or unrecognized Bearer token"
            })),
        )
            .into_response();
    };

    let client_app = req
        .headers()
        .get("x-client-app")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
        .or_else(|| parse_query_param(req.uri().query(), "client_app"))
        .unwrap_or_else(|| "unspecified".to_string());
    let correlation_id = req
        .headers()
        .get("x-correlation-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
        .or_else(|| parse_query_param(req.uri().query(), "correlation_id"))
        .unwrap_or_else(|| "none".to_string());

    let mut identity = ClaimsIdentity::authenticated(
        "Bearer",
        vec![
            Claim::new("sub", user_name.clone()),
            Claim::new(CLAIM_NAME, user_name.clone()),
            Claim::new(CLAIM_ROLE, role),
            Claim::new(CLAIM_TOKEN_GEN, generation.to_string()),
            Claim::new(CLAIM_CLIENT_APP, client_app),
            Claim::new(CLAIM_CORRELATION_ID, correlation_id),
        ],
    );
    identity.name = Some(user_name);
    let principal = ClaimsPrincipal {
        identities: vec![identity],
        ..Default::default()
    };

    req.extensions_mut()
        .insert(RequestPrincipalExtension(principal));
    next.run(req).await
}

#[derive(Deserialize)]
struct TokenQuery {
    role: Option<String>,
    user: Option<String>,
}

async fn mint_token_handler(
    State(auth_state): State<Arc<AuthState>>,
    Query(query): Query<TokenQuery>,
) -> Json<serde_json::Value> {
    let role = match query.role.as_deref() {
        Some("admin") => "admin".to_string(),
        _ => "user".to_string(),
    };
    let user = query
        .user
        .filter(|u| !u.trim().is_empty())
        .unwrap_or_else(|| {
            if role == "admin" {
                "alice-admin".to_string()
            } else {
                "bob-user".to_string()
            }
        });
    let (token, claims) = auth_state.mint_jwt(user, role);
    Json(serde_json::json!({
        "token": token,
        "claims": claims
    }))
}

async fn rust_status_handler(State(auth_state): State<Arc<AuthState>>) -> Json<serde_json::Value> {
    Json(auth_state.rust_status_json())
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn serve_file(path: PathBuf) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path).map(|bytes| (path, bytes))).await
    {
        Ok(Ok((path, bytes))) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type_for(&path))
            .header(header::CACHE_CONTROL, "no-store")
            .body(axum::body::Body::from(bytes))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        _ => (StatusCode::NOT_FOUND, "File not found").into_response(),
    }
}

async fn serve_index(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("index.html")).await
}

async fn serve_app_js(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("app.js")).await
}

async fn serve_style_css(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("style.css")).await
}

async fn serve_signalr_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr")
            .join("dist")
            .join("browser")
            .join("signalr.min.js"),
    )
    .await
}

async fn serve_msgpack_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr-protocol-msgpack")
            .join("dist")
            .join("browser")
            .join("signalr-protocol-msgpack.min.js"),
    )
    .await
}

fn env_port(name: &str) -> Option<u16> {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
}

fn load_tls_materials(
    cert_path: &str,
    key_path: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Box<dyn std::error::Error>> {
    let certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_file_iter(cert_path)?.collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key_path)?;
    Ok((certs, key))
}

async fn serve_tls_router(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    router: Router,
) {
    loop {
        let Ok((stream, _peer)) = listener.accept().await else {
            break;
        };
        let acceptor = acceptor.clone();
        let router = router.clone();
        tokio::spawn(async move {
            let Ok(tls_stream) = acceptor.accept(stream).await else {
                return;
            };
            let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
            let svc = TowerToHyperService::new(router);
            let io = TokioIo::new(tls_stream);
            if is_h2 {
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .enable_connect_protocol()
                    .serve_connection(io, svc)
                    .await;
            } else {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .with_upgrades()
                    .await;
            }
        });
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
    let assets = StaticAssets {
        web_root,
        vendor_dir,
    };

    let auth_state = Arc::new(AuthState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(SecurityHub::new(auth_state.clone()));
    let descriptor = Arc::new(SecurityHub::build_hub_descriptor(
        "SecurityHub",
        hub.clone(),
    )?);
    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_auth = auth_state.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        SecurityHub::new(activator_auth.clone())
    }));
    let mut hub_options = HubOptions::new();
    hub_options.enable_detailed_errors = Some(true);

    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        hub_options,
        Arc::new(SystemClock),
    ));

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let static_router = Router::new()
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/vendor/signalr.min.js", get(serve_signalr_vendor))
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(serve_msgpack_vendor),
        )
        .with_state(assets);

    let api_router = Router::new()
        .route(
            "/api/token",
            get(mint_token_handler).post(mint_token_handler),
        )
        .route("/api/rust-status", get(rust_status_handler))
        .with_state(auth_state.clone());

    let signalr_router = Router::new()
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "hubs": ["/secure", "/direct"],
                    "ui": "/"
                }))
            }),
        )
        .merge(static_router)
        .merge(api_router)
        .map_connection_handler(
            "/secure",
            http_dispatcher.clone(),
            handler.clone(),
            HttpConnectionDispatcherOptions::new(),
        )
        .map_connection_handler(
            "/direct",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        )
        .layer(middleware::from_fn_with_state(
            auth_state.clone(),
            bearer_auth_middleware,
        ));

    if let (Some(https_port), Ok(cert_path), Ok(key_path)) = (
        env_port("HTTPS_PORT"),
        std::env::var("TLS_CERT_PATH"),
        std::env::var("TLS_KEY_PATH"),
    ) {
        let (certs, key) = load_tls_materials(&cert_path, &key_path)?;
        let acceptor = build_tls_acceptor(certs, key, true)?;
        let https_addr = SocketAddr::from(([127, 0, 0, 1], https_port));
        let https_listener = TcpListener::bind(https_addr).await?;
        let bound_https = https_listener.local_addr()?;
        auth_state.set_https_endpoint(format!("https://{bound_https}"));
        log::info!("security-server HTTPS listening on https://{bound_https} (/secure, /direct)");
        tokio::spawn(serve_tls_router(
            https_listener,
            acceptor,
            signalr_router.clone(),
        ));
    } else {
        log::warn!(
            "HTTPS_PORT / TLS_CERT_PATH / TLS_KEY_PATH not set; running HTTP endpoint only."
        );
    }

    let http_port = env_port("PORT").unwrap_or(0);
    let http_addr = SocketAddr::from(([127, 0, 0, 1], http_port));
    let http_listener = TcpListener::bind(http_addr).await?;
    let bound_http = http_listener.local_addr()?;
    log::info!("security-server HTTP listening on http://{bound_http} (UI: /, /health)");

    axum::serve(http_listener, signalr_router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
