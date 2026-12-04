use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::Request,
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use dxn_signalr_server::{
    hub, protocol::BoxFuture, AuthorizationPolicyProvider, AuthorizePolicy, Claim, ClaimsPrincipal,
    Clock, ConnectionAuthenticationRefreshFeature, ConnectionHandler, ConnectionMachine,
    ConnectionSnapshot, DefaultHubActivator, DefaultHubAuthorizationService, DefaultHubDispatcher,
    DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub,
    HubCallerClients, HubCallerContext, HubConnectionContext, HubDispatcher, HubLifetimeManager,
    HubMethodContext, HubOptions, HubProtocolResolver, ServerAction, ServerError, ServiceProvider,
    SystemClock, TransportConnectionContext, UserIdProvider, CLAIM_NAME, CLAIM_NAME_IDENTIFIER,
    CLAIM_ROLE,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, RequestPrincipalExtension, SignalRRouterExt,
};
use futures_util::StreamExt;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::net::TcpListener;

type HmacSha256 = Hmac<Sha256>;

const TOKEN_GEN_CLAIM: &str = "token_gen";
// Demo signing secret (in production, load from secret manager or JWKS/RSA public keys).
const DEMO_JWT_SECRET: &[u8] = b"dxn-signalr-example-05-dev-signing-key";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JwtClaims {
    sub: String,
    name: String,
    role: String,
    gen: u32,
    exp: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IssueTokenRequest {
    user_id: String,
    role: String,
    generation: u32,
    ttl_seconds: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct IssueTokenResponse {
    token: String,
    expires_utc_ms: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CallerIdentity {
    pub user_id: String,
    pub role: String,
    pub token_generation: u32,
    pub connection_id: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicServerStatus {
    pub service: String,
    pub authenticated: bool,
    pub connection_id: String,
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn sign_hs256_jwt(claims: &JwtClaims) -> Result<String, String> {
    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload_json = serde_json::to_vec(claims).map_err(|e| e.to_string())?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);
    let signing_input = format!("{header_b64}.{payload_b64}");

    let mut mac =
        HmacSha256::new_from_slice(DEMO_JWT_SECRET).map_err(|e| format!("hmac init: {e}"))?;
    mac.update(signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok(format!("{signing_input}.{sig_b64}"))
}

fn verify_hs256_jwt(token: &str) -> Result<JwtClaims, &'static str> {
    let mut parts = token.split('.');
    let Some(header_b64) = parts.next() else {
        return Err("missing jwt header");
    };
    let Some(payload_b64) = parts.next() else {
        return Err("missing jwt payload");
    };
    let Some(sig_b64) = parts.next() else {
        return Err("missing jwt signature");
    };
    if parts.next().is_some() {
        return Err("unexpected jwt segment");
    }

    let sig_bytes = URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|_| "invalid signature encoding")?;
    let signing_input = format!("{header_b64}.{payload_b64}");
    let mut mac = HmacSha256::new_from_slice(DEMO_JWT_SECRET).map_err(|_| "hmac error")?;
    mac.update(signing_input.as_bytes());
    mac.verify_slice(&sig_bytes)
        .map_err(|_| "invalid jwt signature")?;

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| "invalid payload encoding")?;
    let claims: JwtClaims =
        serde_json::from_slice(&payload_bytes).map_err(|_| "invalid jwt payload json")?;

    if claims.exp * 1000 < now_epoch_ms() {
        return Err("jwt expired");
    }
    Ok(claims)
}

fn extract_bearer_token(req: &Request) -> Option<String> {
    if let Some(auth) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(rest) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            return Some(rest.trim().to_string());
        }
    }
    if let Some(query) = req.uri().query() {
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k.eq_ignore_ascii_case("access_token") && !v.is_empty() {
                    return Some(v.to_string());
                }
            }
        }
    }
    None
}

async fn jwt_auth_middleware(mut req: Request, next: Next) -> Response {
    if let Some(token) = extract_bearer_token(&req) {
        match verify_hs256_jwt(&token) {
            Ok(claims) => {
                let principal = ClaimsPrincipal::authenticated(
                    "Bearer",
                    vec![
                        Claim::with_issuer(CLAIM_NAME_IDENTIFIER, &claims.sub, "dxn-demo-issuer"),
                        Claim::with_issuer(CLAIM_NAME, &claims.name, "dxn-demo-issuer"),
                        Claim::with_issuer(CLAIM_ROLE, &claims.role, "dxn-demo-issuer"),
                        Claim::with_issuer(
                            TOKEN_GEN_CLAIM,
                            claims.gen.to_string(),
                            "dxn-demo-issuer",
                        ),
                    ],
                )
                .with_expiration(claims.exp * 1000);
                req.extensions_mut()
                    .insert(RequestPrincipalExtension(principal));
            }
            Err(reason) => {
                log::warn!("rejected invalid Bearer JWT: {reason}");
                return (StatusCode::UNAUTHORIZED, format!("invalid token: {reason}"))
                    .into_response();
            }
        }
    }
    next.run(req).await
}

/// Policy provider mapping `#[authorize]` (default policy) and `#[authorize("Admin")]`.
struct EnterprisePolicyProvider;

impl AuthorizationPolicyProvider for EnterprisePolicyProvider {
    fn get_policy<'a>(
        &'a self,
        policy_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<AuthorizePolicy>, ServerError>> {
        Box::pin(async move {
            match policy_name {
                "Admin" => Ok(Some(
                    AuthorizePolicy::new()
                        .require_authenticated_user()
                        .require_claim_value(CLAIM_ROLE, "Admin"),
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

pub struct EnterpriseHub;

impl Hub for EnterpriseHub {
    fn on_authentication_refreshed<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let user = ctx.context.user();
            let role = user
                .find_first(CLAIM_ROLE)
                .map(|c| c.value.clone())
                .unwrap_or_else(|| "None".to_string());
            let gen = user
                .find_first(TOKEN_GEN_CLAIM)
                .map(|c| c.value.clone())
                .unwrap_or_else(|| "0".to_string());
            log::info!(
                "Hub::on_authentication_refreshed for '{}' (user={:?}, role={role}, gen={gen})",
                ctx.context.connection_id(),
                ctx.context.user_identifier()
            );
            ctx.clients
                .caller()
                .send_core(
                    "AuthRefreshed",
                    &[EncodedArg::from(role), EncodedArg::from(gen)],
                )
                .await
        })
    }
}

#[hub]
impl EnterpriseHub {
    #[allow_anonymous]
    #[hub_method("PublicStatus")]
    pub fn public_status(&self, ctx: &HubCallerContext) -> PublicServerStatus {
        PublicServerStatus {
            service: "enterprise-auth-hub".to_string(),
            authenticated: ctx.user().is_authenticated(),
            connection_id: ctx.connection_id().to_string(),
        }
    }

    #[authorize]
    #[hub_method("WhoAmI")]
    pub fn who_am_i(&self, ctx: &HubCallerContext) -> CallerIdentity {
        let user = ctx.user();
        let role = user
            .find_first(CLAIM_ROLE)
            .map(|c| c.value.clone())
            .unwrap_or_else(|| "Unknown".to_string());
        let token_generation = user
            .find_first(TOKEN_GEN_CLAIM)
            .and_then(|c| c.value.parse::<u32>().ok())
            .unwrap_or(0);
        CallerIdentity {
            user_id: ctx.user_identifier().unwrap_or_default(),
            role,
            token_generation,
            connection_id: ctx.connection_id().to_string(),
        }
    }

    #[authorize("Admin")]
    #[hub_method("BroadcastAdminAlert")]
    pub async fn broadcast_admin_alert(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        message: String,
    ) -> Result<(), ServerError> {
        let admin = ctx.user_identifier().unwrap_or_default();
        log::info!("Admin '{admin}' broadcasting AdminAlert: {message}");
        clients
            .all()
            .send_core(
                "AdminAlert",
                &[EncodedArg::from(admin), EncodedArg::from(message)],
            )
            .await
    }

    #[authorize]
    #[hub_method("NotifyUser")]
    pub async fn notify_user(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        target_user_id: String,
        message: String,
    ) -> Result<(), ServerError> {
        let sender = ctx.user_identifier().unwrap_or_default();
        log::info!("sending Clients.User('{target_user_id}') notification from '{sender}'");
        clients
            .user(target_user_id)
            .send_core(
                "UserNotification",
                &[EncodedArg::from(sender), EncodedArg::from(message)],
            )
            .await
    }
}

/// Connection handler that hooks `ConnectionAuthenticationRefreshFeature` so `POST /refresh`
/// updates the live `HubConnectionContext` principal and invokes `Hub::on_authentication_refreshed`.
struct AuthAwareHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<dyn HubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
}

impl ConnectionHandler for AuthAwareHubHandler {
    fn on_connected<'a>(
        &'a self,
        mut connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let clock = SystemClock;
            let hub_conn = Arc::new(
                HubConnectionContext::new(
                    connection.connection_id.clone(),
                    connection.sink.clone(),
                    self.options.to_connection_options(),
                )
                .with_features(connection.features.clone()),
            );
            hub_conn.set_user(connection.user.clone());
            hub_conn.set_user_identifier(self.user_id_provider.get_user_id(&hub_conn));

            // Wire `POST /hubs/enterprise/refresh` updates straight into the live hub connection.
            let _refresh_guard = connection
                .features
                .get::<ConnectionAuthenticationRefreshFeature>()
                .map(|feature| {
                    let conn_ref = hub_conn.clone();
                    let disp_ref = self.dispatcher.clone();
                    feature.register_refreshed_callback(Arc::new(move |new_user| {
                        let conn = conn_ref.clone();
                        let disp = disp_ref.clone();
                        Box::pin(async move {
                            conn.set_user(new_user);
                            disp.on_authentication_refreshed(conn).await
                        })
                    }))
                });

            let abort_target = hub_conn.clone();
            connection
                .connection_aborted
                .register(move || abort_target.abort());

            let mut machine = ConnectionMachine::new(
                ConnectionSnapshot::new(connection.connection_id, clock.now_epoch_ms()),
                self.options.clone(),
            );
            let mut lifetime_connected = false;
            let mut hub_connected = false;
            let mut keep_alive_tick = tokio::time::interval(Duration::from_secs(5));
            keep_alive_tick.tick().await;

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                let frame = tokio::select! {
                    maybe_frame = connection.inbound.next() => {
                        let Some(f) = maybe_frame else { break; };
                        f
                    }
                    _ = keep_alive_tick.tick() => {
                        if let Ok(tick_actions) = machine.step_tick(clock.now_epoch_ms()) {
                            for action in tick_actions {
                                if let ServerAction::SendFrame(frame) = action {
                                    let _ = hub_conn.sink().send_frame(frame).await;
                                }
                            }
                        }
                        continue;
                    }
                };
                let was_handshaked = machine.snapshot().handshake_completed;
                let actions = machine.step_frame(frame, clock.now_epoch_ms())?;

                if !was_handshaked && machine.snapshot().handshake_completed {
                    if let Some(kind) = machine.snapshot().protocol {
                        let proto = self
                            .protocol_resolver
                            .get_protocol(
                                Some(kind.protocol_name()),
                                self.options.supported_protocols.as_deref(),
                            )?
                            .ok_or_else(|| {
                                ServerError::UnsupportedProtocol(kind.protocol_name().to_string())
                            })?;
                        hub_conn.set_protocol(proto);
                    }
                }

                let mut should_break = false;
                for action in actions {
                    let is_post_handshake = matches!(action, ServerAction::PersistSnapshot)
                        && !lifetime_connected
                        && machine.snapshot().handshake_completed;

                    match action {
                        ServerAction::CloseConnection {
                            send_close_frame, ..
                        } => {
                            if let Some(frame) = send_close_frame {
                                let _ = hub_conn.sink().send_frame(frame).await;
                            }
                            should_break = true;
                            break;
                        }
                        other => {
                            let _ = self
                                .dispatcher
                                .dispatch_action(hub_conn.clone(), other)
                                .await;
                        }
                    }

                    if is_post_handshake {
                        lifetime_connected = true;
                        self.lifetime_manager.on_connected(hub_conn.clone()).await?;
                        hub_connected = true;
                        self.dispatcher.on_connected(hub_conn.clone()).await?;
                    }
                }
                if should_break {
                    break;
                }
            }

            if hub_connected {
                let _ = self
                    .dispatcher
                    .on_disconnected(hub_conn.clone(), None)
                    .await;
            }
            if lifetime_connected {
                let _ = self
                    .lifetime_manager
                    .on_disconnected(hub_conn.clone())
                    .await;
            }
            Ok(())
        })
    }
}

async fn issue_token_handler(Json(req): Json<IssueTokenRequest>) -> Response {
    let ttl = req.ttl_seconds.unwrap_or(120).clamp(10, 3600);
    let exp_secs = (now_epoch_ms() / 1000) + ttl as i64;
    let claims = JwtClaims {
        sub: req.user_id.clone(),
        name: req.user_id,
        role: req.role,
        gen: req.generation,
        exp: exp_secs,
    };
    match sign_hs256_jwt(&claims) {
        Ok(token) => Json(IssueTokenResponse {
            token,
            expires_utc_ms: exp_secs * 1000,
        })
        .into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

#[derive(Clone)]
struct WebAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

impl WebAssets {
    fn from_env() -> Self {
        let web_root = std::env::var("WEB_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("web"));
        let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
        Self {
            web_root,
            vendor_dir,
        }
    }

    async fn serve_file(path: PathBuf, content_type: &'static str) -> Response {
        match tokio::task::spawn_blocking(move || std::fs::read(&path)).await {
            Ok(Ok(bytes)) => (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, content_type),
                    (header::CACHE_CONTROL, "no-store"),
                ],
                bytes,
            )
                .into_response(),
            _ => (StatusCode::NOT_FOUND, "asset not found").into_response(),
        }
    }
}

fn env_port() -> u16 {
    for key in ["PORT", "ASPNETCORE_HTTP_PORTS"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let hub = Arc::new(EnterpriseHub);
    let descriptor = Arc::new(EnterpriseHub::build_hub_descriptor("EnterpriseHub", hub)?);
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let services = Arc::new(ServiceProvider::new());
    let hub_options = HubOptions::new();

    let hub_dispatcher = Arc::new(
        DefaultHubDispatcher::new(
            descriptor,
            Arc::new(DefaultHubActivator::new(|| EnterpriseHub)),
            lifetime.clone(),
            hub_options.clone(),
            services,
        )
        .with_authorization(
            Arc::new(DefaultHubAuthorizationService),
            Arc::new(EnterprisePolicyProvider),
        ),
    );

    let handler = Arc::new(AuthAwareHubHandler {
        dispatcher: hub_dispatcher,
        lifetime_manager: lifetime,
        protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        user_id_provider: Arc::new(DefaultUserIdProvider),
        options: hub_options,
    });

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));

    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    // Enable `POST /hubs/enterprise/refresh` and custom `OnAuthenticationRefresh` policy check.
    let mut transport_options = HttpConnectionDispatcherOptions::new();
    transport_options.enable_authentication_refresh = true;
    transport_options.close_on_authentication_expiration = true;
    transport_options.on_authentication_refresh = Some(Arc::new(|refresh_ctx| {
        Box::pin(async move {
            let old_gen = refresh_ctx
                .current_user
                .as_ref()
                .and_then(|u| u.find_first(TOKEN_GEN_CLAIM))
                .and_then(|c| c.value.parse::<u32>().ok())
                .unwrap_or(0);
            let new_gen = refresh_ctx
                .new_user
                .as_ref()
                .and_then(|u| u.find_first(TOKEN_GEN_CLAIM))
                .and_then(|c| c.value.parse::<u32>().ok())
                .unwrap_or(0);
            let allowed = new_gen >= old_gen;
            log::info!(
                "OnAuthenticationRefresh conn='{}' gen {old_gen} -> {new_gen} (allowed={allowed})",
                refresh_ctx.connection_id
            );
            Ok(allowed)
        })
    }));

    let hub_router = Router::new()
        .map_connection_handler(
            "/hubs/enterprise",
            http_dispatcher,
            handler,
            transport_options,
        )
        .layer(middleware::from_fn(jwt_auth_middleware));

    let assets = WebAssets::from_env();
    let idx_path = assets.web_root.join("index.html");
    let app_js_path = assets.web_root.join("app.js");
    let css_path = assets.web_root.join("style.css");
    let signalr_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr/dist/browser/signalr.min.js");
    let msgpack_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr-protocol-msgpack/dist/browser/signalr-protocol-msgpack.min.js");

    let app = Router::new()
        .route(
            "/",
            get(move || WebAssets::serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || {
                WebAssets::serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")
            }),
        )
        .route(
            "/style.css",
            get(move || WebAssets::serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route(
            "/vendor/signalr.min.js",
            get(move || {
                WebAssets::serve_file(
                    signalr_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(move || {
                WebAssets::serve_file(
                    msgpack_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "example": "05-auth-jwt-and-refresh"
                }))
            }),
        )
        .route("/auth/token", post(issue_token_handler))
        .merge(hub_router);

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "auth-jwt-refresh-server listening on http://{local_addr} (hub at /hubs/enterprise)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, draining connections...");
        })
        .await?;

    let _ = manager.close_connections().await;
    Ok(())
}
