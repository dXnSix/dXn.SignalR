use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    extract::Request,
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
    HubCallerContext, HubConnectionHandler, HubOptions, ServiceProvider, SystemClock, CLAIM_NAME,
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
    pub token_generation: u32,
    pub client_app: String,
    pub correlation_id: String,
}

pub struct SecurityHub;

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

        SecuritySnapshot {
            user,
            token_generation,
            client_app,
            correlation_id,
        }
    }

    #[hub_method("VerifyEcho")]
    pub fn verify_echo(&self, text: String) -> String {
        format!("[secured] {text}")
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

async fn bearer_auth_middleware(mut req: Request, next: Next) -> Response {
    let path = req.uri().path();
    if path == "/" || path == "/health" {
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
        return StatusCode::UNAUTHORIZED.into_response();
    };

    let Some(gen_str) = token.strip_prefix(TOKEN_PREFIX) else {
        log::warn!("security-server: rejected invalid bearer token on {path}");
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Ok(generation) = gen_str.parse::<u32>() else {
        return StatusCode::UNAUTHORIZED.into_response();
    };

    let client_app = req
        .headers()
        .get("x-client-app")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unspecified")
        .to_string();
    let correlation_id = req
        .headers()
        .get("x-correlation-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("none")
        .to_string();

    let mut identity = ClaimsIdentity::authenticated(
        "Bearer",
        vec![
            Claim::new("sub", "service-client"),
            Claim::new(CLAIM_NAME, "service-client"),
            Claim::new(CLAIM_TOKEN_GEN, generation.to_string()),
            Claim::new(CLAIM_CLIENT_APP, client_app),
            Claim::new(CLAIM_CORRELATION_ID, correlation_id),
        ],
    );
    identity.name = Some("service-client".to_string());
    let principal = ClaimsPrincipal {
        identities: vec![identity],
        ..Default::default()
    };

    req.extensions_mut()
        .insert(RequestPrincipalExtension(principal));
    next.run(req).await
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

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(SecurityHub);
    let descriptor = Arc::new(SecurityHub::build_hub_descriptor(
        "SecurityHub",
        hub.clone(),
    )?);
    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator = Arc::new(DefaultHubActivator::new(|| SecurityHub));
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

    let signalr_router = Router::new()
        .route(
            "/",
            get(|| async {
                Json(serde_json::json!({
                    "example": "05-auth-tls-and-headers",
                    "status": "ready",
                    "hubs": ["/secure", "/direct"],
                    "health": "/health"
                }))
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "hubs": ["/secure", "/direct"]
                }))
            }),
        )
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
        .layer(middleware::from_fn(bearer_auth_middleware));

    // HTTPS listener for SignalR traffic using the ephemeral CA cert provisioned by Aspire.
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
        log::info!("security-server HTTPS listening on https://{bound_https} (/secure, /direct)");
        tokio::spawn(serve_tls_router(
            https_listener,
            acceptor,
            signalr_router.clone(),
        ));
    } else {
        log::warn!(
            "HTTPS_PORT / TLS_CERT_PATH / TLS_KEY_PATH not set; running HTTP health endpoint only."
        );
    }

    // HTTP listener for Aspire's /health probe.
    let http_port = env_port("PORT").unwrap_or(0);
    let http_addr = SocketAddr::from(([127, 0, 0, 1], http_port));
    let http_listener = TcpListener::bind(http_addr).await?;
    let bound_http = http_listener.local_addr()?;
    log::info!("security-server HTTP health listening on http://{bound_http}/health");

    axum::serve(http_listener, signalr_router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
