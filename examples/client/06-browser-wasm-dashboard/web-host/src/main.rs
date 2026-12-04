use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

use axum::{
    extract::{Path as AxumPath, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use tokio::net::TcpListener;

#[derive(Clone)]
struct WebHostState {
    www_dir: PathBuf,
    wasm_pkg_dir: PathBuf,
    signalr_url: String,
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("wasm") => "application/wasm",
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

async fn serve_index(State(state): State<WebHostState>) -> Response {
    serve_file(state.www_dir.join("index.html")).await
}

async fn serve_app_js(State(state): State<WebHostState>) -> Response {
    serve_file(state.www_dir.join("app.js")).await
}

async fn serve_style_css(State(state): State<WebHostState>) -> Response {
    serve_file(state.www_dir.join("style.css")).await
}

async fn serve_pkg_file(
    State(state): State<WebHostState>,
    AxumPath(filename): AxumPath<String>,
) -> Response {
    if filename.contains("..") || filename.contains('/') || filename.contains('\\') {
        return StatusCode::BAD_REQUEST.into_response();
    }
    serve_file(state.wasm_pkg_dir.join(filename)).await
}

async fn serve_config(State(state): State<WebHostState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "signalrUrl": state.signalr_url,
        "hubPath": "/dashboard"
    }))
}

async fn serve_api_state(State(state): State<WebHostState>) -> Json<serde_json::Value> {
    let wasm_ready = state.wasm_pkg_dir.join("dashboard_client_bg.wasm").exists();
    Json(serde_json::json!({
        "client": "wasm-web-client",
        "signalrUrl": state.signalr_url,
        "hubPath": "/dashboard",
        "wasmReady": wasm_ready
    }))
}

fn client_port() -> u16 {
    std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let www_dir = std::env::var("WWW_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("www"));
    let wasm_pkg_dir = std::env::var("WASM_PKG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("www/pkg"));
    let signalr_url = std::env::var("SIGNALR_URL")
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .map_err(|_| {
            "SIGNALR_URL is not set. Run via `aspire run` to inject dashboard-server URL."
        })?;

    let state = WebHostState {
        www_dir,
        wasm_pkg_dir,
        signalr_url: signalr_url.clone(),
    };

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/pkg/{file}", get(serve_pkg_file))
        .route("/config.json", get(serve_config))
        .route("/api/state", get(serve_api_state))
        .with_state(state);

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!(
        "wasm-web-client listening on http://{bound} (Browser WASM UI -> SignalR backend: {signalr_url}/dashboard)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
