//! Example 06: SignalR Client Inside a Cloudflare Durable Object (`BridgeHubDO`).
//!
//! Demonstrates a Durable Object that simultaneously:
//! 1. Connects **outbound** as a real SignalR client (`dxn-signalr-protocol` negotiate, handshake,
//!    JSON record framing, ping replies, and `worker::WebSocket::connect`) to an upstream native
//!    Tokio SignalR server (`/hubs/market`).
//! 2. Persists received domain events (`QuoteUpdated`) into Durable Object SQLite (`bridge_events`)
//!    so snapshots survive DO hibernation and eviction.
//! 3. Re-broadcasts updates (`EdgeQuote`) to downstream hibernating edge SignalR clients on
//!    `/hubs/edge` via `SignalRHubDoCore` and `DoLocalLifetimeManager`.
//! 4. Uses the DO's multiplexed Alarm (`signalr_timers`) to reconnect automatically if the
//!    upstream WebSocket drops.
//!
//! **Cloudflare Hibernation Tradeoff:**
//! Outgoing `worker::WebSocket::connect` sockets do **not** hibernate — Cloudflare only hibernates
//! incoming WebSockets accepted via `state.accept_web_socket`. While the outbound upstream bridge
//! socket is open, this DO remains awake and accrues active duration billing. In production, share
//! one bridge DO across many downstream viewers (amortizing one awake DO) or close the upstream
//! socket when idle and rely on DO SQLite `bridge_events` + Alarm-driven reconnects.

#![allow(clippy::arc_with_non_send_sync)]

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoLocalLifetimeManager, DoState,
    DoWebSocket, EdgeWorkerRouter, HubControlCommand, MultiplexedAlarmScheduler, SignalRHubDoCore,
    SingleShardRouter, SqlValue, SqliteHubStore, TimerKind, UpgradeMetadata,
};
use dxn_signalr_protocol::{
    decode_json, json_records, parse_handshake_response_message, ping_frame, HandshakeRequest,
    HubProtocolKind, InboundMessage, NegotiatePayload, NegotiateProtocol, RECORD_SEPARATOR,
};
use dxn_signalr_server::{
    DefaultHubActivator, DynamicHub, EncodedArg, HubBuilder, HubDescriptor, HubLifetimeManager,
    RawFrame, ServerError, ServiceProvider,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use worker::*;

const DEFAULT_SIGNING_SECRET: &str = "dxn-signalr-ex-06-local-dev-signing-secret-change-in-prod";
const BRIDGE_SHARD: &str = "bridge-primary";
const RECONNECT_TIMER_ID: &str = "upstream-signalr-reconnect";
const RECONNECT_TIMER_KIND: &str = "upstream_reconnect";
const RECONNECT_DELAY_MS: i64 = 5_000;
const HIBERNATION_NOTE: &str = "Outgoing worker::WebSocket::connect sockets prevent DO hibernation while open; amortize one bridge DO across many downstream hibernating clients and use DO SQLite + Alarm-driven reconnects.";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedQuote {
    seq: i64,
    symbol: String,
    price: f64,
    received_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BridgeStatus {
    upstream_url: Option<String>,
    ticker: String,
    status: String,
    cached_event_count: usize,
    hibernation_note: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectBridgeRequest {
    upstream_url: Option<String>,
    ticker: Option<String>,
}

struct BridgeService {
    state: Arc<WorkerDoState>,
    store: SqliteHubStore,
    alarms: MultiplexedAlarmScheduler,
    lifetime: Arc<DoLocalLifetimeManager>,
    default_upstream_url: Option<String>,
}

impl BridgeService {
    fn init_tables(&self) -> Result<()> {
        self.store
            .sql()
            .exec(
                "CREATE TABLE IF NOT EXISTS bridge_config (\
                    cfg_key TEXT PRIMARY KEY,\
                    cfg_value TEXT NOT NULL\
                 ) WITHOUT ROWID",
                &[],
            )
            .map_err(worker::Error::from)?;
        self.store
            .sql()
            .exec(
                "CREATE TABLE IF NOT EXISTS bridge_events (\
                    seq INTEGER PRIMARY KEY,\
                    symbol TEXT NOT NULL,\
                    price TEXT NOT NULL,\
                    received_at_ms INTEGER NOT NULL\
                 )",
                &[],
            )
            .map_err(worker::Error::from)?;
        Ok(())
    }

    fn set_config(&self, key: &str, value: &str) -> Result<()> {
        self.store
            .sql()
            .exec(
                "INSERT OR REPLACE INTO bridge_config (cfg_key, cfg_value) VALUES (?, ?)",
                &[SqlValue::from(key), SqlValue::from(value)],
            )
            .map_err(worker::Error::from)?;
        Ok(())
    }

    fn get_config(&self, key: &str) -> Option<String> {
        self.store
            .sql()
            .exec(
                "SELECT cfg_value FROM bridge_config WHERE cfg_key = ?",
                &[SqlValue::from(key)],
            )
            .ok()
            .and_then(|rows| {
                rows.first()
                    .and_then(|r| r.first())
                    .and_then(SqlValue::as_text)
                    .map(ToString::to_string)
            })
    }

    fn record_quote(&self, seq: i64, symbol: &str, price: f64) -> Result<()> {
        let now_ms = self.state.now_epoch_ms();
        self.store
            .sql()
            .exec(
                "INSERT OR REPLACE INTO bridge_events (seq, symbol, price, received_at_ms) \
                 VALUES (?, ?, ?, ?)",
                &[
                    SqlValue::Integer(seq),
                    SqlValue::from(symbol),
                    SqlValue::from(price.to_string()),
                    SqlValue::Integer(now_ms),
                ],
            )
            .map_err(worker::Error::from)?;
        Ok(())
    }

    fn cached_quotes(&self) -> Result<Vec<CachedQuote>> {
        let rows = self
            .store
            .sql()
            .exec(
                "SELECT seq, symbol, price, received_at_ms FROM bridge_events ORDER BY seq ASC",
                &[],
            )
            .map_err(worker::Error::from)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            if let (Some(seq), Some(symbol), Some(price_str), Some(received_at_ms)) = (
                row.first().and_then(SqlValue::as_i64),
                row.get(1).and_then(SqlValue::as_text),
                row.get(2).and_then(SqlValue::as_text),
                row.get(3).and_then(SqlValue::as_i64),
            ) {
                let price = price_str.parse::<f64>().unwrap_or(0.0);
                out.push(CachedQuote {
                    seq,
                    symbol: symbol.to_string(),
                    price,
                    received_at_ms,
                });
            }
        }
        Ok(out)
    }

    fn status_snapshot(&self) -> BridgeStatus {
        let upstream_url = self
            .get_config("upstream_url")
            .or_else(|| self.default_upstream_url.clone());
        let ticker = self
            .get_config("ticker")
            .unwrap_or_else(|| "DXN".to_string());
        let status = self
            .get_config("status")
            .unwrap_or_else(|| "disconnected".to_string());
        let cached_event_count = self.cached_quotes().map(|v| v.len()).unwrap_or(0);
        BridgeStatus {
            upstream_url,
            ticker,
            status,
            cached_event_count,
            hibernation_note: HIBERNATION_NOTE.to_string(),
        }
    }

    /// Connects this Durable Object outbound to the upstream SignalR server using
    /// `dxn-signalr-protocol` (negotiate + JSON handshake + framing) and `worker::WebSocket::connect`.
    async fn connect_upstream(
        self: &Arc<Self>,
        upstream_base: &str,
        ticker: &str,
    ) -> Result<BridgeStatus> {
        let trimmed = upstream_base.trim_end_matches('/');
        self.set_config("upstream_url", trimmed)?;
        self.set_config("ticker", ticker)?;
        self.set_config("status", "connecting")?;

        // 1. SignalR `/negotiate` (`POST {upstream}/hubs/market/negotiate?negotiateVersion=1`).
        let neg_url = format!("{trimmed}/hubs/market/negotiate?negotiateVersion=1");
        let neg_req = Request::new(&neg_url, Method::Post)?;
        let mut neg_resp = Fetch::Request(neg_req).send().await?;
        let neg_bytes = neg_resp.bytes().await?;
        let token = match NegotiateProtocol::parse_response(&neg_bytes)
            .map_err(|e| worker::Error::RustError(e.to_string()))?
        {
            NegotiatePayload::V1(v1) => v1.connection_token,
            NegotiatePayload::V0(v0) => v0.connection_id,
            NegotiatePayload::Redirect(r) => {
                return Err(worker::Error::RustError(format!(
                    "unexpected negotiate redirect to {}",
                    r.url
                )));
            }
            NegotiatePayload::Error(err) => {
                return Err(worker::Error::RustError(format!(
                    "upstream negotiate error: {}",
                    err.error
                )));
            }
        };

        // 2. Open outbound WebSocket to the negotiated SignalR endpoint.
        let ws_url_str = format!("{trimmed}/hubs/market?id={token}");
        let ws_url = Url::parse(&ws_url_str)?;
        let ws = WebSocket::connect(ws_url).await?;

        // 3. Spawn background outbound SignalR reader loop.
        // Note: `ws.events()` MUST be registered before `ws.accept()`!
        let svc = self.clone();
        let ticker_owned = ticker.to_string();
        self.set_config("status", "connected")?;

        worker::wasm_bindgen_futures::spawn_local(async move {
            let Ok(mut events) = ws.events() else {
                let _ = svc.schedule_reconnect().await;
                return;
            };
            if ws.accept().is_err() {
                let _ = svc.schedule_reconnect().await;
                return;
            }

            // Send SignalR JSON handshake request (`{"protocol":"json","version":1}\x1e`).
            let Ok(hs_frame) = HandshakeRequest::new("json").to_json_frame() else {
                let _ = svc.schedule_reconnect().await;
                return;
            };
            if let Ok(hs_text) = std::str::from_utf8(hs_frame.bytes()) {
                if ws.send_with_str(hs_text).is_err() {
                    let _ = svc.schedule_reconnect().await;
                    return;
                }
            }

            let mut handshaked = false;
            while let Some(ev) = events.next().await {
                match ev {
                    Ok(WebsocketEvent::Message(msg)) => {
                        let Some(text) = msg.text() else {
                            continue;
                        };
                        let remaining: String = if !handshaked {
                            match parse_handshake_response_message(text.as_bytes()) {
                                Ok((resp, trailing)) => {
                                    if resp.error().is_some() {
                                        let _ = ws.close(Some(1002), Some("handshake error"));
                                        break;
                                    }
                                    handshaked = true;
                                    // Subscribe to the upstream ticker group via SignalR Invocation.
                                    let sub_frame = format!(
                                        "{{\"type\":1,\"invocationId\":\"sub-1\",\"target\":\"SubscribeTicker\",\"arguments\":[{}]}}{}",
                                        serde_json::to_string(&ticker_owned)
                                            .unwrap_or_else(|_| "\"DXN\"".to_string()),
                                        RECORD_SEPARATOR
                                    );
                                    if ws.send_with_str(&sub_frame).is_err() {
                                        break;
                                    }
                                    String::from_utf8_lossy(trailing).into_owned()
                                }
                                Err(_) => continue,
                            }
                        } else {
                            text
                        };

                        if remaining.is_empty() {
                            continue;
                        }

                        for record in json_records(&remaining) {
                            let Ok(inbound) = decode_json(record) else {
                                continue;
                            };
                            match inbound {
                                InboundMessage::Ping => {
                                    let pong = ping_frame(HubProtocolKind::Json);
                                    if let Ok(pong_str) = std::str::from_utf8(pong.bytes()) {
                                        let _ = ws.send_with_str(pong_str);
                                    }
                                }
                                InboundMessage::Invocation(inv)
                                    if inv.target.eq_ignore_ascii_case("QuoteUpdated") =>
                                {
                                    let symbol: String = inv
                                        .arguments
                                        .first()
                                        .and_then(|p| p.decode().ok())
                                        .unwrap_or_else(|| ticker_owned.clone());
                                    let price: f64 = inv
                                        .arguments
                                        .get(1)
                                        .and_then(|p| p.decode().ok())
                                        .unwrap_or(0.0);
                                    let seq: i64 = inv
                                        .arguments
                                        .get(2)
                                        .and_then(|p| p.decode().ok())
                                        .unwrap_or(0);

                                    let _ = svc.record_quote(seq, &symbol, price);
                                    let _ = svc
                                        .lifetime
                                        .send_all(
                                            "EdgeQuote",
                                            &[
                                                EncodedArg::from(symbol),
                                                EncodedArg::Json(serde_json::json!(price)),
                                                EncodedArg::from(seq),
                                            ],
                                        )
                                        .await;
                                }
                                InboundMessage::Close { .. } => {
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                    Ok(WebsocketEvent::Close(_)) | Err(_) => {
                        break;
                    }
                }
            }

            let _ = svc.schedule_reconnect().await;
        });

        Ok(self.status_snapshot())
    }

    async fn schedule_reconnect(&self) -> Result<()> {
        let _ = self.set_config("status", "reconnecting");
        let fire_at = self.state.now_epoch_ms().saturating_add(RECONNECT_DELAY_MS);
        self.alarms
            .schedule_typed(
                RECONNECT_TIMER_ID,
                TimerKind::Custom(RECONNECT_TIMER_KIND.to_string()),
                "",
                fire_at,
                Vec::new(),
            )
            .await
            .map_err(worker::Error::from)?;
        Ok(())
    }
}

fn build_bridge_descriptor() -> Arc<HubDescriptor> {
    Arc::new(
        HubBuilder::new("EdgeBridgeHub")
            .method("ConnectUpstream", |ctx, args, _| {
                Box::pin(async move {
                    let svc = ctx
                        .services
                        .get::<BridgeService>()
                        .ok_or_else(|| ServerError::Internal("BridgeService unavailable".into()))?;
                    let upstream_url = args
                        .first()
                        .and_then(|a| a.decode::<String>().ok())
                        .or_else(|| svc.default_upstream_url.clone())
                        .ok_or_else(|| {
                            ServerError::InvalidArguments("missing upstream_url".into())
                        })?;
                    let ticker = args
                        .get(1)
                        .and_then(|a| a.decode::<String>().ok())
                        .unwrap_or_else(|| "DXN".to_string());

                    let status = svc
                        .connect_upstream(&upstream_url, &ticker)
                        .await
                        .map_err(|e| ServerError::Internal(e.to_string()))?;
                    Ok(Some(EncodedArg::from_serialize(&status)?))
                })
            })
            .expect("register ConnectUpstream")
            .method("GetCachedQuotes", |ctx, _args, _| {
                Box::pin(async move {
                    let svc = ctx
                        .services
                        .get::<BridgeService>()
                        .ok_or_else(|| ServerError::Internal("BridgeService unavailable".into()))?;
                    let quotes = svc
                        .cached_quotes()
                        .map_err(|e| ServerError::Internal(e.to_string()))?;
                    Ok(Some(EncodedArg::from_serialize(&quotes)?))
                })
            })
            .expect("register GetCachedQuotes")
            .method("GetBridgeStatus", |ctx, _args, _| {
                Box::pin(async move {
                    let svc = ctx
                        .services
                        .get::<BridgeService>()
                        .ok_or_else(|| ServerError::Internal("BridgeService unavailable".into()))?;
                    let status = svc.status_snapshot();
                    Ok(Some(EncodedArg::from_serialize(&status)?))
                })
            })
            .expect("register GetBridgeStatus")
            .build(),
    )
}

fn signing_secret(env: &Env) -> Vec<u8> {
    env.secret("SIGNALR_TOKEN_SECRET")
        .or_else(|_| env.var("SIGNALR_TOKEN_SECRET"))
        .map(|s| s.to_string().into_bytes())
        .unwrap_or_else(|_| DEFAULT_SIGNING_SECRET.as_bytes().to_vec())
}

#[event(fetch)]
pub async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.url()?.path().to_string();

    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden", 403);
    }

    if req.method() == Method::Get && (path == "/" || path == "/api/info") {
        return Response::from_json(&serde_json::json!({
            "example": "06-do-signalr-client-bridge",
            "status": "ready",
            "hub": "/hubs/edge",
            "bridgeConnect": "/bridge/connect",
            "upstreamPublish": "/api/upstream/publish",
            "health": "/health"
        }));
    }

    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    // Proxy custom quote publishes from the interactive UI to the upstream Tokio SignalR server.
    if req.method() == Method::Post && path == "/api/upstream/publish" {
        let upstream = env
            .var("UPSTREAM_SIGNALR_URL")
            .map(|v| v.to_string())
            .map_err(|_| worker::Error::RustError("UPSTREAM_SIGNALR_URL not configured".into()))?;
        let body_text = req.text().await?;
        let target = format!("{}/api/publish", upstream.trim_end_matches('/'));
        let headers = Headers::new();
        headers.set("content-type", "application/json")?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(headers)
            .with_body(Some(body_text.into()));
        let forward = Request::new_with_init(&target, &init)?;
        return Fetch::Request(forward).send().await;
    }

    // Optional HTTP endpoint to trigger or retarget the DO's outbound SignalR client bridge.
    if req.method() == Method::Post && path == "/bridge/connect" {
        let body_text = req.text().await?;
        let ns = env.durable_object("SIGNALR_HUB")?;
        let stub = ns.id_from_name(BRIDGE_SHARD)?.get_stub()?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_body(Some(body_text.into()));
        let forward = Request::new_with_init("https://signalr.internal/__bridge_connect", &init)?;
        return stub.fetch_with_request(forward).await;
    }

    if !path.starts_with("/hubs/edge") {
        return Response::error("Not Found", 404);
    }

    let signer = ConnectionTokenSigner::new(signing_secret(&env)).map_err(worker::Error::from)?;
    let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new(BRIDGE_SHARD)))
        .with_cors(CorsConfig::default());

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

#[durable_object]
pub struct BridgeHubDO {
    worker_state: Arc<WorkerDoState>,
    bridge: Arc<BridgeService>,
    core: SignalRHubDoCore<DynamicHub>,
}

impl DurableObject for BridgeHubDO {
    fn new(state: State, env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let store = SqliteHubStore::new(worker_state.sql()).expect("init SqliteHubStore");
        let default_upstream_url = env.var("UPSTREAM_SIGNALR_URL").ok().map(|v| v.to_string());

        let services = Arc::new(ServiceProvider::new());
        let core = SignalRHubDoCore::new(
            worker_state.clone(),
            build_bridge_descriptor(),
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            services.clone(),
            CloudflareHubOptions::default(),
        )
        .expect("initialize BridgeHubDO core");

        let bridge = Arc::new(BridgeService {
            state: worker_state.clone(),
            store,
            alarms: core.alarms().clone(),
            lifetime: core.local_lifetime_manager().clone(),
            default_upstream_url,
        });
        bridge.init_tables().expect("init bridge SQLite tables");
        services.register_arc(bridge.clone());

        Self {
            worker_state,
            bridge,
            core,
        }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let url = req.url()?;
        if req.method() == Method::Post && url.path() == "/__dispatch" {
            let cmd: HubControlCommand = req.json().await?;
            let resp = self
                .core
                .handle_internal_dispatch(cmd)
                .await
                .map_err(worker::Error::from)?;
            return Response::from_json(&resp);
        }

        if req.method() == Method::Post && url.path() == "/__bridge_connect" {
            let body: ConnectBridgeRequest = req.json().await?;
            let upstream = body
                .upstream_url
                .or_else(|| self.bridge.default_upstream_url.clone())
                .ok_or_else(|| worker::Error::RustError("missing upstreamUrl".into()))?;
            let ticker = body.ticker.unwrap_or_else(|| "DXN".to_string());
            let status = self.bridge.connect_upstream(&upstream, &ticker).await?;
            return Response::from_json(&status);
        }

        let mut headers_map = BTreeMap::new();
        for (k, v) in req.headers().entries() {
            headers_map.insert(k.to_ascii_lowercase(), v);
        }
        let mut query_map = BTreeMap::new();
        for (k, v) in url.query_pairs() {
            query_map.insert(k.into_owned(), v.into_owned());
        }
        let meta =
            UpgradeMetadata::from_headers(&headers_map, query_map).map_err(worker::Error::from)?;

        let pair = WebSocketPair::new()?;
        let tags = build_immutable_tags(&meta.connection_id, meta.user_id.as_deref())
            .map_err(worker::Error::from)?;
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        let accepted_ws = self
            .worker_state
            .accept_worker_websocket(pair.server, &meta.connection_id, &tag_refs)
            .map_err(worker::Error::from)?;
        self.core
            .initialize_accepted_websocket(accepted_ws, meta)
            .await
            .map_err(worker::Error::from)?;

        Response::from_websocket(pair.client)
    }

    async fn websocket_message(
        &self,
        ws: WebSocket,
        message: WebSocketIncomingMessage,
    ) -> Result<()> {
        let wrapped: Arc<dyn DoWebSocket> =
            Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
        let frame = match message {
            WebSocketIncomingMessage::String(s) => RawFrame::Text(s),
            WebSocketIncomingMessage::Binary(b) => RawFrame::Binary(b),
        };
        self.core
            .websocket_message(wrapped, frame)
            .await
            .map_err(worker::Error::from)
    }

    async fn websocket_close(
        &self,
        ws: WebSocket,
        code: usize,
        reason: String,
        was_clean: bool,
    ) -> Result<()> {
        let wrapped: Arc<dyn DoWebSocket> =
            Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
        self.core
            .websocket_close(wrapped, code as u16, &reason, was_clean)
            .await
            .map_err(worker::Error::from)
    }

    async fn websocket_error(&self, ws: WebSocket, error: Error) -> Result<()> {
        let wrapped: Arc<dyn DoWebSocket> =
            Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
        self.core
            .websocket_error(wrapped, &error.to_string())
            .await
            .map_err(worker::Error::from)
    }

    async fn alarm(&self) -> Result<Response> {
        let now_ms = self.worker_state.now_epoch_ms();
        let due_reconnect = self
            .bridge
            .store
            .sql()
            .exec(
                "SELECT timer_id FROM signalr_timers WHERE kind = ? AND fire_at_ms <= ?",
                &[
                    SqlValue::from(RECONNECT_TIMER_KIND),
                    SqlValue::Integer(now_ms),
                ],
            )
            .map_err(worker::Error::from)?;

        self.core.alarm().await.map_err(worker::Error::from)?;

        if !due_reconnect.is_empty() {
            if let Some(upstream_url) = self
                .bridge
                .get_config("upstream_url")
                .or_else(|| self.bridge.default_upstream_url.clone())
            {
                let ticker = self
                    .bridge
                    .get_config("ticker")
                    .unwrap_or_else(|| "DXN".to_string());
                if self
                    .bridge
                    .connect_upstream(&upstream_url, &ticker)
                    .await
                    .is_err()
                {
                    let _ = self.bridge.schedule_reconnect().await;
                }
            }
        }

        Response::ok("ok")
    }
}
