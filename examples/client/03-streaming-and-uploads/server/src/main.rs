use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{routing::get, Json, Router};
use dxn_signalr_macros::hub;
use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{
    CancellationToken, ClientStreamReceiver, Clock, ConnectionHandler, ConnectionMachine,
    ConnectionSnapshot, DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub, HubCallerClients,
    HubCallerContext, HubConnectionContext, HubDispatcher, HubLifetimeManager, HubOptions,
    HubProtocolResolver, ServerAction, ServerError, ServerHubMessage, ServerStream,
    ServiceProvider, SingleClientProxyExt, SystemClock, TransportConnectionContext, UserIdProvider,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use futures_channel::mpsc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceTick {
    pub symbol: String,
    pub sequence: u32,
    pub price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SensorReading {
    pub sequence: u32,
    pub temperature_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadSummary {
    pub sensor_id: String,
    pub count: u32,
    pub min_c: f64,
    pub max_c: f64,
    pub average_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderProposal {
    pub order_id: String,
    pub symbol: String,
    pub quantity: u32,
    pub limit_price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalDecision {
    pub order_id: String,
    pub approved: bool,
    pub reason: String,
}

#[derive(Default)]
struct StreamState {
    canceled_streams: AtomicU32,
}

pub struct StreamingHub {
    state: Arc<StreamState>,
}

impl StreamingHub {
    fn new(state: Arc<StreamState>) -> Self {
        Self { state }
    }
}

impl Hub for StreamingHub {}

fn stream_from_channel<F, Fut>(producer: F) -> ServerStream
where
    F: FnOnce(mpsc::Sender<Result<EncodedArg, ServerError>>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        producer(tx).await;
    });
    Box::pin(rx)
}

#[hub]
impl StreamingHub {
    /// Server-to-client live price stream that honors early client cancellation.
    #[hub_method("StreamPrices")]
    pub fn stream_prices(
        &self,
        ctx: &HubCallerContext,
        symbol: String,
        max_ticks: u32,
    ) -> ServerStream {
        let aborted = ctx.connection_aborted();
        let state = self.state.clone();
        stream_from_channel(move |mut tx| async move {
            let mut price = 142.50_f64;
            for seq in 1..=max_ticks {
                if aborted.is_cancelled() {
                    break;
                }
                price += if seq % 2 == 0 { 0.35 } else { -0.15 };
                let tick = PriceTick {
                    symbol: symbol.clone(),
                    sequence: seq,
                    price: (price * 100.0).round() / 100.0,
                };
                let encoded = match EncodedArg::from_serialize(&tick) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                };
                if tx.send(Ok(encoded)).await.is_err() {
                    log::info!(
                        "streaming-server: client canceled StreamPrices({}) at tick #{seq}",
                        symbol
                    );
                    state.canceled_streams.fetch_add(1, Ordering::SeqCst);
                    return;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
    }

    #[hub_method("CanceledStreamCount")]
    pub fn canceled_stream_count(&self) -> u32 {
        self.state.canceled_streams.load(Ordering::SeqCst)
    }

    /// Client-to-server bounded upload stream returning aggregated statistics.
    #[hub_method("UploadReadings")]
    pub async fn upload_readings(
        &self,
        sensor_id: String,
        readings: ClientStreamReceiver,
    ) -> Result<UploadSummary, ServerError> {
        let mut rx = readings.into_inner();
        let mut count = 0_u32;
        let mut min_c = f64::INFINITY;
        let mut max_c = f64::NEG_INFINITY;
        let mut sum_c = 0.0_f64;

        while let Some(item) = rx.next().await {
            let payload = item?;
            let reading: SensorReading = payload.decode().map_err(ServerError::Protocol)?;
            count += 1;
            min_c = min_c.min(reading.temperature_c);
            max_c = max_c.max(reading.temperature_c);
            sum_c += reading.temperature_c;
        }

        let summary = UploadSummary {
            sensor_id,
            count,
            min_c: if count > 0 { min_c } else { 0.0 },
            max_c: if count > 0 { max_c } else { 0.0 },
            average_c: if count > 0 {
                (sum_c / f64::from(count) * 100.0).round() / 100.0
            } else {
                0.0
            },
        };
        log::info!(
            "streaming-server: aggregated {} readings for '{}' (avg {:.2} C)",
            summary.count,
            summary.sensor_id,
            summary.average_c
        );
        Ok(summary)
    }

    /// Bidirectional RPC: invokes `"ApproveOrder"` on the calling client and awaits its typed result.
    #[hub_method("RequestOrderApproval")]
    pub async fn request_order_approval(
        &self,
        clients: Arc<dyn HubCallerClients>,
        proposal: OrderProposal,
    ) -> Result<ApprovalDecision, ServerError> {
        log::info!(
            "streaming-server: requesting client approval for order {} ({} x {} @ {:.2})",
            proposal.order_id,
            proposal.quantity,
            proposal.symbol,
            proposal.limit_price
        );
        let arg = EncodedArg::from_serialize(&proposal)?;
        let decision: ApprovalDecision = clients.caller().invoke("ApproveOrder", &[arg]).await?;
        log::info!(
            "streaming-server: client decided order {} -> approved={} ({})",
            decision.order_id,
            decision.approved,
            decision.reason
        );
        Ok(decision)
    }
}

/// Concurrent Tokio `ConnectionHandler` so server streams, client upload streams, and server-to-client
/// `ClientResult` invocations never block the inbound frame loop.
struct ConcurrentHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<DefaultHubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
}

impl ConnectionHandler for ConcurrentHubHandler {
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

            let abort_target = hub_conn.clone();
            connection.connection_aborted.register(move || {
                abort_target.abort();
            });

            let mut machine = ConnectionMachine::new(
                ConnectionSnapshot::new(connection.connection_id, clock.now_epoch_ms()),
                self.options.clone(),
            );

            // Dedicated sequential worker for unary calls (including calls that invoke the client
            // and await a ClientResult) so inbound completions/upload items keep flowing freely.
            let (mut unary_tx, mut unary_rx) = mpsc::channel::<ServerAction>(64);
            let unary_dispatcher = self.dispatcher.clone();
            let unary_conn = hub_conn.clone();
            let unary_worker = tokio::spawn(async move {
                while let Some(action) = unary_rx.next().await {
                    let _ = unary_dispatcher
                        .dispatch_action(unary_conn.clone(), action)
                        .await;
                }
            });

            let mut lifetime_connected = false;
            let mut hub_connected = false;
            let mut disconnect_error: Option<ServerError> = None;

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                let Some(frame) = connection.inbound.next().await else {
                    break;
                };
                let was_handshaked = machine.snapshot().handshake_completed;
                let actions = match machine.step_frame(frame, clock.now_epoch_ms()) {
                    Ok(actions) => actions,
                    Err(err) => {
                        disconnect_error = Some(err);
                        break;
                    }
                };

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
                    let is_persist_after_handshake =
                        matches!(action, ServerAction::PersistSnapshot)
                            && !lifetime_connected
                            && machine.snapshot().handshake_completed;

                    match action {
                        ServerAction::CloseConnection {
                            error,
                            send_close_frame,
                            ..
                        } => {
                            if let Some(close_frame) = send_close_frame {
                                let _ = hub_conn.sink().send_frame(close_frame).await;
                            }
                            if let Some(err_text) = error {
                                disconnect_error = Some(ServerError::Internal(err_text));
                            }
                            should_break = true;
                            break;
                        }
                        ServerAction::SendFrame(out_frame) => {
                            let _ = hub_conn.sink().send_frame(out_frame).await;
                        }
                        ServerAction::PersistSnapshot => {
                            if is_persist_after_handshake {
                                lifetime_connected = true;
                                if let Err(err) = self.lifetime.on_connected(hub_conn.clone()).await
                                {
                                    disconnect_error = Some(err);
                                    should_break = true;
                                    break;
                                }
                                hub_connected = true;
                                if let Err(err) =
                                    self.dispatcher.on_connected(hub_conn.clone()).await
                                {
                                    let close_msg = ServerHubMessage::Close {
                                        error: Some(err.wire_message(true)),
                                        allow_reconnect: false,
                                    };
                                    let _ = hub_conn
                                        .write_message(&close_msg, &CancellationToken::none())
                                        .await;
                                    disconnect_error = Some(err);
                                    should_break = true;
                                    break;
                                }
                            }
                        }
                        ServerAction::StartServerStream { .. } => {
                            let fut = self
                                .dispatcher
                                .clone()
                                .dispatch_action_owned(hub_conn.clone(), action);
                            tokio::spawn(async move {
                                let _ = fut.await;
                            });
                        }
                        ServerAction::InvokeHub { ref stream_ids, .. }
                            if !stream_ids.is_empty() =>
                        {
                            let fut = self
                                .dispatcher
                                .clone()
                                .dispatch_action_owned(hub_conn.clone(), action);
                            tokio::spawn(async move {
                                let _ = fut.await;
                            });
                        }
                        ServerAction::InvokeHub { .. } => {
                            if unary_tx.send(action).await.is_err() {
                                break;
                            }
                        }
                        other => {
                            let _ = self
                                .dispatcher
                                .dispatch_action(hub_conn.clone(), other)
                                .await;
                        }
                    }
                }

                if should_break {
                    break;
                }
            }

            drop(unary_tx);
            let _ = unary_worker.await;

            if hub_connected {
                let _ = self
                    .dispatcher
                    .on_disconnected(hub_conn.clone(), disconnect_error)
                    .await;
            }
            if lifetime_connected {
                let _ = self.lifetime.on_disconnected(hub_conn).await;
            }
            Ok(())
        })
    }
}

fn env_port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let state = Arc::new(StreamState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(StreamingHub::new(state.clone()));
    let descriptor = Arc::new(StreamingHub::build_hub_descriptor(
        "StreamingHub",
        hub.clone(),
    )?);

    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_state = state.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        StreamingHub::new(activator_state.clone())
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

    let handler: Arc<dyn ConnectionHandler> = Arc::new(ConcurrentHubHandler {
        dispatcher,
        lifetime,
        protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        user_id_provider: Arc::new(DefaultUserIdProvider),
        options: hub_options,
    });

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let app = Router::new()
        .route(
            "/",
            get(|| async {
                Json(serde_json::json!({
                    "example": "03-streaming-and-uploads",
                    "status": "ready",
                    "hub": "/streaming",
                    "health": "/health"
                }))
            }),
        )
        .route(
            "/health",
            get(|| async { Json(serde_json::json!({ "status": "ready", "hub": "/streaming" })) }),
        )
        .map_connection_handler(
            "/streaming",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("streaming-server listening on http://{bound} (hub: /streaming)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
