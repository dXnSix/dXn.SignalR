//! Hibernation-first `SignalRHubDO` runtime engine ([`SignalRHubDoCore`]).
//!
//! Bridges Cloudflare Durable Objects WebSocket Hibernation (`fetch` upgrade, `websocket_message`,
//! `websocket_close`, `websocket_error`, `alarm`, and internal `/__dispatch`) directly into
//! [`dxn_signalr_server`]'s Sans-I/O state machine and [`DefaultHubDispatcher`].

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, PoisonError},
};

use dxn_signalr_protocol::{HubProtocolKind, OwnedPayload};
#[cfg(feature = "messagepack")]
use dxn_signalr_server::MessagePackHubProtocol;
use dxn_signalr_server::{
    step_connection, Claim, ClaimsPrincipal, ConnectionSnapshot, DefaultHubActivator,
    DefaultHubDispatcher, HttpContextFeature, Hub, HubActivator, HubConnectionContext,
    HubDescriptor, HubDispatcher, HubLifetimeManager, HubOptions, HubProtocol, JsonHubProtocol,
    RawFrame, ServerAction, ServerError, ServiceProvider, CLAIM_NAME, CLAIM_NAME_IDENTIFIER,
};

use crate::{
    alarms::{MultiplexedAlarmScheduler, TimerKind},
    attachment::{
        build_immutable_tags, connection_id_from_tags, connection_tag, load_connection_snapshot,
        save_connection_snapshot,
    },
    edge::{
        HEADER_AUTH_TYPE, HEADER_CLAIMS, HEADER_CONNECTION_ID, HEADER_HUB_PATH, HEADER_USER_ID,
    },
    error::CloudflareError,
    hub_context::{HubControlCommand, HubControlResponse},
    lifetime::DoLocalLifetimeManager,
    multi_shard::{MultiShardCloudflareLifetimeManager, DEFAULT_CROSS_SHARD_RESULT_TTL_MS},
    platform::{
        DoShardClient, DoState, DoWebSocket, WsFrameSink, DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES,
        JSON_PING_PAYLOAD, MSGPACK_PING_BYTES,
    },
    sqlite_store::{OrphanReconcileReport, SqliteHubStore},
};

/// Configuration for [`SignalRHubDoCore`] on Cloudflare Durable Objects.
#[derive(Debug, Clone)]
pub struct CloudflareHubOptions {
    /// Core ASP.NET Core SignalR [`HubOptions`] (handshake timeout, max message size, detailed
    /// errors, stream buffer capacity, filters).
    pub hub_options: HubOptions,
    /// Maximum serialized attachment size in bytes before connection `Items` transparently spill
    /// to SQLite `signalr_connection_items` (capped at Cloudflare's 16,384 B hard ceiling).
    pub attachment_spill_threshold_bytes: usize,
    /// Optional interval in milliseconds for periodic orphan reconciliation sweep alarms.
    pub orphan_sweep_interval_ms: Option<i64>,
    /// Timeout in milliseconds for pending cross-shard client results.
    pub client_result_timeout_ms: i64,
    /// When `true`, client-to-server upload stream items are mirrored into SQLite
    /// `signalr_upload_streams` for hibernation-safe uploads.
    pub durable_upload_streams: bool,
}

impl Default for CloudflareHubOptions {
    fn default() -> Self {
        Self {
            hub_options: HubOptions::default(),
            attachment_spill_threshold_bytes: DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES,
            orphan_sweep_interval_ms: None,
            client_result_timeout_ms: DEFAULT_CROSS_SHARD_RESULT_TTL_MS,
            durable_upload_streams: false,
        }
    }
}

/// Verified metadata extracted from sanitized Edge Worker headers when accepting a WebSocket
/// upgrade inside a Durable Object.
#[derive(Debug, Clone)]
pub struct UpgradeMetadata {
    /// Verified SignalR connection identifier.
    pub connection_id: String,
    /// Verified authenticated user ID, if any.
    pub user_id: Option<String>,
    /// Verified authentication scheme/type, if any.
    pub auth_type: Option<String>,
    /// Verified compact `(claim_type, claim_value)` pairs.
    pub claims: Vec<(String, String)>,
    /// Normalized hub path.
    pub hub_path: String,
    /// Sanitized request headers for `HttpContextFeature`.
    pub headers: BTreeMap<String, String>,
    /// Query parameters for `HttpContextFeature`.
    pub query: BTreeMap<String, String>,
}

impl UpgradeMetadata {
    /// Builds [`UpgradeMetadata`] from sanitized headers injected by [`crate::edge::EdgeWorkerRouter`].
    pub fn from_headers(
        headers: &BTreeMap<String, String>,
        query: BTreeMap<String, String>,
    ) -> Result<Self, CloudflareError> {
        let connection_id = headers
            .get(HEADER_CONNECTION_ID)
            .cloned()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CloudflareError::Unauthorized(format!("missing trusted {HEADER_CONNECTION_ID}"))
            })?;
        let user_id = headers
            .get(HEADER_USER_ID)
            .cloned()
            .filter(|s| !s.is_empty());
        let auth_type = headers
            .get(HEADER_AUTH_TYPE)
            .cloned()
            .filter(|s| !s.is_empty());
        let claims = match headers.get(HEADER_CLAIMS) {
            Some(raw) if !raw.is_empty() => serde_json::from_str(raw)?,
            _ => Vec::new(),
        };
        let hub_path = headers
            .get(HEADER_HUB_PATH)
            .cloned()
            .unwrap_or_else(|| "/".to_string());
        Ok(Self {
            connection_id,
            user_id,
            auth_type,
            claims,
            hub_path,
            headers: headers.clone(),
            query,
        })
    }
}

/// Hibernation-first SignalR Durable Object runtime engine.
///
/// Safe to drop and reconstruct across Cloudflare Durable Object hibernation cycles: all durable
/// state resides strictly in WebSocket immutable tags (`cid:`/`uid:`), WebSocket attachments
/// (`ConnectionSnapshot`), and SQLite (`signalr_groups`, `signalr_connection_items`,
/// `signalr_timers`, `signalr_upload_streams`, `signalr_pending_results`).
pub struct SignalRHubDoCore<H: Hub> {
    state: Arc<dyn DoState>,
    store: SqliteHubStore,
    alarms: MultiplexedAlarmScheduler,
    local_lifetime: Arc<DoLocalLifetimeManager>,
    multi_shard_lifetime: Option<Arc<MultiShardCloudflareLifetimeManager>>,
    lifetime: Arc<dyn HubLifetimeManager>,
    dispatcher: Arc<DefaultHubDispatcher<H>>,
    options: CloudflareHubOptions,
    /// Ephemeral set of active client-to-server upload stream IDs per connection (`conn_id -> set`),
    /// never held across `.await`.
    active_upload_streams: Mutex<HashMap<String, HashSet<String>>>,
    /// Ephemeral per-connection HTTP metadata retained while awake (falls back to snapshot claims
    /// after hibernation).
    http_features: Mutex<HashMap<String, HttpContextFeature>>,
    /// Cold-start orphan reconciliation report captured in `new()`.
    cold_start_reconcile: OrphanReconcileReport,
}

impl<H: Hub> SignalRHubDoCore<H> {
    /// Constructs a single-shard [`SignalRHubDoCore`], initializes SQLite tables, configures
    /// zero-wake edge JSON ping auto-response (`{"type":6}\x1e`), and reconciles any orphaned
    /// SQLite rows against `state.get_websockets()`.
    pub fn new(
        state: Arc<dyn DoState>,
        descriptor: Arc<HubDescriptor>,
        activator: Arc<dyn HubActivator<H>>,
        services: Arc<ServiceProvider>,
        options: CloudflareHubOptions,
    ) -> Result<Self, CloudflareError> {
        Self::build(state, descriptor, activator, services, options, None)
    }

    /// Constructs a multi-shard [`SignalRHubDoCore`] backed by `SignalRCoordinatorDO` via
    /// `shard_client`.
    pub fn with_multi_shard(
        state: Arc<dyn DoState>,
        descriptor: Arc<HubDescriptor>,
        activator: Arc<dyn HubActivator<H>>,
        services: Arc<ServiceProvider>,
        options: CloudflareHubOptions,
        shard_client: Arc<dyn DoShardClient>,
    ) -> Result<Self, CloudflareError> {
        Self::build(
            state,
            descriptor,
            activator,
            services,
            options,
            Some(shard_client),
        )
    }

    /// Convenience constructor for hubs implementing [`Default`].
    pub fn with_default_activator(
        state: Arc<dyn DoState>,
        descriptor: Arc<HubDescriptor>,
        options: CloudflareHubOptions,
        shard_client: Option<Arc<dyn DoShardClient>>,
    ) -> Result<Self, CloudflareError>
    where
        H: Default,
    {
        Self::build(
            state,
            descriptor,
            Arc::new(DefaultHubActivator::<H>::default()),
            Arc::new(ServiceProvider::new()),
            options,
            shard_client,
        )
    }

    fn build(
        state: Arc<dyn DoState>,
        descriptor: Arc<HubDescriptor>,
        activator: Arc<dyn HubActivator<H>>,
        services: Arc<ServiceProvider>,
        options: CloudflareHubOptions,
        shard_client: Option<Arc<dyn DoShardClient>>,
    ) -> Result<Self, CloudflareError> {
        let store = SqliteHubStore::new(state.sql())?;

        // Configure zero-wake edge JSON ping auto-response (0 DO wake / 0 GB-s idle).
        state.set_websocket_auto_response(JSON_PING_PAYLOAD, JSON_PING_PAYLOAD)?;

        // Reconcile any orphaned SQLite rows against currently live hibernated sockets.
        let live_ids = collect_live_connection_ids(state.as_ref());
        let cold_start_reconcile = store.reconcile_orphans(&live_ids)?;

        let alarms = MultiplexedAlarmScheduler::new(state.clone(), store.clone());
        let local_lifetime = Arc::new(
            DoLocalLifetimeManager::new(state.clone(), store.clone())
                .with_spill_threshold(options.attachment_spill_threshold_bytes),
        );

        let (multi_shard_lifetime, lifetime): (
            Option<Arc<MultiShardCloudflareLifetimeManager>>,
            Arc<dyn HubLifetimeManager>,
        ) = match shard_client {
            Some(client) => {
                let ms = Arc::new(
                    MultiShardCloudflareLifetimeManager::new(local_lifetime.clone(), client)
                        .with_result_ttl_ms(options.client_result_timeout_ms),
                );
                let dyn_lm: Arc<dyn HubLifetimeManager> = ms.clone();
                (Some(ms), dyn_lm)
            }
            None => {
                let dyn_lm: Arc<dyn HubLifetimeManager> = local_lifetime.clone();
                (None, dyn_lm)
            }
        };

        let dispatcher = Arc::new(DefaultHubDispatcher::new(
            descriptor,
            activator,
            lifetime.clone(),
            options.hub_options.clone(),
            services,
        ));

        Ok(Self {
            state,
            store,
            alarms,
            local_lifetime,
            multi_shard_lifetime,
            lifetime,
            dispatcher,
            options,
            active_upload_streams: Mutex::new(HashMap::new()),
            http_features: Mutex::new(HashMap::new()),
            cold_start_reconcile,
        })
    }

    /// Returns the underlying [`DoState`].
    pub fn state(&self) -> &Arc<dyn DoState> {
        &self.state
    }

    /// Returns the underlying [`SqliteHubStore`].
    pub fn store(&self) -> &SqliteHubStore {
        &self.store
    }

    /// Returns the [`MultiplexedAlarmScheduler`].
    pub fn alarms(&self) -> &MultiplexedAlarmScheduler {
        &self.alarms
    }

    /// Returns the active [`HubLifetimeManager`] (single-shard or multi-shard).
    pub fn lifetime_manager(&self) -> &Arc<dyn HubLifetimeManager> {
        &self.lifetime
    }

    /// Returns the local single-shard [`DoLocalLifetimeManager`].
    pub fn local_lifetime_manager(&self) -> &Arc<DoLocalLifetimeManager> {
        &self.local_lifetime
    }

    /// Returns the [`OrphanReconcileReport`] produced during DO cold start.
    pub fn cold_start_reconcile_report(&self) -> &OrphanReconcileReport {
        &self.cold_start_reconcile
    }

    /// Accepts a hibernatable WebSocket with immutable `cid:` / `uid:` tags, persists the initial
    /// pre-handshake [`ConnectionSnapshot`], and schedules the SignalR handshake timeout alarm.
    pub async fn accept_websocket(
        &self,
        ws: Arc<dyn DoWebSocket>,
        meta: UpgradeMetadata,
    ) -> Result<(), CloudflareError> {
        let tags = build_immutable_tags(&meta.connection_id, meta.user_id.as_deref())?;
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        self.state.accept_websocket_with_tags(&ws, &tag_refs)?;
        self.initialize_accepted_websocket(ws, meta).await
    }

    /// Initializes snapshot attachment and handshake timeout alarm for a WebSocket that was
    /// already accepted into `state` (used on `wasm32` right after
    /// `WorkerDoState::accept_worker_websocket`).
    pub async fn initialize_accepted_websocket(
        &self,
        ws: Arc<dyn DoWebSocket>,
        meta: UpgradeMetadata,
    ) -> Result<(), CloudflareError> {
        let now_ms = self.state.now_epoch_ms();
        let mut snapshot = ConnectionSnapshot::new(meta.connection_id.clone(), now_ms);
        snapshot.user_id = meta.user_id.clone();
        let mut claims = meta.claims.clone();
        if let Some(ref at) = meta.auth_type {
            claims.push(("__auth_type".to_string(), at.clone()));
        }
        snapshot.claims = claims;

        save_connection_snapshot(
            ws.as_ref(),
            &self.store,
            &mut snapshot,
            self.options.attachment_spill_threshold_bytes,
        )?;

        // Cache HTTP context feature while awake (dropped before any `.await`).
        {
            self.http_features
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(
                    meta.connection_id.clone(),
                    HttpContextFeature {
                        path: meta.hub_path,
                        query: meta.query,
                        headers: meta.headers,
                        remote_addr: None,
                        scheme: Some("https".to_string()),
                    },
                );
        }

        // Schedule handshake timeout via multiplexed single DO alarm.
        if let Some(timeout) = self.options.hub_options.handshake_timeout {
            let deadline =
                now_ms.saturating_add(i64::try_from(timeout.as_millis()).unwrap_or(15_000));
            let timer_id = handshake_timer_id(&meta.connection_id);
            self.alarms
                .schedule_typed(
                    &timer_id,
                    TimerKind::HandshakeTimeout,
                    &meta.connection_id,
                    deadline,
                    Vec::new(),
                )
                .await?;
        }

        Ok(())
    }

    /// Handles an inbound WebSocket message from Cloudflare Hibernation (`websocket_message`).
    pub async fn websocket_message(
        &self,
        ws: Arc<dyn DoWebSocket>,
        frame: RawFrame,
    ) -> Result<(), CloudflareError> {
        // Zero-allocation MessagePack binary ping fast-path: reply `[0x02, 0x91, 0x06]`
        // immediately before touching attachments or SQLite!
        if matches!(&frame, RawFrame::Binary(bytes) if bytes.as_slice() == MSGPACK_PING_BYTES) {
            ws.send_bytes(MSGPACK_PING_BYTES)?;
            return Ok(());
        }

        let Some(mut snapshot) = load_connection_snapshot(ws.as_ref(), &self.store)? else {
            let _ = ws.close(Some(1008), Some("Missing connection snapshot"));
            return Ok(());
        };

        let was_handshaked = snapshot.handshake_completed;
        let now_ms = self.state.now_epoch_ms();
        let actions = step_connection(&mut snapshot, &self.options.hub_options, frame, now_ms)
            .map_err(CloudflareError::from)?;

        let just_completed_handshake = !was_handshaked && snapshot.handshake_completed;
        let conn_id = snapshot.connection_id.clone();

        // Build HubConnectionContext for dispatch from the rehydrated snapshot.
        let hub_conn = self.build_connection_context(&ws, &snapshot);

        // Execute pre-handshake / handshake frames first so client receives `{}\x1e` before
        // `OnConnectedAsync` greetings or any coalesced invocation replies!
        let mut deferred_actions = Vec::with_capacity(actions.len());
        let mut saw_persist = false;
        let mut closed = false;

        for action in actions {
            match action {
                ServerAction::SendFrame(out) => {
                    hub_conn
                        .sink()
                        .send_frame(out)
                        .await
                        .map_err(CloudflareError::from)?;
                }
                ServerAction::PersistSnapshot => {
                    saw_persist = true;
                }
                ServerAction::CloseConnection {
                    error,
                    send_close_frame,
                    ..
                } => {
                    if let Some(close_frame) = send_close_frame {
                        let _ = hub_conn.sink().send_frame(close_frame).await;
                    }
                    hub_conn.abort();
                    let (code, reason) = match error {
                        Some(ref e) => (1011, Some(e.as_str())),
                        None => (1000, None),
                    };
                    let _ = ws.close(Some(code), reason);
                    self.cleanup_closed_connection(&conn_id, &hub_conn, error.map(ServerError::Io))
                        .await;
                    closed = true;
                    break;
                }
                other => deferred_actions.push(other),
            }
        }

        if closed {
            return Ok(());
        }

        if just_completed_handshake || saw_persist {
            save_connection_snapshot(
                ws.as_ref(),
                &self.store,
                &mut snapshot,
                self.options.attachment_spill_threshold_bytes,
            )?;
        }

        if just_completed_handshake {
            let proto = snapshot.protocol.unwrap_or(HubProtocolKind::Json);
            self.local_lifetime.cache_protocol(&conn_id, proto);
            let _ = self
                .alarms
                .cancel_timer(&handshake_timer_id(&conn_id))
                .await;
            self.lifetime
                .on_connected(hub_conn.clone())
                .await
                .map_err(CloudflareError::from)?;
            if let Err(err) = self.dispatcher.on_connected(hub_conn.clone()).await {
                let _ = ws.close(Some(1011), Some(&err.to_string()));
                self.cleanup_closed_connection(&conn_id, &hub_conn, Some(err))
                    .await;
                return Ok(());
            }
            // Persist any `Context.Items` mutated during `OnConnectedAsync`.
            self.sync_items_to_snapshot(&ws, &hub_conn, &mut snapshot)?;
        }

        for action in deferred_actions {
            let translated = self.translate_upload_completion(&conn_id, action);
            match translated {
                ServerAction::InvokeHub {
                    invocation_id,
                    target,
                    arguments,
                    headers,
                    stream_ids,
                } => {
                    if !stream_ids.is_empty() {
                        // Track active upload stream IDs (never holding lock across `.await`).
                        {
                            let mut guard = self
                                .active_upload_streams
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            let entry = guard.entry(conn_id.clone()).or_default();
                            for sid in &stream_ids {
                                entry.insert(sid.clone());
                            }
                        }
                        // Client-to-server streaming invocations await subsequent `StreamItem`
                        // frames from future `websocket_message` calls, so drive them via
                        // `state.wait_until` without blocking the current WS message callback!
                        let dispatcher = self.dispatcher.clone();
                        let conn_clone = hub_conn.clone();
                        let action = ServerAction::InvokeHub {
                            invocation_id,
                            target,
                            arguments,
                            headers,
                            stream_ids,
                        };
                        self.state.wait_until(Box::pin(async move {
                            let _ = dispatcher.dispatch_action(conn_clone, action).await;
                        }));
                    } else {
                        let _ = self
                            .dispatcher
                            .dispatch_action(
                                hub_conn.clone(),
                                ServerAction::InvokeHub {
                                    invocation_id,
                                    target,
                                    arguments,
                                    headers,
                                    stream_ids,
                                },
                            )
                            .await;
                        self.sync_items_to_snapshot(&ws, &hub_conn, &mut snapshot)?;
                    }
                }
                ServerAction::StartServerStream {
                    invocation_id,
                    target,
                    arguments,
                    headers,
                    stream_ids,
                } => {
                    if !stream_ids.is_empty() {
                        let mut guard = self
                            .active_upload_streams
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        let entry = guard.entry(conn_id.clone()).or_default();
                        for sid in &stream_ids {
                            entry.insert(sid.clone());
                        }
                    }
                    let dispatcher = self.dispatcher.clone();
                    let conn_clone = hub_conn.clone();
                    let action = ServerAction::StartServerStream {
                        invocation_id,
                        target,
                        arguments,
                        headers,
                        stream_ids,
                    };
                    self.state.wait_until(Box::pin(async move {
                        let _ = dispatcher.dispatch_action(conn_clone, action).await;
                    }));
                }
                ServerAction::PushClientStreamItem { stream_id, item } => {
                    if self.options.durable_upload_streams {
                        if let Ok(bytes) = encode_payload_for_sql(&item) {
                            let _ = self
                                .store
                                .append_upload_stream_item(&conn_id, &stream_id, &bytes);
                        }
                    }
                    let _ = self
                        .dispatcher
                        .dispatch_action(
                            hub_conn.clone(),
                            ServerAction::PushClientStreamItem { stream_id, item },
                        )
                        .await;
                }
                ServerAction::CompleteClientStream { stream_id, error } => {
                    {
                        let mut guard = self
                            .active_upload_streams
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if let Some(set) = guard.get_mut(&conn_id) {
                            set.remove(&stream_id);
                        }
                    }
                    if self.options.durable_upload_streams {
                        let _ = self.store.take_upload_stream_items(&conn_id, &stream_id);
                    }
                    let _ = self
                        .dispatcher
                        .dispatch_action(
                            hub_conn.clone(),
                            ServerAction::CompleteClientStream { stream_id, error },
                        )
                        .await;
                }
                other => {
                    let _ = self
                        .dispatcher
                        .dispatch_action(hub_conn.clone(), other)
                        .await;
                }
            }
        }

        Ok(())
    }

    /// Handles a WebSocket close event from Cloudflare Hibernation (`websocket_close`).
    pub async fn websocket_close(
        &self,
        ws: Arc<dyn DoWebSocket>,
        code: u16,
        reason: &str,
        was_clean: bool,
    ) -> Result<(), CloudflareError> {
        let maybe_snapshot = load_connection_snapshot(ws.as_ref(), &self.store)?;
        let conn_id = maybe_snapshot
            .as_ref()
            .map(|s| s.connection_id.clone())
            .or_else(|| {
                let tags = self.state.get_tags(&ws);
                connection_id_from_tags(&tags).map(ToString::to_string)
            })
            .unwrap_or_else(|| ws.socket_id());

        let snapshot = maybe_snapshot
            .unwrap_or_else(|| ConnectionSnapshot::new(conn_id.clone(), self.state.now_epoch_ms()));
        let hub_conn = self.build_connection_context(&ws, &snapshot);
        let err = if was_clean || code == 1000 {
            None
        } else {
            Some(ServerError::Io(format!(
                "WebSocket closed abnormally (code={code}, reason={reason})"
            )))
        };
        self.cleanup_closed_connection(&conn_id, &hub_conn, err)
            .await;
        Ok(())
    }

    /// Handles a WebSocket error event from Cloudflare Hibernation (`websocket_error`).
    pub async fn websocket_error(
        &self,
        ws: Arc<dyn DoWebSocket>,
        error: &str,
    ) -> Result<(), CloudflareError> {
        let maybe_snapshot = load_connection_snapshot(ws.as_ref(), &self.store)?;
        let conn_id = maybe_snapshot
            .as_ref()
            .map(|s| s.connection_id.clone())
            .unwrap_or_else(|| ws.socket_id());
        let snapshot = maybe_snapshot
            .unwrap_or_else(|| ConnectionSnapshot::new(conn_id.clone(), self.state.now_epoch_ms()));
        let hub_conn = self.build_connection_context(&ws, &snapshot);
        self.cleanup_closed_connection(
            &conn_id,
            &hub_conn,
            Some(ServerError::Io(error.to_string())),
        )
        .await;
        Ok(())
    }

    /// Handles the Durable Object's single multiplexed `alarm()` callback.
    pub async fn alarm(&self) -> Result<usize, CloudflareError> {
        let now_ms = self.state.now_epoch_ms();
        let due = self.alarms.take_due_timers(now_ms).await?;
        let count = due.len();

        for timer in due {
            match timer.kind {
                TimerKind::HandshakeTimeout => {
                    if let Some(ws) = self.local_lifetime.find_socket(&timer.connection_id) {
                        let completed = load_connection_snapshot(ws.as_ref(), &self.store)
                            .ok()
                            .flatten()
                            .is_some_and(|s| s.handshake_completed);
                        if !completed {
                            let _ = ws.close(Some(1008), Some("Handshake timed out."));
                            let snapshot =
                                ConnectionSnapshot::new(timer.connection_id.clone(), now_ms);
                            let hub_conn = self.build_connection_context(&ws, &snapshot);
                            self.cleanup_closed_connection(
                                &timer.connection_id,
                                &hub_conn,
                                Some(ServerError::HandshakeTimeout),
                            )
                            .await;
                        }
                    }
                }
                TimerKind::ClientResultTimeout => {
                    self.local_lifetime
                        .client_results()
                        .abort_connection(&timer.connection_id);
                }
                TimerKind::OrphanSweep => {
                    let live_ids = collect_live_connection_ids(self.state.as_ref());
                    let _ = self.store.reconcile_orphans(&live_ids);
                    if let Some(interval) = self.options.orphan_sweep_interval_ms {
                        let _ = self
                            .alarms
                            .schedule_typed(
                                "orphan-sweep",
                                TimerKind::OrphanSweep,
                                "",
                                now_ms.saturating_add(interval.max(1_000)),
                                Vec::new(),
                            )
                            .await;
                    }
                }
                TimerKind::Custom(_) => {}
            }
        }

        Ok(count)
    }

    /// Handles an internal `/__dispatch` [`HubControlCommand`] from an external
    /// [`crate::CloudflareHubContext`] or a peer Durable Object shard.
    pub async fn handle_internal_dispatch(
        &self,
        command: HubControlCommand,
    ) -> Result<HubControlResponse, CloudflareError> {
        if let Some(ref ms) = self.multi_shard_lifetime {
            return ms.handle_internal_dispatch(command).await;
        }
        // Single-shard mode: execute directly on `DoLocalLifetimeManager`.
        match command {
            HubControlCommand::SendAll { method, args } => {
                let _ = self.local_lifetime.send_all(&method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendAllExcept {
                method,
                args,
                excluded,
            } => {
                let _ = self
                    .local_lifetime
                    .send_all_except(&method, &args, &excluded)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendConnection {
                conn_id,
                method,
                args,
            } => {
                let _ = self
                    .local_lifetime
                    .send_connection(&conn_id, &method, &args)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendConnections {
                conn_ids,
                method,
                args,
            } => {
                let _ = self
                    .local_lifetime
                    .send_connections(&conn_ids, &method, &args)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendGroup {
                group,
                method,
                args,
            } => {
                let _ = self.local_lifetime.send_group(&group, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendGroupExcept {
                group,
                method,
                args,
                excluded,
            } => {
                let _ = self
                    .local_lifetime
                    .send_group_except(&group, &method, &args, &excluded)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendGroups {
                groups,
                method,
                args,
            } => {
                let _ = self
                    .local_lifetime
                    .send_groups(&groups, &method, &args)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendUser {
                user_id,
                method,
                args,
            } => {
                let _ = self
                    .local_lifetime
                    .send_user(&user_id, &method, &args)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendUsers {
                user_ids,
                method,
                args,
            } => {
                let _ = self
                    .local_lifetime
                    .send_users(&user_ids, &method, &args)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::AddToGroup { conn_id, group } => {
                let Some(t) = self.local_lifetime.add_local_to_group(&conn_id, &group)? else {
                    return Ok(HubControlResponse::ConnectionNotFound);
                };
                Ok(HubControlResponse::GroupUpdated {
                    became_non_empty: t.became_non_empty,
                    became_empty: t.became_empty,
                })
            }
            HubControlCommand::RemoveFromGroup { conn_id, group } => {
                let Some(t) = self
                    .local_lifetime
                    .remove_local_from_group(&conn_id, &group)?
                else {
                    return Ok(HubControlResponse::ConnectionNotFound);
                };
                Ok(HubControlResponse::GroupUpdated {
                    became_non_empty: t.became_non_empty,
                    became_empty: t.became_empty,
                })
            }
            HubControlCommand::InvokeConnection {
                conn_id,
                invocation_id,
                method,
                args,
                ..
            } => {
                if self.local_lifetime.send_local_client_invocation(
                    &conn_id,
                    &invocation_id,
                    &method,
                    &args,
                )? {
                    Ok(HubControlResponse::Delivered)
                } else {
                    Ok(HubControlResponse::ConnectionNotFound)
                }
            }
            HubControlCommand::DeliverClientResult {
                conn_id,
                invocation_id,
                outcome,
            } => {
                let owned = outcome.into_owned()?;
                match self.local_lifetime.client_results().try_complete_result(
                    &conn_id,
                    &invocation_id,
                    owned,
                ) {
                    Ok(()) => Ok(HubControlResponse::Ok),
                    Err(e) => Ok(HubControlResponse::Error {
                        message: e.to_string(),
                    }),
                }
            }
            HubControlCommand::AbortClientResults { conn_id } => {
                self.local_lifetime
                    .client_results()
                    .abort_connection(&conn_id);
                Ok(HubControlResponse::Ok)
            }
        }
    }

    fn translate_upload_completion(&self, conn_id: &str, action: ServerAction) -> ServerAction {
        if let ServerAction::ResolveClientResult {
            invocation_id,
            outcome,
        } = action
        {
            let is_upload = {
                let guard = self
                    .active_upload_streams
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                guard
                    .get(conn_id)
                    .is_some_and(|set| set.contains(&invocation_id))
            };
            if is_upload {
                let error = match outcome {
                    dxn_signalr_protocol::OwnedCompletionOutcome::Error(e) => Some(e),
                    _ => None,
                };
                return ServerAction::CompleteClientStream {
                    stream_id: invocation_id,
                    error,
                };
            }
            ServerAction::ResolveClientResult {
                invocation_id,
                outcome,
            }
        } else {
            action
        }
    }

    fn build_connection_context(
        &self,
        ws: &Arc<dyn DoWebSocket>,
        snapshot: &ConnectionSnapshot,
    ) -> Arc<HubConnectionContext> {
        let sink = Arc::new(WsFrameSink::new(ws.clone()));
        let conn = Arc::new(HubConnectionContext::new(
            snapshot.connection_id.clone(),
            sink,
            self.options.hub_options.to_connection_options(),
        ));
        if let Some(proto_kind) = snapshot.protocol {
            let protocol: Arc<dyn HubProtocol> = match proto_kind {
                HubProtocolKind::Json => Arc::new(JsonHubProtocol::new()),
                #[cfg(feature = "messagepack")]
                HubProtocolKind::MessagePack => Arc::new(MessagePackHubProtocol::new()),
                #[cfg(not(feature = "messagepack"))]
                #[allow(unreachable_patterns)]
                _ => Arc::new(JsonHubProtocol::new()),
            };
            conn.set_protocol(protocol);
        }
        conn.set_user_identifier(snapshot.user_id.clone());

        // Rebuild ClaimsPrincipal from snapshot.
        let mut auth_type: Option<String> = None;
        let mut claims = Vec::with_capacity(snapshot.claims.len() + 1);
        for (k, v) in &snapshot.claims {
            if k == "__auth_type" {
                auth_type = Some(v.clone());
            } else {
                claims.push(Claim::new(k.clone(), v.clone()));
            }
        }
        if let Some(ref uid) = snapshot.user_id {
            if !claims.iter().any(|c| c.claim_type == CLAIM_NAME_IDENTIFIER) {
                claims.push(Claim::new(CLAIM_NAME_IDENTIFIER, uid.clone()));
            }
            if !claims.iter().any(|c| c.claim_type == CLAIM_NAME) {
                claims.push(Claim::new(CLAIM_NAME, uid.clone()));
            }
            conn.set_user(ClaimsPrincipal::authenticated(
                auth_type.unwrap_or_else(|| "Bearer".to_string()),
                claims,
            ));
        }

        for (k, v) in &snapshot.items {
            conn.set_item(k.clone(), v.clone());
        }

        if let Some(http) = self
            .http_features
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&snapshot.connection_id)
            .cloned()
        {
            conn.features().set(http);
        }

        conn
    }

    fn sync_items_to_snapshot(
        &self,
        ws: &Arc<dyn DoWebSocket>,
        hub_conn: &HubConnectionContext,
        snapshot: &mut ConnectionSnapshot,
    ) -> Result<(), CloudflareError> {
        let latest = hub_conn.items_snapshot();
        if latest != snapshot.items {
            snapshot.items = latest;
            save_connection_snapshot(
                ws.as_ref(),
                &self.store,
                snapshot,
                self.options.attachment_spill_threshold_bytes,
            )?;
        }
        Ok(())
    }

    async fn cleanup_closed_connection(
        &self,
        conn_id: &str,
        hub_conn: &Arc<HubConnectionContext>,
        error: Option<ServerError>,
    ) {
        {
            self.active_upload_streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(conn_id);
        }
        {
            self.http_features
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(conn_id);
        }
        let _ = self.alarms.cancel_for_connection(conn_id).await;
        let _ = self
            .dispatcher
            .on_disconnected(hub_conn.clone(), error)
            .await;
        let _ = self.lifetime.on_disconnected(hub_conn.clone()).await;
    }
}

fn handshake_timer_id(conn_id: &str) -> String {
    format!("handshake:{conn_id}")
}

fn collect_live_connection_ids(state: &dyn DoState) -> HashSet<String> {
    let mut ids = HashSet::new();
    for ws in state.get_websockets() {
        let tags = state.get_tags(&ws);
        if let Some(cid) = connection_id_from_tags(&tags) {
            ids.insert(cid.to_string());
        } else {
            let sid = ws.socket_id();
            if !sid.is_empty() {
                ids.insert(sid);
            }
        }
    }
    ids
}

fn encode_payload_for_sql(payload: &OwnedPayload) -> Result<Vec<u8>, CloudflareError> {
    match payload {
        OwnedPayload::Json(raw) => Ok(raw.get().as_bytes().to_vec()),
        OwnedPayload::JsonMember { .. } => {
            let val: serde_json::Value = payload
                .decode()
                .map_err(|e| CloudflareError::Serialization(e.to_string()))?;
            Ok(serde_json::to_vec(&val)?)
        }
        #[cfg(feature = "messagepack")]
        OwnedPayload::MessagePack(bytes) => Ok(bytes.clone()),
        #[cfg(not(feature = "messagepack"))]
        #[allow(unreachable_patterns)]
        _ => Err(CloudflareError::Serialization(
            "MessagePack feature is not enabled in dxn-signalr-cloudflare".to_string(),
        )),
    }
}

/// Ensures `connection_tag` stays linked for downstream DO callers.
const _: fn() = || {
    let _ = connection_tag as fn(&str) -> String;
};
