//! Example 03: Cost-Optimized Hibernating Presence & Multiplexed DO Alarms.
//!
//! Demonstrates:
//! - Zero-wake edge JSON ping auto-response (`{"type":6}\x1e`, configured by `SignalRHubDoCore`)
//!   so idle clients stay alive at 0 GB-s DO compute cost.
//! - Single multiplexed Durable Object Alarm (`signalr_timers`) coordinating SignalR handshake
//!   timeouts, periodic orphan reconciliation sweeps, AND custom idle presence sweeps.
//! - Cold-start orphan SQLite reconciliation against `state.get_websockets()`.

#![allow(clippy::arc_with_non_send_sync)]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoState, DoWebSocket,
    EdgeWorkerRouter, HubControlCommand, MultiplexedAlarmScheduler, SignalRHubDoCore,
    SingleShardRouter, SqlValue, SqliteHubStore, TimerKind, UpgradeMetadata, JSON_PING_PAYLOAD,
};
use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{
    DefaultHubActivator, EncodedArg, Hub, HubBuilder, HubDescriptor, HubLifetimeManager,
    HubMethodContext, HubOptions, RawFrame, ServerError, ServiceProvider,
};
use serde::{Deserialize, Serialize};
use worker::*;

const DEFAULT_SIGNING_SECRET: &str = "dxn-signalr-ex-03-local-dev-signing-secret-change-in-prod";
const PRESENCE_SHARD: &str = "presence-global";
const PRESENCE_SWEEP_TIMER_ID: &str = "presence-idle-sweep";
const PRESENCE_SWEEP_KIND: &str = "presence_sweep";

struct PresenceService {
    state: Arc<WorkerDoState>,
    store: SqliteHubStore,
    alarms: MultiplexedAlarmScheduler,
    cold_start_orphans: usize,
    cold_start_emptied_groups: usize,
}

impl PresenceService {
    fn init_table(&self) -> Result<()> {
        self.store
            .sql()
            .exec(
                "CREATE TABLE IF NOT EXISTS presence_members (\
                    connection_id TEXT PRIMARY KEY,\
                    display_name TEXT NOT NULL,\
                    status TEXT NOT NULL,\
                    last_seen_ms INTEGER NOT NULL\
                 ) WITHOUT ROWID",
                &[],
            )
            .map_err(worker::Error::from)?;
        Ok(())
    }

    fn upsert_member(&self, conn_id: &str, display_name: &str, status: &str) -> Result<()> {
        let now_ms = self.state.now_epoch_ms();
        self.store
            .sql()
            .exec(
                "INSERT OR REPLACE INTO presence_members \
                 (connection_id, display_name, status, last_seen_ms) VALUES (?, ?, ?, ?)",
                &[
                    SqlValue::from(conn_id),
                    SqlValue::from(display_name),
                    SqlValue::from(status),
                    SqlValue::Integer(now_ms),
                ],
            )
            .map_err(worker::Error::from)?;
        Ok(())
    }

    fn remove_member(&self, conn_id: &str) -> Result<()> {
        self.store
            .sql()
            .exec(
                "DELETE FROM presence_members WHERE connection_id = ?",
                &[SqlValue::from(conn_id)],
            )
            .map_err(worker::Error::from)?;
        Ok(())
    }

    fn list_members(&self) -> Result<Vec<PresenceMember>> {
        let rows = self
            .store
            .sql()
            .exec(
                "SELECT connection_id, display_name, status, last_seen_ms \
                 FROM presence_members ORDER BY display_name ASC",
                &[],
            )
            .map_err(worker::Error::from)?;
        let mut members = Vec::with_capacity(rows.len());
        for row in rows {
            if let (Some(cid), Some(name), Some(status), Some(last_seen_ms)) = (
                row.first().and_then(SqlValue::as_text),
                row.get(1).and_then(SqlValue::as_text),
                row.get(2).and_then(SqlValue::as_text),
                row.get(3).and_then(SqlValue::as_i64),
            ) {
                members.push(PresenceMember {
                    connection_id: cid.to_string(),
                    display_name: name.to_string(),
                    status: status.to_string(),
                    last_seen_ms,
                });
            }
        }
        Ok(members)
    }

    fn list_pending_timers(&self) -> Vec<PendingTimer> {
        let Ok(rows) = self.store.sql().exec(
            "SELECT timer_id, kind, fire_at_ms FROM signalr_timers ORDER BY fire_at_ms ASC",
            &[],
        ) else {
            return Vec::new();
        };
        let mut timers = Vec::with_capacity(rows.len());
        for row in rows {
            if let (Some(timer_id), Some(kind), Some(fire_at_ms)) = (
                row.first().and_then(SqlValue::as_text),
                row.get(1).and_then(SqlValue::as_text),
                row.get(2).and_then(SqlValue::as_i64),
            ) {
                timers.push(PendingTimer {
                    timer_id: timer_id.to_string(),
                    kind: kind.to_string(),
                    fire_at_ms,
                });
            }
        }
        timers
    }

    fn pending_timer_count(&self) -> usize {
        self.store
            .sql()
            .exec("SELECT COUNT(*) FROM signalr_timers", &[])
            .ok()
            .and_then(|rows| {
                rows.first()
                    .and_then(|r| r.first())
                    .and_then(SqlValue::as_i64)
            })
            .unwrap_or(0)
            .max(0) as usize
    }

    fn mark_idle_members(&self, idle_threshold_ms: i64) -> Result<usize> {
        let cutoff = self.state.now_epoch_ms().saturating_sub(idle_threshold_ms);
        let rows = self
            .store
            .sql()
            .exec(
                "SELECT connection_id FROM presence_members \
                 WHERE status = 'online' AND last_seen_ms <= ?",
                &[SqlValue::Integer(cutoff)],
            )
            .map_err(worker::Error::from)?;
        let count = rows.len();
        if count > 0 {
            self.store
                .sql()
                .exec(
                    "UPDATE presence_members SET status = 'idle' \
                     WHERE status = 'online' AND last_seen_ms <= ?",
                    &[SqlValue::Integer(cutoff)],
                )
                .map_err(worker::Error::from)?;
        }
        Ok(count)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PresenceMember {
    connection_id: String,
    display_name: String,
    status: String,
    last_seen_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingTimer {
    timer_id: String,
    kind: String,
    fire_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HibernationReport {
    live_websockets: usize,
    pending_multiplexed_timers: usize,
    cold_start_orphans_cleaned: usize,
    cold_start_emptied_groups: usize,
    edge_json_ping_auto_response: String,
    roster: Vec<PresenceMember>,
    timers: Vec<PendingTimer>,
}

#[derive(Default)]
struct PresenceHub;

impl Hub for PresenceHub {
    fn on_disconnected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
        _error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some(svc) = ctx.services.get::<PresenceService>() {
                let _ = svc.remove_member(ctx.context.connection_id());
            }
            Ok(())
        })
    }
}

fn build_presence_descriptor() -> Arc<HubDescriptor> {
    Arc::new(
        HubBuilder::new("PresenceHub")
            .method("CheckIn", |ctx, args, _| {
                Box::pin(async move {
                    let display_name: String = args[0].decode()?;
                    let status: String = args
                        .get(1)
                        .and_then(|a| a.decode::<String>().ok())
                        .unwrap_or_else(|| "online".to_string());
                    let cid = ctx.context.connection_id().to_string();

                    if let Some(svc) = ctx.services.get::<PresenceService>() {
                        svc.upsert_member(&cid, &display_name, &status)
                            .map_err(|e| ServerError::Internal(e.to_string()))?;
                    }

                    ctx.clients
                        .all()
                        .send_core(
                            "PresenceUpdated",
                            &[
                                EncodedArg::from(display_name),
                                EncodedArg::from(status),
                                EncodedArg::from(cid),
                            ],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register CheckIn")
            .method("SchedulePresenceSweep", |ctx, args, _| {
                Box::pin(async move {
                    let delay_ms: i64 = args[0].decode()?;
                    let idle_threshold_ms: i64 = args
                        .get(1)
                        .and_then(|a| a.decode::<i64>().ok())
                        .unwrap_or(500);
                    if let Some(svc) = ctx.services.get::<PresenceService>() {
                        let fire_at = svc
                            .state
                            .now_epoch_ms()
                            .saturating_add(delay_ms.clamp(250, 60_000));
                        let payload = idle_threshold_ms.to_le_bytes().to_vec();
                        svc.alarms
                            .schedule_typed(
                                PRESENCE_SWEEP_TIMER_ID,
                                TimerKind::Custom(PRESENCE_SWEEP_KIND.to_string()),
                                "",
                                fire_at,
                                payload,
                            )
                            .await
                            .map_err(ServerError::from)?;
                        Ok(Some(EncodedArg::from(fire_at)))
                    } else {
                        Err(ServerError::Internal("PresenceService unavailable".into()))
                    }
                })
            })
            .expect("register SchedulePresenceSweep")
            .method("GetHibernationReport", |ctx, _args, _| {
                Box::pin(async move {
                    let svc = ctx.services.get::<PresenceService>().ok_or_else(|| {
                        ServerError::Internal("PresenceService unavailable".into())
                    })?;
                    let roster = svc
                        .list_members()
                        .map_err(|e| ServerError::Internal(e.to_string()))?;
                    let report = HibernationReport {
                        live_websockets: svc.state.get_websockets().len(),
                        pending_multiplexed_timers: svc.pending_timer_count(),
                        cold_start_orphans_cleaned: svc.cold_start_orphans,
                        cold_start_emptied_groups: svc.cold_start_emptied_groups,
                        edge_json_ping_auto_response: JSON_PING_PAYLOAD.to_string(),
                        roster,
                        timers: svc.list_pending_timers(),
                    };
                    Ok(Some(EncodedArg::from_serialize(&report)?))
                })
            })
            .expect("register GetHibernationReport")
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
pub async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.url()?.path().to_string();

    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden", 403);
    }

    if req.method() == Method::Get && (path == "/" || path == "/api/info") {
        return Response::from_json(&serde_json::json!({
            "example": "03-hibernating-presence-alarms",
            "status": "ready",
            "shard": PRESENCE_SHARD,
            "hub": "/hubs/presence",
            "health": "/health"
        }));
    }

    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    if !path.starts_with("/hubs/presence") {
        return Response::error("Not Found", 404);
    }

    let signer = ConnectionTokenSigner::new(signing_secret(&env)).map_err(worker::Error::from)?;
    let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new(PRESENCE_SHARD)))
        .with_cors(CorsConfig::default());

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

#[durable_object]
pub struct PresenceHubDO {
    worker_state: Arc<WorkerDoState>,
    presence: Arc<PresenceService>,
    core: SignalRHubDoCore<PresenceHub>,
}

impl DurableObject for PresenceHubDO {
    fn new(state: State, _env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let store = SqliteHubStore::new(worker_state.sql()).expect("init SqliteHubStore");

        // Reconcile any stale presence_members rows against live hibernated WebSockets on cold start.
        let live_cids: Vec<String> = worker_state
            .get_websockets()
            .into_iter()
            .filter_map(|ws| {
                worker_state
                    .get_tags(&ws)
                    .into_iter()
                    .find_map(|t| t.strip_prefix("cid:").map(ToString::to_string))
            })
            .collect();

        let options = CloudflareHubOptions {
            hub_options: HubOptions {
                handshake_timeout: Some(Duration::from_secs(5)),
                ..Default::default()
            },
            orphan_sweep_interval_ms: Some(30_000),
            ..Default::default()
        };

        let services = Arc::new(ServiceProvider::new());
        let core = SignalRHubDoCore::new(
            worker_state.clone(),
            build_presence_descriptor(),
            Arc::new(DefaultHubActivator::<PresenceHub>::default()),
            services.clone(),
            options,
        )
        .expect("initialize PresenceHubDO core");

        let reconcile = core.cold_start_reconcile_report();
        let presence = Arc::new(PresenceService {
            state: worker_state.clone(),
            store: store.clone(),
            alarms: core.alarms().clone(),
            cold_start_orphans: reconcile.orphaned_connection_ids.len(),
            cold_start_emptied_groups: reconcile.emptied_groups.len(),
        });
        presence.init_table().expect("init presence_members table");

        // Clean any orphaned presence rows that no longer match a live WebSocket.
        if let Ok(existing) = presence.list_members() {
            for member in existing {
                if !live_cids.iter().any(|cid| cid == &member.connection_id) {
                    let _ = presence.remove_member(&member.connection_id);
                }
            }
        }

        services.register_arc(presence.clone());

        Self {
            worker_state,
            presence,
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
        // Inspect any due custom `presence_sweep` timers before `SignalRHubDoCore::alarm()`
        // drains all due rows from `signalr_timers` and reschedules the next earliest alarm.
        let now_ms = self.worker_state.now_epoch_ms();
        let due_sweeps = self
            .presence
            .store
            .sql()
            .exec(
                "SELECT payload FROM signalr_timers WHERE kind = ? AND fire_at_ms <= ?",
                &[
                    SqlValue::from(PRESENCE_SWEEP_KIND),
                    SqlValue::Integer(now_ms),
                ],
            )
            .map_err(worker::Error::from)?;

        self.core.alarm().await.map_err(worker::Error::from)?;

        for row in due_sweeps {
            let threshold_ms = row
                .first()
                .and_then(SqlValue::as_blob)
                .and_then(|b| b.try_into().ok().map(i64::from_le_bytes))
                .unwrap_or(500);
            let marked_idle = self.presence.mark_idle_members(threshold_ms)?;
            let roster = self.presence.list_members()?;
            let _ = self
                .core
                .local_lifetime_manager()
                .send_all(
                    "PresenceSweepCompleted",
                    &[
                        EncodedArg::from(marked_idle as i64),
                        EncodedArg::from(roster.len() as i64),
                    ],
                )
                .await;
        }

        Response::ok("ok")
    }
}
