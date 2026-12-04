//! Single-DO-Alarm multiplexer backed by SQLite `signalr_timers`.
//!
//! Cloudflare Durable Objects expose exactly one alarm slot per object instance. This module
//! multiplexes handshake timeouts (15s), client-result timeouts, orphan-reconciliation sweeps,
//! and custom timers through `signalr_timers`, always scheduling the DO alarm for
//! `MIN(fire_at_ms)`.

use std::sync::Arc;

use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{ServerError, TimerScheduler};

use crate::{
    error::CloudflareError,
    platform::{DoState, SqlValue},
    sqlite_store::SqliteHubStore,
};

/// Logical category of a multiplexed Durable Object timer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimerKind {
    /// Initial SignalR handshake timeout (`HubOptions::handshake_timeout`, default 15s).
    HandshakeTimeout,
    /// Server-to-client `InvokeAsync` result timeout.
    ClientResultTimeout,
    /// Periodic orphan reconciliation sweep against `state.get_websockets()`.
    OrphanSweep,
    /// Application or custom timer.
    Custom(String),
}

impl TimerKind {
    /// Encodes the timer kind for SQLite storage.
    pub fn as_str(&self) -> &str {
        match self {
            TimerKind::HandshakeTimeout => "handshake_timeout",
            TimerKind::ClientResultTimeout => "client_result_timeout",
            TimerKind::OrphanSweep => "orphan_sweep",
            TimerKind::Custom(s) => s.as_str(),
        }
    }

    /// Parses a timer kind from SQLite storage.
    pub fn parse(raw: &str) -> Self {
        match raw {
            "handshake_timeout" => TimerKind::HandshakeTimeout,
            "client_result_timeout" => TimerKind::ClientResultTimeout,
            "orphan_sweep" => TimerKind::OrphanSweep,
            other => TimerKind::Custom(other.to_string()),
        }
    }
}

/// A single timer entry stored in `signalr_timers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledTimer {
    /// Unique timer identifier.
    pub timer_id: String,
    /// Logical timer category.
    pub kind: TimerKind,
    /// Associated SignalR connection ID (empty string for shard-wide timers like `OrphanSweep`).
    pub connection_id: String,
    /// Absolute Unix epoch millisecond deadline.
    pub fire_at_ms: i64,
    /// Optional opaque payload bytes.
    pub payload: Vec<u8>,
}

/// Multiplexes arbitrary timers onto a Durable Object's single alarm slot via SQLite
/// `signalr_timers`.
#[derive(Clone)]
pub struct MultiplexedAlarmScheduler {
    state: Arc<dyn DoState>,
    store: SqliteHubStore,
}

impl MultiplexedAlarmScheduler {
    /// Creates a new [`MultiplexedAlarmScheduler`] backed by `state` and `store`.
    pub fn new(state: Arc<dyn DoState>, store: SqliteHubStore) -> Self {
        Self { state, store }
    }

    /// Schedules or replaces a typed timer and updates the DO alarm to `MIN(fire_at_ms)`.
    pub async fn schedule_typed(
        &self,
        timer_id: &str,
        kind: TimerKind,
        connection_id: &str,
        fire_at_ms: i64,
        payload: Vec<u8>,
    ) -> Result<(), CloudflareError> {
        self.store.sql().exec(
            "INSERT OR REPLACE INTO signalr_timers \
             (timer_id, kind, connection_id, fire_at_ms, payload) VALUES (?, ?, ?, ?, ?)",
            &[
                SqlValue::from(timer_id),
                SqlValue::from(kind.as_str()),
                SqlValue::from(connection_id),
                SqlValue::Integer(fire_at_ms),
                SqlValue::Blob(payload),
            ],
        )?;
        self.sync_next_alarm().await
    }

    /// Cancels `timer_id` and updates or deletes the DO alarm accordingly.
    pub async fn cancel_timer(&self, timer_id: &str) -> Result<(), CloudflareError> {
        self.store.sql().exec(
            "DELETE FROM signalr_timers WHERE timer_id = ?",
            &[SqlValue::from(timer_id)],
        )?;
        self.sync_next_alarm().await
    }

    /// Cancels all timers associated with `connection_id` and resyncs the DO alarm.
    pub async fn cancel_for_connection(&self, connection_id: &str) -> Result<(), CloudflareError> {
        self.store.sql().exec(
            "DELETE FROM signalr_timers WHERE connection_id = ?",
            &[SqlValue::from(connection_id)],
        )?;
        self.sync_next_alarm().await
    }

    /// Atomically fetches and deletes all timers with `fire_at_ms <= now_ms`, then reschedules
    /// the single DO alarm for the next remaining `MIN(fire_at_ms)` (or deletes the alarm if none
    /// remain).
    pub async fn take_due_timers(
        &self,
        now_ms: i64,
    ) -> Result<Vec<ScheduledTimer>, CloudflareError> {
        let rows = self.store.sql().exec(
            "SELECT timer_id, kind, connection_id, fire_at_ms, payload \
             FROM signalr_timers WHERE fire_at_ms <= ? ORDER BY fire_at_ms ASC",
            &[SqlValue::Integer(now_ms)],
        )?;
        let mut due = Vec::with_capacity(rows.len());
        for row in rows {
            if let (Some(timer_id), Some(kind), Some(conn_id), Some(fire_at_ms)) = (
                row.first().and_then(SqlValue::as_text),
                row.get(1).and_then(SqlValue::as_text),
                row.get(2).and_then(SqlValue::as_text),
                row.get(3).and_then(SqlValue::as_i64),
            ) {
                let payload = row
                    .get(4)
                    .and_then(SqlValue::as_blob)
                    .map(|b| b.to_vec())
                    .unwrap_or_default();
                due.push(ScheduledTimer {
                    timer_id: timer_id.to_string(),
                    kind: TimerKind::parse(kind),
                    connection_id: conn_id.to_string(),
                    fire_at_ms,
                    payload,
                });
            }
        }
        if !due.is_empty() {
            self.store.sql().exec(
                "DELETE FROM signalr_timers WHERE fire_at_ms <= ?",
                &[SqlValue::Integer(now_ms)],
            )?;
        }
        self.sync_next_alarm().await?;
        Ok(due)
    }

    /// Returns the earliest `fire_at_ms` currently pending in `signalr_timers`, if any.
    pub fn next_deadline_ms(&self) -> Result<Option<i64>, CloudflareError> {
        let rows = self
            .store
            .sql()
            .exec("SELECT MIN(fire_at_ms) FROM signalr_timers", &[])?;
        Ok(rows
            .first()
            .and_then(|r| r.first())
            .and_then(SqlValue::as_i64))
    }

    /// Recomputes `MIN(fire_at_ms)` from `signalr_timers` and updates or clears the DO alarm.
    pub async fn sync_next_alarm(&self) -> Result<(), CloudflareError> {
        match self.next_deadline_ms()? {
            Some(min_ts) => self.state.set_alarm(min_ts).await,
            None => self.state.delete_alarm().await,
        }
    }
}

impl TimerScheduler for MultiplexedAlarmScheduler {
    fn schedule<'a>(
        &'a self,
        timer_id: &'a str,
        fire_at_ms: i64,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.schedule_typed(
                timer_id,
                TimerKind::Custom("generic".to_string()),
                "",
                fire_at_ms,
                payload,
            )
            .await
            .map_err(ServerError::from)
        })
    }

    fn cancel<'a>(&'a self, timer_id: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move { self.cancel_timer(timer_id).await.map_err(ServerError::from) })
    }
}
