//! Pure Sans-I/O SignalR server connection state machine and runtime-agnostic adapter traits.
//!
//! This module is strictly panic-free (`unwrap`, `expect`, `panic`, and indexing are denied in
//! non-test builds) and has zero runtime dependencies. Native Tokio keeps [`ConnectionSnapshot`]
//! in memory; Cloudflare Durable Objects persist it in `ws.serialize_attachment()`.

#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing
    )
)]

use std::collections::BTreeMap;

use dxn_signalr_protocol::{
    BoxFuture, HubProtocolKind, MaybeSendSync, OwnedCompletionOutcome, OwnedPayload,
};
use serde::{Deserialize, Serialize};

use crate::{error::ServerError, options::HubOptions};

/// Pure Sans-I/O protocol state snapshot (synchronous, deterministic, serializable).
///
/// Tokio keeps `ConnectionSnapshot` in RAM; Cloudflare Durable Objects persist it via
/// `ws.serialize_attachment()`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ConnectionSnapshot {
    /// Serialization schema version for forward-compatible hibernation recovery.
    pub schema_version: u8,
    /// Unique SignalR connection identifier.
    pub connection_id: String,
    /// Negotiated hub protocol once the handshake succeeds.
    pub protocol: Option<HubProtocolKind>,
    /// Negotiated hub protocol version (`1` or `2`).
    pub protocol_version: u8,
    /// Whether the initial SignalR handshake has completed.
    pub handshake_completed: bool,
    /// Resolved user identifier (`UserIdProvider`).
    pub user_id: Option<String>,
    /// Flattened `(claim_type, claim_value)` pairs associated with the connection user.
    pub claims: Vec<(String, String)>,
    /// Per-connection JSON key-value items (`HubCallerContext::items`).
    pub items: BTreeMap<String, serde_json::Value>,
    /// Whether large connection items have been spilled to durable SQLite storage.
    pub items_spilled_to_sql: bool,
    /// Epoch timestamp in milliseconds when the connection was established.
    pub connected_at_ms: i64,
    /// Epoch timestamp in milliseconds of the last received client activity.
    pub last_activity_ms: i64,
}

impl ConnectionSnapshot {
    /// Current schema version for serialized snapshots.
    pub const CURRENT_SCHEMA_VERSION: u8 = 1;

    /// Creates a fresh pre-handshake snapshot for `connection_id`.
    pub fn new(connection_id: impl Into<String>, connected_at_ms: i64) -> Self {
        Self {
            schema_version: Self::CURRENT_SCHEMA_VERSION,
            connection_id: connection_id.into(),
            protocol: None,
            protocol_version: 0,
            handshake_completed: false,
            user_id: None,
            claims: Vec::new(),
            items: BTreeMap::new(),
            items_spilled_to_sql: false,
            connected_at_ms,
            last_activity_ms: connected_at_ms,
        }
    }
}

/// Raw transport frame exchanged between a runtime transport adapter and the server core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawFrame {
    /// UTF-8 text frame (JSON protocol, SSE, or text WebSocket).
    Text(String),
    /// Binary frame (MessagePack protocol or binary WebSocket / Long Polling).
    Binary(Vec<u8>),
}

impl RawFrame {
    /// Returns the raw byte slice of this frame.
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            RawFrame::Text(s) => s.as_bytes(),
            RawFrame::Binary(b) => b.as_slice(),
        }
    }

    /// Consumes the frame into raw bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
            RawFrame::Text(s) => s.into_bytes(),
            RawFrame::Binary(b) => b,
        }
    }
}

/// Deterministic output actions emitted by [`ConnectionMachine`] / [`step_connection`].
#[derive(Debug, Clone)]
pub enum ServerAction {
    /// Send a raw protocol frame to the client transport.
    SendFrame(RawFrame),
    /// Persist the updated [`ConnectionSnapshot`] (e.g. Cloudflare DO WebSocket attachment).
    PersistSnapshot,
    /// Invoke a unary or client-streaming hub method.
    InvokeHub {
        /// Optional invocation ID (absent for non-blocking `Send`).
        invocation_id: Option<String>,
        /// Target hub method name.
        target: String,
        /// Undecoded argument payloads.
        arguments: Vec<OwnedPayload>,
        /// Optional invocation headers (e.g. W3C `traceparent`).
        headers: BTreeMap<String, String>,
        /// Client-to-server upload stream IDs attached to this invocation.
        stream_ids: Vec<String>,
    },
    /// Start a server-to-client streaming hub method (`StreamInvocation`, type `4`).
    StartServerStream {
        /// Invocation ID for the stream.
        invocation_id: String,
        /// Target streaming hub method name.
        target: String,
        /// Undecoded argument payloads.
        arguments: Vec<OwnedPayload>,
        /// Optional invocation headers.
        headers: BTreeMap<String, String>,
        /// Optional client-to-server upload stream IDs.
        stream_ids: Vec<String>,
    },
    /// Push a client-to-server stream item (`StreamItem`, type `2`).
    PushClientStreamItem {
        /// Upload stream ID.
        stream_id: String,
        /// Undecoded stream item payload.
        item: OwnedPayload,
    },
    /// Complete a client-to-server upload stream (`Completion`, type `3`).
    CompleteClientStream {
        /// Upload stream ID.
        stream_id: String,
        /// Optional client-supplied error terminating the upload stream.
        error: Option<String>,
    },
    /// Cancel an active server-to-client stream (`CancelInvocation`, type `5`).
    CancelInvocation {
        /// Invocation ID to cancel.
        invocation_id: String,
    },
    /// Resolve an outstanding server-to-client `InvokeAsync` call (`Completion`, type `3`).
    ResolveClientResult {
        /// Server-generated invocation ID.
        invocation_id: String,
        /// Decodable completion outcome from the client.
        outcome: OwnedCompletionOutcome,
    },
    /// Client acknowledged stateful messages up to `sequence_id` (`Ack`, type `8`).
    AckReceived {
        /// Highest sequence ID acknowledged by the client.
        sequence_id: u64,
    },
    /// Client sent a stateful reconnect sequence reset (`Sequence`, type `9`).
    SequenceReceived {
        /// Starting sequence ID for subsequent messages.
        sequence_id: u64,
    },
    /// Close the connection with an optional error, reconnect hint, and final wire close frame.
    CloseConnection {
        /// Optional close error reason.
        error: Option<String>,
        /// Whether stateful reconnect is allowed (`allowReconnect`).
        allow_reconnect: bool,
        /// Optional pre-encoded SignalR Close frame (`type: 7`) to transmit before closing.
        send_close_frame: Option<RawFrame>,
    },
}

/// Pure Sans-I/O protocol state machine for a single SignalR connection.
#[derive(Debug, Clone)]
pub struct ConnectionMachine {
    snapshot: ConnectionSnapshot,
    options: HubOptions,
    receive_buffer: Vec<u8>,
}

impl ConnectionMachine {
    /// Creates a new [`ConnectionMachine`] from an initial or rehydrated [`ConnectionSnapshot`].
    pub fn new(snapshot: ConnectionSnapshot, options: HubOptions) -> Self {
        Self {
            snapshot,
            options,
            receive_buffer: Vec::new(),
        }
    }

    /// Returns an immutable reference to the connection snapshot.
    pub fn snapshot(&self) -> &ConnectionSnapshot {
        &self.snapshot
    }

    /// Returns a mutable reference to the connection snapshot.
    pub fn snapshot_mut(&mut self) -> &mut ConnectionSnapshot {
        &mut self.snapshot
    }

    /// Returns the hub options governing this connection machine.
    pub fn options(&self) -> &HubOptions {
        &self.options
    }

    /// Returns buffered unparsed trailing bytes from partial frames.
    pub fn buffered_bytes(&self) -> &[u8] {
        &self.receive_buffer
    }

    /// Feeds an inbound transport frame into the state machine and returns the resulting actions.
    pub fn step_frame(
        &mut self,
        _frame: RawFrame,
        _now_ms: i64,
    ) -> Result<Vec<ServerAction>, ServerError> {
        Err(ServerError::NotImplemented("ConnectionMachine::step_frame"))
    }

    /// Evaluates handshake timeout, keep-alive ping, and client timeout against `now_ms`.
    pub fn step_tick(&mut self, _now_ms: i64) -> Result<Vec<ServerAction>, ServerError> {
        Err(ServerError::NotImplemented("ConnectionMachine::step_tick"))
    }

    /// Handles transport EOF / disconnect, emitting a close-with-error if a partial message was
    /// left buffered.
    pub fn step_disconnect(&mut self, _now_ms: i64) -> Result<Vec<ServerAction>, ServerError> {
        Err(ServerError::NotImplemented(
            "ConnectionMachine::step_disconnect",
        ))
    }
}

/// Stateless helper that advances a [`ConnectionSnapshot`] by one inbound [`RawFrame`].
pub fn step_connection(
    snapshot: &mut ConnectionSnapshot,
    options: &HubOptions,
    frame: RawFrame,
    now_ms: i64,
) -> Result<Vec<ServerAction>, ServerError> {
    let mut machine = ConnectionMachine::new(snapshot.clone(), options.clone());
    let actions = machine.step_frame(frame, now_ms)?;
    *snapshot = machine.snapshot;
    Ok(actions)
}

/// Runtime-agnostic outbound frame sink (Tokio transport pipe or Cloudflare DO WebSocket).
pub trait FrameSink: MaybeSendSync {
    /// Sends a single protocol frame to the client.
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Closes the underlying transport with a WebSocket-compatible status code and reason.
    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
}

/// Runtime-agnostic group membership store (in-memory on Tokio, SQLite on Cloudflare DO).
pub trait GroupStore: MaybeSendSync {
    /// Adds `conn_id` to `group`.
    fn add<'a>(
        &'a self,
        group: &'a str,
        conn_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Removes `conn_id` from `group`.
    fn remove<'a>(
        &'a self,
        group: &'a str,
        conn_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Removes `conn_id` from every group it belongs to.
    fn remove_all_for_connection<'a>(
        &'a self,
        conn_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Lists all connection IDs currently belonging to `group`.
    fn members<'a>(&'a self, group: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>>;
}

/// Runtime-agnostic wall-clock provider in epoch milliseconds.
pub trait Clock: MaybeSendSync {
    /// Returns the current timestamp in Unix epoch milliseconds.
    fn now_epoch_ms(&self) -> i64;
}

/// Runtime-agnostic timer scheduler (Tokio timers or Cloudflare DO multiplexed alarm table).
pub trait TimerScheduler: MaybeSendSync {
    /// Schedules a timer identified by `timer_id` to fire at `fire_at_ms` with opaque `payload`.
    fn schedule<'a>(
        &'a self,
        timer_id: &'a str,
        fire_at_ms: i64,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Cancels a previously scheduled timer if it has not fired.
    fn cancel<'a>(&'a self, timer_id: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
}

/// Default wall-clock implementation backed by [`std::time::SystemTime`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_epoch_ms(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0)
    }
}

/// Deterministic manually-controlled [`Clock`] for unit and timeout parity tests.
#[derive(Debug)]
pub struct ManualClock {
    now_ms: std::sync::atomic::AtomicI64,
}

impl ManualClock {
    /// Creates a manual clock starting at `initial_ms`.
    pub fn new(initial_ms: i64) -> Self {
        Self {
            now_ms: std::sync::atomic::AtomicI64::new(initial_ms),
        }
    }

    /// Advances the clock by `delta_ms` milliseconds and returns the new timestamp.
    pub fn advance_ms(&self, delta_ms: i64) -> i64 {
        self.now_ms
            .fetch_add(delta_ms, std::sync::atomic::Ordering::SeqCst)
            + delta_ms
    }

    /// Sets the clock to an exact epoch millisecond timestamp.
    pub fn set_ms(&self, value_ms: i64) {
        self.now_ms
            .store(value_ms, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_epoch_ms(&self) -> i64 {
        self.now_ms.load(std::sync::atomic::Ordering::SeqCst)
    }
}
