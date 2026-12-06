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

use std::collections::{BTreeMap, BTreeSet};

use dxn_signalr_protocol::{
    decode_json, encode_handshake_response, try_parse_handshake_request, BoxFuture,
    CompletionOutcome, HubProtocolKind, InboundMessage, MaybeSendSync, OutboundMessage,
    OwnedCompletionOutcome, OwnedPayload, Payload, SerializedFrame, RECORD_SEPARATOR_BYTE,
};
#[cfg(feature = "messagepack")]
use dxn_signalr_protocol::{decode_messagepack, decode_varint};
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
    last_sent_ms: i64,
    closed: bool,
    active_upload_streams: BTreeSet<String>,
}

fn serialized_to_raw_frame(frame: SerializedFrame) -> RawFrame {
    match frame {
        SerializedFrame::Text(bytes) => match String::from_utf8(bytes.to_vec()) {
            Ok(text) => RawFrame::Text(text),
            Err(err) => RawFrame::Binary(err.into_bytes()),
        },
        #[cfg(feature = "messagepack")]
        SerializedFrame::Binary(bytes) => RawFrame::Binary(bytes.to_vec()),
        #[cfg(not(feature = "messagepack"))]
        #[allow(unreachable_patterns)]
        other => RawFrame::Binary(other.bytes().to_vec()),
    }
}

fn handshake_response_raw_frame(error: Option<&str>) -> RawFrame {
    serialized_to_raw_frame(encode_handshake_response(error))
}

fn encode_close_raw_frame(
    protocol: HubProtocolKind,
    error: Option<&str>,
    allow_reconnect: bool,
) -> Option<RawFrame> {
    OutboundMessage::close(protocol, error, allow_reconnect)
        .ok()
        .map(|msg| serialized_to_raw_frame(msg.frame))
}

fn encode_ping_raw_frame(protocol: HubProtocolKind) -> RawFrame {
    serialized_to_raw_frame(OutboundMessage::ping(protocol).frame)
}

impl ConnectionMachine {
    /// Creates a new [`ConnectionMachine`] from an initial or rehydrated [`ConnectionSnapshot`].
    pub fn new(snapshot: ConnectionSnapshot, options: HubOptions) -> Self {
        let last_sent_ms = snapshot.connected_at_ms;
        Self {
            snapshot,
            options,
            receive_buffer: Vec::new(),
            last_sent_ms,
            closed: false,
            active_upload_streams: BTreeSet::new(),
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

    fn close_with_protocol_error(
        &mut self,
        protocol: HubProtocolKind,
        message: String,
        actions: &mut Vec<ServerAction>,
    ) {
        self.closed = true;
        self.receive_buffer.clear();
        let close_frame = encode_close_raw_frame(protocol, Some(&message), false);
        actions.push(ServerAction::CloseConnection {
            error: Some(message),
            allow_reconnect: false,
            send_close_frame: close_frame,
        });
    }

    fn translate_inbound(
        &mut self,
        protocol: HubProtocolKind,
        message: InboundMessage<'_>,
        actions: &mut Vec<ServerAction>,
    ) {
        match message {
            InboundMessage::Invocation(inv) => {
                let stream_ids: Vec<String> =
                    inv.stream_ids.into_iter().map(|s| s.into_owned()).collect();
                for sid in &stream_ids {
                    self.active_upload_streams.insert(sid.clone());
                }
                actions.push(ServerAction::InvokeHub {
                    invocation_id: inv.invocation_id.map(|s| s.into_owned()),
                    target: inv.target.into_owned(),
                    arguments: inv.arguments.into_iter().map(Payload::into_owned).collect(),
                    headers: inv.headers.unwrap_or_default(),
                    stream_ids,
                });
            }
            InboundMessage::StreamInvocation(sinv) => {
                let stream_ids: Vec<String> = sinv
                    .stream_ids
                    .into_iter()
                    .map(|s| s.into_owned())
                    .collect();
                for sid in &stream_ids {
                    self.active_upload_streams.insert(sid.clone());
                }
                actions.push(ServerAction::StartServerStream {
                    invocation_id: sinv.invocation_id.into_owned(),
                    target: sinv.target.into_owned(),
                    arguments: sinv
                        .arguments
                        .into_iter()
                        .map(Payload::into_owned)
                        .collect(),
                    headers: sinv.headers.unwrap_or_default(),
                    stream_ids,
                });
            }
            InboundMessage::StreamItem {
                invocation_id,
                item,
                ..
            } => {
                actions.push(ServerAction::PushClientStreamItem {
                    stream_id: invocation_id.into_owned(),
                    item: item.into_owned(),
                });
            }
            InboundMessage::Completion {
                invocation_id,
                outcome,
                ..
            } => {
                let id = invocation_id.into_owned();
                if self.active_upload_streams.remove(&id) {
                    let error = match outcome {
                        CompletionOutcome::Error(err) => Some(err.into_owned()),
                        CompletionOutcome::Void | CompletionOutcome::Result(_) => None,
                    };
                    actions.push(ServerAction::CompleteClientStream {
                        stream_id: id,
                        error,
                    });
                } else {
                    actions.push(ServerAction::ResolveClientResult {
                        invocation_id: id,
                        outcome: outcome.into_owned(),
                    });
                }
            }
            InboundMessage::CancelInvocation { invocation_id, .. } => {
                actions.push(ServerAction::CancelInvocation {
                    invocation_id: invocation_id.into_owned(),
                });
            }
            InboundMessage::Ping => {}
            InboundMessage::Close {
                error,
                allow_reconnect,
            } => {
                self.closed = true;
                self.receive_buffer.clear();
                let close_frame = encode_close_raw_frame(protocol, None, false);
                actions.push(ServerAction::CloseConnection {
                    error: error.map(|e| e.into_owned()),
                    allow_reconnect,
                    send_close_frame: close_frame,
                });
            }
            InboundMessage::Ack { sequence_id } => {
                actions.push(ServerAction::AckReceived { sequence_id });
            }
            InboundMessage::Sequence { sequence_id } => {
                if sequence_id == 0 {
                    self.close_with_protocol_error(
                        protocol,
                        "Sequence ID must be greater than zero.".to_string(),
                        actions,
                    );
                } else {
                    actions.push(ServerAction::SequenceReceived { sequence_id });
                }
            }
            InboundMessage::Other(_) => {}
        }
    }

    fn drain_json_records(&mut self, actions: &mut Vec<ServerAction>) {
        let limit = self.options.maximum_receive_message_size;
        loop {
            if self.closed {
                break;
            }
            let sep_pos = self
                .receive_buffer
                .iter()
                .position(|b| *b == RECORD_SEPARATOR_BYTE);
            let Some(pos) = sep_pos else {
                if let Some(max_size) = limit {
                    if self.receive_buffer.len() > max_size {
                        self.close_with_protocol_error(
                            HubProtocolKind::Json,
                            format!("The maximum message size of {max_size}B was exceeded."),
                            actions,
                        );
                    }
                }
                break;
            };
            if let Some(max_size) = limit {
                if pos > max_size {
                    self.close_with_protocol_error(
                        HubProtocolKind::Json,
                        format!("The maximum message size of {max_size}B was exceeded."),
                        actions,
                    );
                    break;
                }
            }
            let record_bytes = self.receive_buffer.get(..pos).unwrap_or_default().to_vec();
            let remaining = self
                .receive_buffer
                .get(pos.saturating_add(1)..)
                .unwrap_or_default()
                .to_vec();
            self.receive_buffer = remaining;
            if record_bytes.is_empty() {
                continue;
            }
            let Ok(text) = std::str::from_utf8(&record_bytes) else {
                self.close_with_protocol_error(
                    HubProtocolKind::Json,
                    "Invalid UTF-8 in JSON hub message.".to_string(),
                    actions,
                );
                break;
            };
            match decode_json(text) {
                Ok(msg) => self.translate_inbound(HubProtocolKind::Json, msg, actions),
                Err(err) => {
                    self.close_with_protocol_error(HubProtocolKind::Json, err.to_string(), actions);
                    break;
                }
            }
        }
    }

    #[cfg(feature = "messagepack")]
    fn drain_messagepack_records(&mut self, actions: &mut Vec<ServerAction>) {
        let limit = self.options.maximum_receive_message_size;
        loop {
            if self.closed || self.receive_buffer.is_empty() {
                break;
            }
            let (payload_len, prefix_len) = match decode_varint(&self.receive_buffer) {
                Ok(parsed) => parsed,
                Err(_) => {
                    // Fewer than 5 bytes with high bit set means incomplete varint prefix;
                    // 5 or more bytes without terminating bit is an invalid (> 2 GiB) varint.
                    if self.receive_buffer.len() >= 5 {
                        self.close_with_protocol_error(
                            HubProtocolKind::MessagePack,
                            "Messages over 2GB in size are not supported.".to_string(),
                            actions,
                        );
                    }
                    break;
                }
            };
            if let Some(max_size) = limit {
                if payload_len > max_size {
                    self.close_with_protocol_error(
                        HubProtocolKind::MessagePack,
                        format!("The maximum message size of {max_size}B was exceeded."),
                        actions,
                    );
                    break;
                }
            }
            let Some(total_len) = prefix_len.checked_add(payload_len) else {
                self.close_with_protocol_error(
                    HubProtocolKind::MessagePack,
                    "Message length overflow.".to_string(),
                    actions,
                );
                break;
            };
            if self.receive_buffer.len() < total_len {
                break;
            }
            let record_bytes = self
                .receive_buffer
                .get(prefix_len..total_len)
                .unwrap_or_default()
                .to_vec();
            let remaining = self
                .receive_buffer
                .get(total_len..)
                .unwrap_or_default()
                .to_vec();
            self.receive_buffer = remaining;
            match decode_messagepack(&record_bytes) {
                Ok(msg) => self.translate_inbound(HubProtocolKind::MessagePack, msg, actions),
                Err(err) => {
                    self.close_with_protocol_error(
                        HubProtocolKind::MessagePack,
                        err.to_string(),
                        actions,
                    );
                    break;
                }
            }
        }
    }

    /// Feeds an inbound transport frame into the state machine and returns the resulting actions.
    pub fn step_frame(
        &mut self,
        frame: RawFrame,
        now_ms: i64,
    ) -> Result<Vec<ServerAction>, ServerError> {
        if self.closed {
            return Ok(Vec::new());
        }
        self.snapshot.last_activity_ms = now_ms;
        self.receive_buffer.extend_from_slice(frame.as_bytes());
        let mut actions = Vec::new();

        if !self.snapshot.handshake_completed {
            let sep_pos = self
                .receive_buffer
                .iter()
                .position(|b| *b == RECORD_SEPARATOR_BYTE);
            if let Some(max_size) = self.options.maximum_receive_message_size {
                let handshake_len = sep_pos.unwrap_or(self.receive_buffer.len());
                if handshake_len > max_size {
                    let err_msg = format!("The maximum message size of {max_size}B was exceeded.");
                    actions.push(ServerAction::SendFrame(handshake_response_raw_frame(Some(
                        &err_msg,
                    ))));
                    actions.push(ServerAction::CloseConnection {
                        error: Some(err_msg),
                        allow_reconnect: false,
                        send_close_frame: None,
                    });
                    self.closed = true;
                    self.receive_buffer.clear();
                    return Ok(actions);
                }
            }

            match try_parse_handshake_request(&self.receive_buffer) {
                Ok(None) => return Ok(actions),
                Err(err) => {
                    let err_msg = err.to_string();
                    actions.push(ServerAction::SendFrame(handshake_response_raw_frame(Some(
                        &err_msg,
                    ))));
                    actions.push(ServerAction::CloseConnection {
                        error: Some(err_msg),
                        allow_reconnect: false,
                        send_close_frame: None,
                    });
                    self.closed = true;
                    self.receive_buffer.clear();
                    return Ok(actions);
                }
                Ok(Some((req, trailing))) => {
                    if let Some(ref supported) = self.options.supported_protocols {
                        if !supported
                            .iter()
                            .any(|s| s.eq_ignore_ascii_case(&req.protocol))
                        {
                            let err_msg =
                                format!("The protocol '{}' is not supported.", req.protocol);
                            actions.push(ServerAction::SendFrame(handshake_response_raw_frame(
                                Some(&err_msg),
                            )));
                            actions.push(ServerAction::CloseConnection {
                                error: Some(err_msg),
                                allow_reconnect: false,
                                send_close_frame: None,
                            });
                            self.closed = true;
                            self.receive_buffer.clear();
                            return Ok(actions);
                        }
                    }
                    let Some(kind) =
                        HubProtocolKind::from_protocol_name(&req.protocol).filter(|k| match k {
                            HubProtocolKind::Json => true,
                            #[cfg(feature = "messagepack")]
                            HubProtocolKind::MessagePack => true,
                            #[cfg(not(feature = "messagepack"))]
                            #[allow(unreachable_patterns)]
                            _ => false,
                        })
                    else {
                        let err_msg = format!("The protocol '{}' is not supported.", req.protocol);
                        actions.push(ServerAction::SendFrame(handshake_response_raw_frame(Some(
                            &err_msg,
                        ))));
                        actions.push(ServerAction::CloseConnection {
                            error: Some(err_msg),
                            allow_reconnect: false,
                            send_close_frame: None,
                        });
                        self.closed = true;
                        self.receive_buffer.clear();
                        return Ok(actions);
                    };
                    let version_u8 = u8::try_from(req.version).unwrap_or(u8::MAX);
                    if !kind.is_version_supported(version_u8) {
                        let err_msg = format!(
                            "The server does not support version {} of the '{}' protocol.",
                            req.version, req.protocol
                        );
                        actions.push(ServerAction::SendFrame(handshake_response_raw_frame(Some(
                            &err_msg,
                        ))));
                        actions.push(ServerAction::CloseConnection {
                            error: Some(err_msg),
                            allow_reconnect: false,
                            send_close_frame: None,
                        });
                        self.closed = true;
                        self.receive_buffer.clear();
                        return Ok(actions);
                    }
                    let trailing_owned = trailing.to_vec();
                    self.snapshot.protocol = Some(kind);
                    self.snapshot.protocol_version = version_u8;
                    self.snapshot.handshake_completed = true;
                    self.last_sent_ms = now_ms;
                    self.receive_buffer = trailing_owned;
                    actions.push(ServerAction::SendFrame(handshake_response_raw_frame(None)));
                    actions.push(ServerAction::PersistSnapshot);
                }
            }
        }

        if self.snapshot.handshake_completed && !self.receive_buffer.is_empty() && !self.closed {
            let protocol = self.snapshot.protocol.unwrap_or(HubProtocolKind::Json);
            match protocol {
                HubProtocolKind::Json => self.drain_json_records(&mut actions),
                #[cfg(feature = "messagepack")]
                HubProtocolKind::MessagePack => self.drain_messagepack_records(&mut actions),
                #[cfg(not(feature = "messagepack"))]
                #[allow(unreachable_patterns)]
                other => {
                    self.close_with_protocol_error(
                        other,
                        format!("The protocol '{}' is not supported.", other.protocol_name()),
                        &mut actions,
                    );
                }
            }
        }

        Ok(actions)
    }

    /// Evaluates handshake timeout, keep-alive ping, and client timeout against `now_ms`.
    pub fn step_tick(&mut self, now_ms: i64) -> Result<Vec<ServerAction>, ServerError> {
        if self.closed {
            return Ok(Vec::new());
        }
        let mut actions = Vec::new();
        if !self.snapshot.handshake_completed {
            if let Some(timeout) = self.options.handshake_timeout {
                let timeout_ms = i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX);
                if now_ms.saturating_sub(self.snapshot.connected_at_ms) >= timeout_ms {
                    self.closed = true;
                    actions.push(ServerAction::CloseConnection {
                        error: Some("Handshake was canceled.".to_string()),
                        allow_reconnect: false,
                        send_close_frame: None,
                    });
                }
            }
            return Ok(actions);
        }

        let protocol = self.snapshot.protocol.unwrap_or(HubProtocolKind::Json);
        if let Some(client_timeout) = self.options.client_timeout_interval {
            let timeout_ms = i64::try_from(client_timeout.as_millis()).unwrap_or(i64::MAX);
            if now_ms.saturating_sub(self.snapshot.last_activity_ms) >= timeout_ms {
                self.close_with_protocol_error(
                    protocol,
                    "Client timeout elapsed without receiving a message from the client."
                        .to_string(),
                    &mut actions,
                );
                return Ok(actions);
            }
        }

        if let Some(keep_alive) = self.options.keep_alive_interval {
            let interval_ms = i64::try_from(keep_alive.as_millis()).unwrap_or(i64::MAX);
            if now_ms.saturating_sub(self.last_sent_ms) >= interval_ms {
                self.last_sent_ms = now_ms;
                actions.push(ServerAction::SendFrame(encode_ping_raw_frame(protocol)));
            }
        }

        Ok(actions)
    }

    /// Handles transport EOF / disconnect, emitting a close-with-error if a partial message was
    /// left buffered.
    pub fn step_disconnect(&mut self, _now_ms: i64) -> Result<Vec<ServerAction>, ServerError> {
        if self.closed {
            return Ok(Vec::new());
        }
        self.closed = true;
        let mut actions = Vec::new();
        if !self.receive_buffer.is_empty() {
            let err_msg = if self.snapshot.handshake_completed {
                "Connection closed with an error. Incomplete message.".to_string()
            } else {
                "Connection closed with an error. Incomplete handshake.".to_string()
            };
            let close_frame = if self.snapshot.handshake_completed {
                let protocol = self.snapshot.protocol.unwrap_or(HubProtocolKind::Json);
                encode_close_raw_frame(protocol, Some(&err_msg), false)
            } else {
                None
            };
            self.receive_buffer.clear();
            actions.push(ServerAction::CloseConnection {
                error: Some(err_msg),
                allow_reconnect: false,
                send_close_frame: close_frame,
            });
        } else {
            actions.push(ServerAction::CloseConnection {
                error: None,
                allow_reconnect: false,
                send_close_frame: None,
            });
        }
        Ok(actions)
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn chunked_handshake_and_coalesced_invocation() {
        let mut machine =
            ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let a1 = machine
            .step_frame(RawFrame::Text("{\"protocol\":\"js".into()), 10)
            .unwrap();
        assert!(a1.is_empty());
        assert!(!machine.snapshot().handshake_completed);

        let a2 = machine
            .step_frame(
                RawFrame::Text(
                    "on\",\"version\":1}\x1e{\"type\":1,\"invocationId\":\"7\",\"target\":\"Echo\",\"arguments\":[\"hi\"]}\x1e"
                        .into(),
                ),
                20,
            )
            .unwrap();
        assert!(machine.snapshot().handshake_completed);
        assert_eq!(machine.snapshot().protocol, Some(HubProtocolKind::Json));
        assert_eq!(a2.len(), 3);
        assert!(matches!(a2[0], ServerAction::SendFrame(RawFrame::Text(ref s)) if s == "{}\x1e"));
        assert!(matches!(a2[1], ServerAction::PersistSnapshot));
        match &a2[2] {
            ServerAction::InvokeHub {
                invocation_id,
                target,
                arguments,
                ..
            } => {
                assert_eq!(invocation_id.as_deref(), Some("7"));
                assert_eq!(target, "Echo");
                assert_eq!(arguments.len(), 1);
                assert_eq!(arguments[0].decode::<String>().unwrap(), "hi");
            }
            other => panic!("expected InvokeHub, got {other:?}"),
        }
    }

    #[test]
    fn handshake_rejects_unknown_protocol_and_bad_version() {
        let mut m1 = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), HubOptions::new());
        let a1 = m1
            .step_frame(
                RawFrame::Text("{\"protocol\":\"xml\",\"version\":1}\x1e".into()),
                5,
            )
            .unwrap();
        assert_eq!(a1.len(), 2);
        assert!(
            matches!(a1[0], ServerAction::SendFrame(RawFrame::Text(ref s)) if s.contains("error"))
        );
        assert!(matches!(
            a1[1],
            ServerAction::CloseConnection { error: Some(_), .. }
        ));

        let mut m2 = ConnectionMachine::new(ConnectionSnapshot::new("c2", 0), HubOptions::new());
        let a2 = m2
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":99}\x1e".into()),
                5,
            )
            .unwrap();
        assert_eq!(a2.len(), 2);
        assert!(matches!(
            a2[1],
            ServerAction::CloseConnection { error: Some(_), .. }
        ));
    }

    #[test]
    fn max_message_size_and_partial_eof_emit_close_with_error() {
        let mut opts = HubOptions::new();
        opts.maximum_receive_message_size = Some(40);
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("c1", 0), opts);
        let _ = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        let over = format!(
            "{{\"type\":1,\"target\":\"Echo\",\"arguments\":[\"{}\"]}}\x1e",
            "x".repeat(64)
        );
        let actions = m.step_frame(RawFrame::Text(over), 2).unwrap();
        assert!(matches!(
            actions.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));

        let mut m_eof = ConnectionMachine::new(ConnectionSnapshot::new("c2", 0), HubOptions::new());
        let _ = m_eof
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        let partial = m_eof
            .step_frame(RawFrame::Text("{\"type\":1,\"target\":".into()), 2)
            .unwrap();
        assert!(partial.is_empty());
        let eof = m_eof.step_disconnect(3).unwrap();
        assert!(matches!(
            eof.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    #[test]
    fn ticks_enforce_handshake_keep_alive_and_client_timeouts() {
        let mut opts = HubOptions::new();
        opts.handshake_timeout = Some(Duration::from_millis(100));
        opts.keep_alive_interval = Some(Duration::from_millis(50));
        opts.client_timeout_interval = Some(Duration::from_millis(120));

        // Handshake timeout
        let mut m1 = ConnectionMachine::new(ConnectionSnapshot::new("c1", 1000), opts.clone());
        assert!(m1.step_tick(1050).unwrap().is_empty());
        let timed_out = m1.step_tick(1100).unwrap();
        assert!(matches!(
            timed_out.as_slice(),
            [ServerAction::CloseConnection { error: Some(_), .. }]
        ));

        // Keep-alive ping then client timeout
        let mut m2 = ConnectionMachine::new(ConnectionSnapshot::new("c2", 1000), opts);
        let _ = m2
            .step_frame(
                RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
                1010,
            )
            .unwrap();
        let ping = m2.step_tick(1060).unwrap();
        assert!(matches!(
            ping.as_slice(),
            [ServerAction::SendFrame(RawFrame::Text(ref s))] if s == "{\"type\":6}\x1e"
        ));
        // Receiving a client ping refreshes last_activity_ms and prevents timeout
        let _ = m2
            .step_frame(RawFrame::Text("{\"type\":6}\x1e".into()), 1100)
            .unwrap();
        let no_timeout = m2.step_tick(1150).unwrap();
        assert!(!no_timeout
            .iter()
            .any(|a| matches!(a, ServerAction::CloseConnection { .. })));
        let expired = m2.step_tick(1220).unwrap();
        assert!(matches!(
            expired.as_slice(),
            [ServerAction::CloseConnection {
                error: Some(_),
                send_close_frame: Some(_),
                ..
            }]
        ));
    }

    #[test]
    fn stateless_step_connection_persists_snapshot_across_hibernation() {
        let opts = HubOptions::new();
        let mut snap = ConnectionSnapshot::new("hib-1", 0);
        let a1 = step_connection(
            &mut snap,
            &opts,
            RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()),
            10,
        )
        .unwrap();
        assert!(snap.handshake_completed);
        assert!(a1
            .iter()
            .any(|a| matches!(a, ServerAction::PersistSnapshot)));

        let serialized = serde_json::to_string(&snap).unwrap();
        let mut rehydrated: ConnectionSnapshot = serde_json::from_str(&serialized).unwrap();
        let a2 = step_connection(
            &mut rehydrated,
            &opts,
            RawFrame::Text("{\"type\":1,\"target\":\"PingHub\",\"arguments\":[]}\x1e".into()),
            25,
        )
        .unwrap();
        assert_eq!(rehydrated.last_activity_ms, 25);
        assert!(matches!(
            a2.as_slice(),
            [ServerAction::InvokeHub { target, .. }] if target == "PingHub"
        ));
    }

    #[cfg(feature = "messagepack")]
    #[test]
    fn messagepack_handshake_and_binary_invocation_decode() {
        let mut m = ConnectionMachine::new(ConnectionSnapshot::new("mp-1", 0), HubOptions::new());
        let hs = m
            .step_frame(
                RawFrame::Text("{\"protocol\":\"messagepack\",\"version\":1}\x1e".into()),
                1,
            )
            .unwrap();
        assert_eq!(m.snapshot().protocol, Some(HubProtocolKind::MessagePack));
        assert!(matches!(hs[0], ServerAction::SendFrame(_)));

        let mut inv =
            dxn_signalr_protocol::Invocation::create_single("Add", HubProtocolKind::MessagePack);
        inv.with_invocation_id("42");
        inv.with_argument(7i32).unwrap();
        inv.with_argument(5i32).unwrap();
        let frame_bytes = OutboundMessage::invocation(&inv)
            .unwrap()
            .frame
            .bytes()
            .to_vec();

        // Feed in 2 split chunks to verify binary carryover framing
        let mid = frame_bytes.len() / 2;
        assert!(m
            .step_frame(RawFrame::Binary(frame_bytes[..mid].to_vec()), 2)
            .unwrap()
            .is_empty());
        let actions = m
            .step_frame(RawFrame::Binary(frame_bytes[mid..].to_vec()), 3)
            .unwrap();
        assert_eq!(actions.len(), 1);
        match &actions[0] {
            ServerAction::InvokeHub {
                invocation_id,
                target,
                arguments,
                ..
            } => {
                assert_eq!(invocation_id.as_deref(), Some("42"));
                assert_eq!(target, "Add");
                assert_eq!(arguments[0].decode::<i32>().unwrap(), 7);
                assert_eq!(arguments[1].decode::<i32>().unwrap(), 5);
            }
            other => panic!("expected InvokeHub, got {other:?}"),
        }
    }
}
