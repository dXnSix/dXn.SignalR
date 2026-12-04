//! Runtime-agnostic ASP.NET Core SignalR wire protocol layer.
//!
//! `dxn-signalr-protocol` implements the shared SignalR wire primitives used by both the client
//! (`dxn-signalr-client`) and server (`dxn-signalr-server`, native Tokio, and Cloudflare Workers):
//!
//! - Hub protocol selection (`HubProtocolKind`) and transport identities (`TransportKind`,
//!   `Transports`, `TransferFormat`).
//! - Client and server handshake parsing/encoding (`HandshakeRequest`, `HandshakeResponse`,
//!   `parse_handshake_request`, `encode_handshake_response`, `parse_handshake_response`).
//! - `/negotiate` protocol models (`NegotiateResponseV0`, `NegotiateResponseV1`,
//!   `NegotiateRedirect`, `NegotiateError`, `NegotiateProtocol`).
//! - Incremental record framing (`TextRecords`, `BinaryRecords`, `try_parse_text_message`,
//!   `try_parse_binary_message`).
//! - Bidirectional single-pass JSON and MessagePack hub message codecs (`InboundMessage`,
//!   `OutboundMessage`, `Payload`, `OwnedPayload`, `SerializedFrame`).
//! - Stateful reconnect control messages and bounded replay buffer (`StatefulMessageBuffer`,
//!   `Ack`, `Sequence`).
//! - Clock-injected connection liveness tracking (`LivenessConfig`, `LivenessClock`,
//!   `LivenessTracker`).
//! - Platform-conditional concurrency traits (`MaybeSend`, `MaybeSendSync`, `BoxFuture`).
//!
//! This crate has zero dependencies on Tokio, Hyper, browser DOM, or Cloudflare Workers runtimes,
//! and forbids panicking operations (`unwrap`, `expect`, `panic`, indexing) in library code.

#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing
    )
)]
#![warn(missing_docs)]

pub mod case_insensitive;
pub mod codec;
pub mod error;
pub mod framing;
pub mod handshake;
pub mod hub_protocol;
pub mod invoke;
pub mod liveness;
pub mod messages;
#[cfg(feature = "messagepack")]
pub mod msgpack;
pub mod negotiate;
pub mod platform;
pub mod stateful;
pub mod transport;

pub use codec::{
    decode_json, json_records, CompletionOutcome, InboundInvocation, InboundMessage,
    InboundStreamInvocation, JsonMember, OutboundMessage, OwnedCompletionOutcome, OwnedPayload,
    Payload, SerializedFrame,
};
#[cfg(feature = "messagepack")]
pub use codec::{decode_messagepack, messagepack_records, MessagePackRecords};
pub use error::ProtocolError;
pub use framing::{
    decode_varint, encode_varint, frame_binary_message, try_parse_binary_message,
    try_parse_text_message, write_length_prefix, write_text_message, BinaryRecords, TextRecords,
};
pub use handshake::{
    encode_handshake_response, parse_handshake_request, parse_handshake_response,
    parse_handshake_response_message, try_parse_handshake_request, HandshakeRequest,
    HandshakeResponse,
};
pub use hub_protocol::HubProtocolKind;
pub use invoke::{CancelInvocation, Close, Completion, Invocation, StreamItem};
pub use liveness::{
    close_frame, ping_frame, ClockSource, LivenessAction, LivenessClock, LivenessConfig,
    LivenessTracker, WakeCheck, LIVENESS_TICK,
};
pub use messages::{MessageParser, RECORD_SEPARATOR, RECORD_SEPARATOR_BYTE};
pub use negotiate::{
    MessageType, NegotiateError, NegotiatePayload, NegotiateProtocol, NegotiateRedirect,
    NegotiateResponse, NegotiateResponseV0, NegotiateResponseV1, TransportSpec,
};
pub use platform::{BoxFuture, LockExt, MaybeSend, MaybeSendSync, RwLockExt};
pub use stateful::{
    decode_json_control, is_trackable, validate_sequence_id, Ack, BufferedFrame, Sequence,
    StatefulMessageBuffer, TrackResult, ACK_INTERVAL_MS, STALE_TRANSPORT, TRACE_TARGET,
};
#[cfg(feature = "messagepack")]
pub use stateful::{decode_messagepack_control, encode_messagepack_control};
pub use transport::{TransferFormat, TransportKind, Transports};
