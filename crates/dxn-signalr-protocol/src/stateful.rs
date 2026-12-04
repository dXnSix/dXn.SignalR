//! Stateful reconnect control messages (`Ack`, `Sequence`) and the protocol-independent bounded
//! serialized-frame replay buffer ([`StatefulMessageBuffer`]).

use std::collections::VecDeque;

use log::{debug, trace};
use serde::{Deserialize, Serialize};

use crate::{
    codec::SerializedFrame, error::ProtocolError, messages::MessageParser, negotiate::MessageType,
};

/// The log target of stateful sequencing records.
pub const TRACE_TARGET: &str = "dxn_signalr::stateful";

/// Returned when a writer of a lost transport tries to track a frame.
pub const STALE_TRANSPORT: &str = "the connection was lost before the message was sent";

/// The configuration setting that sizes the replay buffer.
const BUFFER_SETTING: &str = "StatefulReconnectConfig::buffer_size_bytes";

/// Acks go out at most this often, matching ASP.NET Core's `MessageBuffer.AckRate` (1 second).
pub const ACK_INTERVAL_MS: u64 = 1_000;

/// SignalR stateful reconnect `Ack` message (`type: 8`).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Ack {
    r#type: MessageType,
    sequence_id: u64,
}

impl Ack {
    /// Creates an `Ack` for `sequence_id`.
    pub fn new(sequence_id: u64) -> Self {
        Self {
            r#type: MessageType::Ack,
            sequence_id,
        }
    }

    /// The acknowledged sequence identifier.
    pub fn sequence_id(&self) -> u64 {
        self.sequence_id
    }
}

/// SignalR stateful reconnect `Sequence` message (`type: 9`).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Sequence {
    r#type: MessageType,
    sequence_id: u64,
}

impl Sequence {
    /// Creates a `Sequence` starting at `sequence_id`.
    pub fn new(sequence_id: u64) -> Self {
        Self {
            r#type: MessageType::Sequence,
            sequence_id,
        }
    }

    /// The starting sequence identifier.
    pub fn sequence_id(&self) -> u64 {
        self.sequence_id
    }
}

/// Decodes a JSON `Ack` or `Sequence` record of the `expected` type into its sequence id.
pub fn decode_json_control(text: &str, expected: MessageType) -> Result<u64, ProtocolError> {
    let control = MessageParser::parse_message::<Ack>(text)?;
    if control.r#type != expected {
        return Err(ProtocolError::protocol(format!(
            "expected a {expected:?} control message"
        )));
    }
    Ok(control.sequence_id)
}

/// Validates that a stateful sequence id is non-zero (SignalR sequence ids start at 1).
pub fn validate_sequence_id(sequence_id: u64) -> Result<u64, ProtocolError> {
    if sequence_id == 0 {
        Err(ProtocolError::protocol(
            "SignalR stateful sequence ids start at 1",
        ))
    } else {
        Ok(sequence_id)
    }
}

/// Encodes and frames a MessagePack `Ack` or `Sequence` (`[type, sequenceId]`).
#[cfg(feature = "messagepack")]
pub fn encode_messagepack_control(
    message_type: MessageType,
    sequence_id: u64,
) -> Result<Vec<u8>, ProtocolError> {
    validate_sequence_id(sequence_id)?;
    if !matches!(message_type, MessageType::Ack | MessageType::Sequence) {
        return Err(ProtocolError::protocol(
            "only Ack and Sequence are stateful control messages",
        ));
    }
    let encoding = |error: rmp::encode::ValueWriteError| {
        ProtocolError::serialization(format!("cannot encode a control message: {error}"))
    };
    let mut payload = Vec::new();
    rmp::encode::write_array_len(&mut payload, 2).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, u64::from(message_type as u8)).map_err(encoding)?;
    rmp::encode::write_uint(&mut payload, sequence_id).map_err(encoding)?;
    Ok(crate::msgpack::frame_message(&payload))
}

/// Decodes an unframed MessagePack `Ack` or `Sequence` (`[type, sequenceId]`) into its sequence
/// id.
#[cfg(feature = "messagepack")]
pub fn decode_messagepack_control(
    payload: &[u8],
    expected: MessageType,
) -> Result<u64, ProtocolError> {
    let items = crate::msgpack::parse_msgpack_message(payload)?;
    let [message_type, sequence_id] = items.as_slice() else {
        return Err(ProtocolError::protocol(
            "Ack and Sequence MessagePack arrays must contain two items",
        ));
    };
    let message_type = message_type.as_u64().ok_or_else(|| {
        ProtocolError::protocol("the stateful control message type is not an integer")
    })?;
    if message_type != u64::from(expected as u8) {
        return Err(ProtocolError::protocol(format!(
            "expected a {expected:?} control message"
        )));
    }
    sequence_id.as_u64().ok_or_else(|| {
        ProtocolError::protocol("the stateful sequence id is not an unsigned integer")
    })
}

/// Whether `message_type` consumes a stateful sequence number (hub application messages only).
pub fn is_trackable(message_type: MessageType) -> bool {
    matches!(
        message_type,
        MessageType::Invocation
            | MessageType::StreamItem
            | MessageType::Completion
            | MessageType::StreamInvocation
            | MessageType::CancelInvocation
    )
}

/// One serialized application frame retained in [`StatefulMessageBuffer`] until acknowledged.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BufferedFrame {
    /// Assigned 1-based sequence identifier.
    pub sequence_id: u64,
    /// Serialized wire frame.
    pub payload: SerializedFrame,
}

/// Outcome of attempting to track an outbound frame in [`StatefulMessageBuffer`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TrackResult {
    /// Frame was assigned a sequence id and buffered for sending on the active transport.
    Buffered(u64),
    /// Buffered while the transport is lost and its resume has not resent yet: the resume sends
    /// it, so it must not be queued for a transport as well.
    Held(u64),
    /// Control frame (`Ping`, `Close`, `Ack`, `Sequence`) that bypasses sequence tracking.
    Bypass,
    /// Buffer is over capacity or currently resending; caller should apply backpressure.
    Backpressured,
}

fn overflow(counter: &str) -> ProtocolError {
    ProtocolError::protocol(format!(
        "the {counter} stateful sequence counter overflowed"
    ))
}

/// Protocol-independent model for SignalR's bounded serialized-frame replay state.
#[derive(Debug)]
pub struct StatefulMessageBuffer {
    capacity: usize,
    buffered_bytes: usize,
    frames: VecDeque<BufferedFrame>,
    next_outgoing: u64,
    last_acknowledged: u64,
    next_incoming: u64,
    highest_incoming: u64,
    last_acknowledgement_sent: u64,
    last_acknowledgement_at: Option<u64>,
    awaiting_sequence: bool,
    detached: bool,
    resending: bool,
    disposed: bool,
    transport_generation: u64,
}

impl StatefulMessageBuffer {
    /// Creates a new replay buffer with maximum byte `capacity` (must be `> 0`).
    pub fn new(capacity: usize) -> Result<Self, ProtocolError> {
        if capacity == 0 {
            return Err(ProtocolError::configuration(
                BUFFER_SETTING,
                "the stateful reconnect buffer size must be greater than zero",
            ));
        }
        Ok(Self::empty(capacity))
    }

    fn empty(capacity: usize) -> Self {
        Self {
            capacity,
            buffered_bytes: 0,
            frames: VecDeque::new(),
            next_outgoing: 1,
            last_acknowledged: 0,
            next_incoming: 1,
            highest_incoming: 0,
            last_acknowledgement_sent: 0,
            last_acknowledgement_at: None,
            awaiting_sequence: false,
            detached: false,
            resending: false,
            disposed: false,
            transport_generation: 0,
        }
    }

    /// Returns the generation counter of the current physical transport.
    pub fn transport_generation(&self) -> u64 {
        self.transport_generation
    }

    /// Tracks a frame for the transport of `generation`; frames of a lost transport are rejected
    /// with [`ProtocolError::StaleTransport`].
    pub fn track_for(
        &mut self,
        generation: u64,
        message_type: MessageType,
        payload: SerializedFrame,
    ) -> Result<TrackResult, ProtocolError> {
        if generation != self.transport_generation {
            return Err(ProtocolError::stale_transport(STALE_TRANSPORT));
        }
        self.track(message_type, payload)
    }

    /// Tracks an outbound frame, returning its [`TrackResult`].
    pub fn track(
        &mut self,
        message_type: MessageType,
        payload: SerializedFrame,
    ) -> Result<TrackResult, ProtocolError> {
        self.ensure_active()?;
        if !is_trackable(message_type) {
            return Ok(TrackResult::Bypass);
        }
        let bytes = payload.len();
        if self.resending || self.buffered_bytes > self.capacity {
            trace!(
                target: TRACE_TARGET,
                "generation={} backpressure bytes={bytes} buffered={} capacity={} resending={}",
                self.transport_generation,
                self.buffered_bytes,
                self.capacity,
                self.resending
            );
            return Ok(TrackResult::Backpressured);
        }
        let sequence_id = self.next_outgoing;
        self.next_outgoing = self
            .next_outgoing
            .checked_add(1)
            .ok_or_else(|| overflow("outgoing"))?;
        self.buffered_bytes += bytes;
        self.frames.push_back(BufferedFrame {
            sequence_id,
            payload,
        });
        debug!(
            target: TRACE_TARGET,
            "generation={} track sequence={sequence_id} type={message_type:?} bytes={bytes}",
            self.transport_generation
        );
        if self.detached {
            return Ok(TrackResult::Held(sequence_id));
        }
        Ok(TrackResult::Buffered(sequence_id))
    }

    /// Applies a received `Ack` or `Sequence` control message.
    pub fn receive_control(
        &mut self,
        message_type: MessageType,
        sequence_id: Result<u64, ProtocolError>,
    ) -> Result<(), ProtocolError> {
        let name = match message_type {
            MessageType::Ack => "ack",
            MessageType::Sequence => "sequence",
            _ => return Ok(()),
        };
        let sequence_id = match sequence_id {
            Ok(sequence_id) => sequence_id,
            Err(error) => {
                debug!(
                    target: TRACE_TARGET,
                    "generation={} {name}-rejected reason=malformed",
                    self.transport_generation
                );
                return Err(error);
            }
        };
        if message_type == MessageType::Ack {
            self.acknowledge(sequence_id).map(|_| ())
        } else {
            self.reset_incoming_sequence(sequence_id)
        }
    }

    /// Acknowledges all buffered frames up to `sequence_id`, returning bytes released.
    pub fn acknowledge(&mut self, sequence_id: u64) -> Result<usize, ProtocolError> {
        self.ensure_active()?;
        if let Err(error) = validate_sequence_id(sequence_id) {
            return Err(self.rejected("ack", sequence_id, "zero", error));
        }
        if sequence_id >= self.next_outgoing {
            let error = ProtocolError::protocol(format!(
                "Ack {sequence_id} is beyond the highest sent sequence {}",
                self.next_outgoing - 1
            ));
            return Err(self.rejected("ack", sequence_id, "beyond-highest-sent", error));
        }
        if sequence_id <= self.last_acknowledged {
            debug!(
                target: TRACE_TARGET,
                "generation={} ack-received sequence={sequence_id} already-acknowledged={}",
                self.transport_generation,
                self.last_acknowledged
            );
            return Ok(0);
        }
        self.last_acknowledged = sequence_id;
        let mut released = 0;
        let mut released_frames = 0;
        while self
            .frames
            .front()
            .is_some_and(|frame| frame.sequence_id <= sequence_id)
        {
            if let Some(frame) = self.frames.pop_front() {
                let bytes = frame.payload.len();
                self.buffered_bytes -= bytes;
                released += bytes;
                released_frames += 1;
            }
        }
        debug!(
            target: TRACE_TARGET,
            "generation={} ack-received sequence={sequence_id} released={released_frames} buffered={}",
            self.transport_generation,
            self.frames.len()
        );
        Ok(released)
    }

    /// Marks the current physical transport as lost and advances the generation.
    pub fn disconnected(&mut self) -> Result<(), ProtocolError> {
        self.ensure_active()?;
        debug!(
            target: TRACE_TARGET,
            "generation={} transport-lost unacknowledged={} highest-received={}",
            self.transport_generation,
            self.frames.len(),
            self.highest_incoming
        );
        self.transport_generation = self.transport_generation.wrapping_add(1);
        self.awaiting_sequence = true;
        self.detached = true;
        self.last_acknowledgement_sent = 0;
        self.last_acknowledgement_at = None;
        Ok(())
    }

    /// Processes an incoming `Sequence` control message after a reconnect.
    pub fn reset_incoming_sequence(&mut self, sequence_id: u64) -> Result<(), ProtocolError> {
        self.ensure_active()?;
        if let Err(error) = validate_sequence_id(sequence_id) {
            return Err(self.rejected("sequence", sequence_id, "zero", error));
        }
        if !self.awaiting_sequence {
            let error =
                ProtocolError::protocol("a Sequence message arrived while the transport is active");
            return Err(self.rejected("sequence", sequence_id, "transport-active", error));
        }
        let maximum = self
            .highest_incoming
            .checked_add(1)
            .ok_or_else(|| overflow("incoming"))?;
        if sequence_id > maximum {
            let error = ProtocolError::protocol(format!(
                "Sequence {sequence_id} leaves a gap after {maximum}"
            ));
            return Err(self.rejected("sequence", sequence_id, "gap", error));
        }
        debug!(
            target: TRACE_TARGET,
            "generation={} sequence-received sequence={sequence_id} highest-received={}",
            self.transport_generation,
            self.highest_incoming
        );
        self.next_incoming = sequence_id;
        self.awaiting_sequence = false;
        Ok(())
    }

    /// Checks whether an inbound message should be processed (`true`) or dropped as a duplicate
    /// (`false`).
    pub fn should_process(&mut self, message_type: MessageType) -> Result<bool, ProtocolError> {
        self.ensure_active()?;
        if !is_trackable(message_type) {
            return Ok(true);
        }
        if self.awaiting_sequence {
            debug!(
                target: TRACE_TARGET,
                "generation={} receive-rejected type={message_type:?} reason=before-sequence",
                self.transport_generation
            );
            return Err(ProtocolError::protocol(
                "a message arrived before the Sequence message after a resume",
            ));
        }
        let sequence_id = self.next_incoming;
        self.next_incoming = self
            .next_incoming
            .checked_add(1)
            .ok_or_else(|| overflow("incoming"))?;
        if sequence_id <= self.highest_incoming {
            debug!(
                target: TRACE_TARGET,
                "generation={} receive sequence={sequence_id} type={message_type:?} duplicate \
                 highest-received={}",
                self.transport_generation,
                self.highest_incoming
            );
            return Ok(false);
        }
        self.highest_incoming = sequence_id;
        debug!(
            target: TRACE_TARGET,
            "generation={} receive sequence={sequence_id} type={message_type:?} accepted",
            self.transport_generation
        );
        Ok(true)
    }

    /// Returns the cumulative `Ack` sequence id due at `now_ms`, if any.
    pub fn take_acknowledgement(&mut self, now_ms: u64) -> Result<Option<u64>, ProtocolError> {
        self.ensure_active()?;
        let Some(due) = self.acknowledgement_due() else {
            return Ok(None);
        };
        if now_ms < due {
            return Ok(None);
        }
        self.last_acknowledgement_sent = self.highest_incoming;
        self.last_acknowledgement_at = Some(now_ms);
        debug!(
            target: TRACE_TARGET,
            "generation={} ack-sent sequence={}",
            self.transport_generation,
            self.highest_incoming
        );
        Ok(Some(self.highest_incoming))
    }

    /// Returns when the next `Ack` is due (millisecond timestamp), if unacknowledged inbound
    /// messages exist.
    pub fn acknowledgement_due(&self) -> Option<u64> {
        if self.disposed
            || self.highest_incoming == 0
            || self.highest_incoming <= self.last_acknowledgement_sent
        {
            return None;
        }
        Some(
            self.last_acknowledgement_at
                .map_or(0, |at| at.saturating_add(ACK_INTERVAL_MS)),
        )
    }

    /// Begins a resend snapshot after reconnect, returning `(starting_sequence_id, frames)`.
    pub fn begin_resend(&mut self) -> Result<(u64, Vec<BufferedFrame>), ProtocolError> {
        self.ensure_active()?;
        self.resending = true;
        self.detached = false;
        let sequence_id = self
            .frames
            .front()
            .map_or(self.next_outgoing, |frame| frame.sequence_id);
        debug!(
            target: TRACE_TARGET,
            "generation={} sequence-sent sequence={sequence_id}",
            self.transport_generation
        );
        Ok((sequence_id, self.frames.iter().cloned().collect()))
    }

    /// Ends the resend that [`begin_resend`](Self::begin_resend) started.
    pub fn finish_resend(&mut self, completed: bool) -> Result<(), ProtocolError> {
        self.ensure_active()?;
        self.resending = false;
        if completed {
            debug!(
                target: TRACE_TARGET,
                "generation={} resend-finished",
                self.transport_generation
            );
        } else {
            debug!(
                target: TRACE_TARGET,
                "generation={} resend-failed",
                self.transport_generation
            );
        }
        Ok(())
    }

    fn rejected(
        &self,
        message: &str,
        sequence_id: u64,
        reason: &str,
        error: ProtocolError,
    ) -> ProtocolError {
        debug!(
            target: TRACE_TARGET,
            "generation={} {message}-rejected sequence={sequence_id} reason={reason}",
            self.transport_generation
        );
        error
    }

    /// Returns whether this logical connection buffer has been disposed.
    pub fn is_disposed(&self) -> bool {
        self.disposed
    }

    /// Resets the buffer for a freshly negotiated logical connection on a new generation.
    pub fn renew(&mut self) {
        let transport_generation = self.transport_generation.wrapping_add(1);
        *self = Self::empty(self.capacity);
        self.transport_generation = transport_generation;
        debug!(
            target: TRACE_TARGET,
            "generation={transport_generation} renewed for a fresh logical connection"
        );
    }

    /// Permanently disposes the buffer and clears all unacknowledged frames.
    pub fn dispose(&mut self) {
        debug!(
            target: TRACE_TARGET,
            "generation={} disposed unacknowledged={}",
            self.transport_generation,
            self.frames.len()
        );
        self.transport_generation = self.transport_generation.wrapping_add(1);
        self.disposed = true;
        self.resending = false;
        self.detached = false;
        self.awaiting_sequence = false;
        self.last_acknowledgement_sent = 0;
        self.frames.clear();
        self.buffered_bytes = 0;
    }

    /// Returns the number of currently buffered unacknowledged bytes.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    fn ensure_active(&self) -> Result<(), ProtocolError> {
        if self.disposed {
            Err(ProtocolError::canceled("the stateful connection has ended"))
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod stateful_golden_frames {
    use super::{Ack, Sequence, StatefulMessageBuffer, TrackResult, STALE_TRANSPORT};
    use crate::{
        codec::SerializedFrame, error::ProtocolError, messages::MessageParser,
        negotiate::MessageType,
    };

    #[test]
    fn stateful_golden_frames_json_ack_and_sequence() {
        assert_eq!(
            MessageParser::to_json(&Ack::new(42)).unwrap(),
            "{\"type\":8,\"sequenceId\":42}\u{001e}"
        );
        assert_eq!(
            MessageParser::to_json(&Sequence::new(43)).unwrap(),
            "{\"type\":9,\"sequenceId\":43}\u{001e}"
        );
    }

    #[test]
    fn stateful_rejects_zero_sequence_id() {
        assert!(super::validate_sequence_id(0).is_err());
        assert_eq!(super::validate_sequence_id(1).ok(), Some(1));
    }

    #[cfg(feature = "messagepack")]
    #[test]
    fn stateful_golden_frames_messagepack_ack_and_sequence() {
        use super::{decode_messagepack_control, encode_messagepack_control};

        let ack = encode_messagepack_control(MessageType::Ack, 42).unwrap();
        let sequence = encode_messagepack_control(MessageType::Sequence, 43).unwrap();
        assert_eq!(ack, vec![3, 0x92, 8, 42]);
        assert_eq!(sequence, vec![3, 0x92, 9, 43]);
        assert_eq!(
            decode_messagepack_control(&ack[1..], MessageType::Ack).unwrap(),
            42
        );
        assert_eq!(
            decode_messagepack_control(&sequence[1..], MessageType::Sequence).unwrap(),
            43
        );
        let wide = encode_messagepack_control(MessageType::Ack, 300).unwrap();
        assert_eq!(
            decode_messagepack_control(&wide[1..], MessageType::Ack).unwrap(),
            300
        );
    }

    #[test]
    fn stateful_buffer_tracks_resends_and_rejects_stale_writers() {
        let mut buffer = StatefulMessageBuffer::new(1_000).unwrap();
        let frame =
            || SerializedFrame::text("{\"type\":1,\"target\":\"a\",\"arguments\":[]}\u{1e}");
        let gen0 = buffer.transport_generation();
        assert_eq!(
            buffer
                .track_for(gen0, MessageType::Invocation, frame())
                .unwrap(),
            TrackResult::Buffered(1)
        );
        buffer.disconnected().unwrap();
        assert_eq!(
            buffer
                .track_for(gen0, MessageType::Invocation, frame())
                .unwrap_err(),
            ProtocolError::StaleTransport(STALE_TRANSPORT.to_string())
        );
        assert_eq!(
            buffer.track(MessageType::Invocation, frame()).unwrap(),
            TrackResult::Held(2)
        );
        let (seq, replay) = buffer.begin_resend().unwrap();
        assert_eq!(seq, 1);
        assert_eq!(replay.len(), 2);
        buffer.finish_resend(true).unwrap();
        assert_eq!(buffer.acknowledge(2).unwrap(), replay[0].payload.len() * 2);
        assert_eq!(buffer.buffered_bytes(), 0);
    }
}
