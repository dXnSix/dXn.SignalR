//! Server-side stateful reconnect message buffer (`ServerMessageBuffer`), mirroring ASP.NET Core's
//! `MessageBuffer` (backpressure, ack-driven trimming, reconnect resend, and sequence validation).

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use dxn_signalr_protocol::{
    BoxFuture, MessageType, ProtocolError, SerializedFrame, StatefulMessageBuffer, TrackResult,
    TransferFormat,
};

use crate::{
    connection::{bytes_to_raw_frame, CancellationToken},
    error::ServerError,
    machine::{Clock, FrameSink},
    serialized::{HubProtocol, SerializedHubMessage, ServerHubMessage},
};

/// Server-side async message buffer implementing ASP.NET Core SignalR stateful reconnect
/// (`Ack` / `Sequence` / bounded backpressure / reconnect replay).
pub struct ServerMessageBuffer {
    inner: StatefulMessageBuffer,
    protocol: Arc<dyn HubProtocol>,
    buffer_limit: usize,
    ack_timeout: Duration,
    clock: Arc<dyn Clock>,
    received_count: u64,
    last_acked_received: u64,
}

fn message_type_of(message: &ServerHubMessage) -> MessageType {
    match message {
        ServerHubMessage::Invocation { .. } => MessageType::Invocation,
        ServerHubMessage::StreamItem { .. } => MessageType::StreamItem,
        ServerHubMessage::Completion { .. } => MessageType::Completion,
        ServerHubMessage::Ping => MessageType::Ping,
        ServerHubMessage::Close { .. } => MessageType::Close,
        ServerHubMessage::Ack { .. } => MessageType::Ack,
        ServerHubMessage::Sequence { .. } => MessageType::Sequence,
    }
}

fn bytes_to_serialized_frame(bytes: Bytes, transfer_format: TransferFormat) -> SerializedFrame {
    match transfer_format {
        TransferFormat::Text => SerializedFrame::Text(bytes),
        #[cfg(feature = "messagepack")]
        TransferFormat::Binary => SerializedFrame::Binary(bytes),
        #[cfg(not(feature = "messagepack"))]
        TransferFormat::Binary => SerializedFrame::Text(bytes),
    }
}

impl ServerMessageBuffer {
    /// Creates a new [`ServerMessageBuffer`] with the configured byte `buffer_limit`.
    pub fn new(
        protocol: Arc<dyn HubProtocol>,
        buffer_limit: usize,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ServerError> {
        Ok(Self {
            inner: StatefulMessageBuffer::new(buffer_limit)?,
            protocol,
            buffer_limit,
            ack_timeout: Duration::from_secs(30),
            clock,
            received_count: 0,
            last_acked_received: 0,
        })
    }

    /// Configures the ack / resend backpressure timeout.
    pub fn with_ack_timeout(mut self, timeout: Duration) -> Self {
        self.ack_timeout = timeout;
        self
    }

    /// Returns the configured buffer byte limit.
    pub fn buffer_limit(&self) -> usize {
        self.buffer_limit
    }

    /// Writes a [`ServerHubMessage`] through the buffer to `sink`, applying backpressure if the
    /// unacknowledged buffer is full.
    pub fn write_message<'a>(
        &'a mut self,
        message: &'a ServerHubMessage,
        sink: &'a dyn FrameSink,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            let _ = self.clock.now_epoch_ms();
            let bytes = self.protocol.get_message_bytes(message)?;
            let transfer_format = self.protocol.transfer_format();
            let msg_type = message_type_of(message);
            if let ServerHubMessage::Ack { sequence_id } = message {
                self.last_acked_received = self.last_acked_received.max(*sequence_id);
            }
            let serialized = bytes_to_serialized_frame(bytes.clone(), transfer_format);
            match self.inner.track(msg_type, serialized)? {
                TrackResult::Backpressured => Err(ServerError::Io(
                    "Stateful reconnect message buffer limit reached.".to_string(),
                )),
                TrackResult::Bypass | TrackResult::Buffered(_) | TrackResult::Held(_) => {
                    let frame = bytes_to_raw_frame(bytes.to_vec(), transfer_format)?;
                    sink.send_frame(frame).await
                }
            }
        })
    }

    /// Writes a pre-serialized [`SerializedHubMessage`] through the buffer to `sink`.
    pub fn write_serialized<'a>(
        &'a mut self,
        message: &'a SerializedHubMessage,
        sink: &'a dyn FrameSink,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            let bytes = message.get_serialized_message(self.protocol.as_ref())?;
            let transfer_format = self.protocol.transfer_format();
            let msg_type = message
                .message()
                .map(message_type_of)
                .unwrap_or(MessageType::Invocation);
            let serialized = bytes_to_serialized_frame(bytes.clone(), transfer_format);
            match self.inner.track(msg_type, serialized)? {
                TrackResult::Backpressured => Err(ServerError::Io(
                    "Stateful reconnect message buffer limit reached.".to_string(),
                )),
                TrackResult::Bypass | TrackResult::Buffered(_) | TrackResult::Held(_) => {
                    let frame = bytes_to_raw_frame(bytes.to_vec(), transfer_format)?;
                    sink.send_frame(frame).await
                }
            }
        })
    }

    /// Processes an incoming client `Ack` message (`sequence_id`), releasing acknowledged entries
    /// and unblocking backpressured writers.
    pub fn ack<'a>(&'a mut self, sequence_id: u64) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.inner.acknowledge(sequence_id)?;
            Ok(())
        })
    }

    /// Processes an incoming client `Sequence` message (`sequence_id`), validating `sequence_id > 0`.
    pub fn on_sequence(&mut self, sequence_id: i64) -> Result<(), ServerError> {
        if sequence_id <= 0 {
            return Err(ServerError::Protocol(ProtocolError::protocol(
                "Sequence ID must be greater than zero.",
            )));
        }
        let seq = u64::try_from(sequence_id).map_err(|_| {
            ServerError::Protocol(ProtocolError::protocol(
                "Sequence ID must be greater than zero.",
            ))
        })?;
        if seq > self.received_count.saturating_add(1) {
            return Err(ServerError::Protocol(ProtocolError::protocol(format!(
                "Sequence ID {seq} is larger than the expected next sequence {}.",
                self.received_count.saturating_add(1)
            ))));
        }
        let _ = self.inner.disconnected();
        self.inner.reset_incoming_sequence(seq)?;
        Ok(())
    }

    /// Replays all unacknowledged messages to `new_sink` after a stateful reconnect, starting with
    /// a `Sequence` message.
    pub fn resend<'a>(
        &'a mut self,
        new_sink: &'a dyn FrameSink,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            let (start_seq, frames) = self.inner.begin_resend()?;
            let transfer_format = self.protocol.transfer_format();
            let seq_msg = ServerHubMessage::Sequence {
                sequence_id: start_seq,
            };
            let seq_bytes = match self.protocol.get_message_bytes(&seq_msg) {
                Ok(b) => b,
                Err(err) => {
                    let _ = self.inner.finish_resend(false);
                    return Err(err);
                }
            };
            let seq_frame = bytes_to_raw_frame(seq_bytes.to_vec(), transfer_format)?;
            if let Err(err) = new_sink.send_frame(seq_frame).await {
                let _ = self.inner.finish_resend(false);
                return Err(err);
            }
            for buffered in frames {
                if cancel.is_cancelled() {
                    let _ = self.inner.finish_resend(false);
                    return Err(ServerError::Cancelled);
                }
                let frame = bytes_to_raw_frame(buffered.payload.bytes().to_vec(), transfer_format)?;
                if let Err(err) = new_sink.send_frame(frame).await {
                    let _ = self.inner.finish_resend(false);
                    return Err(err);
                }
            }
            self.inner.finish_resend(true)?;
            Ok(())
        })
    }

    /// Evaluates whether an automatic periodic `Ack` should be emitted for received trackable
    /// messages.
    pub fn should_send_ack(&self) -> Option<u64> {
        if self.received_count > self.last_acked_received {
            Some(self.received_count)
        } else {
            None
        }
    }

    /// Records receipt of a trackable inbound hub message.
    pub fn record_inbound_message(&mut self) {
        let _ = self.inner.should_process(MessageType::Invocation);
        self.received_count = self.received_count.saturating_add(1);
    }
}
