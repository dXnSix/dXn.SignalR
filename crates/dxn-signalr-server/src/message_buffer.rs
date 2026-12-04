//! Server-side stateful reconnect message buffer (`ServerMessageBuffer`), mirroring ASP.NET Core's
//! `MessageBuffer` (backpressure, ack-driven trimming, reconnect resend, and sequence validation).

use std::{sync::Arc, time::Duration};

use dxn_signalr_protocol::{BoxFuture, StatefulMessageBuffer};

use crate::{
    connection::CancellationToken,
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
        _message: &'a ServerHubMessage,
        _sink: &'a dyn FrameSink,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        let _ = (&self.inner, &self.protocol, &self.clock);
        Box::pin(async move { todo!("Wave 2 (server-core): ServerMessageBuffer::write_message") })
    }

    /// Writes a pre-serialized [`SerializedHubMessage`] through the buffer to `sink`.
    pub fn write_serialized<'a>(
        &'a mut self,
        _message: &'a SerializedHubMessage,
        _sink: &'a dyn FrameSink,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): ServerMessageBuffer::write_serialized") },
        )
    }

    /// Processes an incoming client `Ack` message (`sequence_id`), releasing acknowledged entries
    /// and unblocking backpressured writers.
    pub fn ack<'a>(&'a mut self, _sequence_id: u64) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move { todo!("Wave 2 (server-core): ServerMessageBuffer::ack") })
    }

    /// Processes an incoming client `Sequence` message (`sequence_id`), validating `sequence_id > 0`.
    pub fn on_sequence(&mut self, _sequence_id: i64) -> Result<(), ServerError> {
        todo!("Wave 2 (server-core): ServerMessageBuffer::on_sequence")
    }

    /// Replays all unacknowledged messages to `new_sink` after a stateful reconnect, starting with
    /// a `Sequence` message.
    pub fn resend<'a>(
        &'a mut self,
        _new_sink: &'a dyn FrameSink,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move { todo!("Wave 2 (server-core): ServerMessageBuffer::resend") })
    }

    /// Evaluates whether an automatic periodic `Ack` should be emitted for received trackable
    /// messages.
    pub fn should_send_ack(&self) -> Option<u64> {
        todo!("Wave 2 (server-core): ServerMessageBuffer::should_send_ack")
    }

    /// Records receipt of a trackable inbound hub message.
    pub fn record_inbound_message(&mut self) {
        todo!("Wave 2 (server-core): ServerMessageBuffer::record_inbound_message")
    }
}
