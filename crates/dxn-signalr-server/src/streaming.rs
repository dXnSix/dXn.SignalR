//! Server-to-client and client-to-server streaming primitives (`StreamTracker`, `ServerStream`,
//! `ClientStreamReceiver`).

use std::{
    any::TypeId,
    collections::HashMap,
    pin::Pin,
    sync::{Arc, Mutex},
};

use dxn_signalr_protocol::{BoxFuture, MaybeSend, OwnedPayload};
use futures_channel::mpsc;
use futures_core::Stream;

use crate::{error::ServerError, serialized::EncodedArg};

/// Boxed runtime-agnostic server-to-client stream returned by streaming hub methods.
#[cfg(not(target_arch = "wasm32"))]
pub type ServerStream = Pin<Box<dyn Stream<Item = Result<EncodedArg, ServerError>> + Send>>;

/// Boxed runtime-agnostic server-to-client stream (single-threaded on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub type ServerStream = Pin<Box<dyn Stream<Item = Result<EncodedArg, ServerError>>>>;

/// Describes the expected item type and target receiver kind of an upload stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamItemDescriptor {
    /// Expected item Rust [`TypeId`].
    pub item_type_id: TypeId,
    /// Human-readable item type name.
    pub item_type_name: &'static str,
    /// Expected target receiver kind (e.g. `"ChannelReader"` vs `"Stream"`).
    pub target_type_name: &'static str,
}

impl StreamItemDescriptor {
    /// Creates a [`StreamItemDescriptor`] for item type `T`.
    pub fn of<T: 'static>(target_type_name: &'static str) -> Self {
        Self {
            item_type_id: TypeId::of::<T>(),
            item_type_name: std::any::type_name::<T>(),
            target_type_name,
        }
    }
}

/// Receiver end of a client-to-server upload stream handed to a hub method.
pub struct ClientStreamReceiver {
    stream_id: String,
    rx: mpsc::Receiver<Result<OwnedPayload, ServerError>>,
}

impl ClientStreamReceiver {
    /// Creates a receiver for `stream_id`.
    pub fn new(stream_id: String, rx: mpsc::Receiver<Result<OwnedPayload, ServerError>>) -> Self {
        Self { stream_id, rx }
    }

    /// Returns the wire stream ID.
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// Consumes this receiver into its underlying `futures_channel::mpsc::Receiver`.
    pub fn into_inner(self) -> mpsc::Receiver<Result<OwnedPayload, ServerError>> {
        self.rx
    }
}

/// Tracks active client-to-server upload streams for a single connection, enforcing bounded buffer
/// capacity and unique stream IDs (ASP.NET Core `StreamTracker`).
pub struct StreamTracker {
    stream_buffer_capacity: usize,
    streams: Mutex<HashMap<String, TrackedStream>>,
}

#[allow(dead_code)]
struct TrackedStream {
    descriptor: StreamItemDescriptor,
    tx: mpsc::Sender<Result<OwnedPayload, ServerError>>,
}

impl StreamTracker {
    /// Creates a new [`StreamTracker`] with the configured per-stream buffer capacity.
    pub fn new(stream_buffer_capacity: usize) -> Self {
        Self {
            stream_buffer_capacity: stream_buffer_capacity.max(1),
            streams: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the configured per-stream buffer capacity.
    pub fn stream_buffer_capacity(&self) -> usize {
        self.stream_buffer_capacity
    }

    /// Registers a new upload stream with `stream_id`, returning an independent
    /// [`ClientStreamReceiver`] or [`ServerError::DuplicateStreamId`] if `stream_id` is active.
    pub fn add_stream(
        &self,
        _stream_id: String,
        _descriptor: StreamItemDescriptor,
    ) -> Result<ClientStreamReceiver, ServerError> {
        let _ = (&self.streams, self.stream_buffer_capacity);
        todo!("Wave 2 (server-core): StreamTracker::add_stream")
    }

    /// Pushes an incoming [`OwnedPayload`] item into `stream_id`, respecting backpressure.
    pub fn write_item<'a>(
        &'a self,
        _stream_id: &'a str,
        _item: OwnedPayload,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move { todo!("Wave 2 (server-core): StreamTracker::write_item") })
    }

    /// Completes (and removes) `stream_id`, optionally terminating it with a client error.
    pub fn complete(&self, _stream_id: &str, _error: Option<String>) -> Result<(), ServerError> {
        todo!("Wave 2 (server-core): StreamTracker::complete")
    }

    /// Completes all active streams (e.g. on connection close or hub method completion).
    pub fn complete_all(&self, _error: Option<String>) {
        todo!("Wave 2 (server-core): StreamTracker::complete_all")
    }

    /// Returns the [`StreamItemDescriptor`] for an active `stream_id`, if present.
    pub fn get_item_descriptor(&self, _stream_id: &str) -> Option<StreamItemDescriptor> {
        todo!("Wave 2 (server-core): StreamTracker::get_item_descriptor")
    }

    /// Returns the number of currently active upload streams.
    pub fn active_count(&self) -> usize {
        self.streams.lock().map(|g| g.len()).unwrap_or(0)
    }
}

/// Ensures `ClientStreamReceiver` satisfies `MaybeSend`.
const _: fn() = || {
    fn assert_maybe_send<T: MaybeSend>() {}
    assert_maybe_send::<ClientStreamReceiver>();
    let _ = std::any::type_name::<Arc<StreamTracker>>();
    let _ = std::any::type_name::<TrackedStream>();
};
