//! Server-to-client invocation tracking (`ClientResultsManager`).

use std::{collections::HashMap, sync::Mutex};

use dxn_signalr_protocol::{OwnedCompletionOutcome, OwnedPayload};
use futures_channel::oneshot;

use crate::{clients::ReturnTypeDescriptor, connection::CancellationToken, error::ServerError};

/// Tracks outstanding server-to-client `InvokeAsync` invocations awaiting a client `Completion`
/// message (ASP.NET Core `ClientResultsManager`).
#[derive(Default)]
pub struct ClientResultsManager {
    pending: Mutex<HashMap<String, PendingClientResult>>,
}

#[allow(dead_code)]
struct PendingClientResult {
    connection_id: String,
    return_type: ReturnTypeDescriptor,
    tx: oneshot::Sender<Result<OwnedPayload, ServerError>>,
}

impl ClientResultsManager {
    /// Creates an empty [`ClientResultsManager`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a pending server-to-client invocation and returns a oneshot receiver for its
    /// [`OwnedPayload`] result.
    pub fn add_invocation(
        &self,
        _connection_id: String,
        _invocation_id: String,
        _return_type: ReturnTypeDescriptor,
        _cancel: &CancellationToken,
    ) -> oneshot::Receiver<Result<OwnedPayload, ServerError>> {
        let _ = &self.pending;
        todo!("Wave 2 (server-core): ClientResultsManager::add_invocation")
    }

    /// Completes a pending invocation with `outcome`, validating that `connection_id` matches the
    /// connection that was originally invoked.
    pub fn try_complete_result(
        &self,
        _connection_id: &str,
        _invocation_id: &str,
        _outcome: OwnedCompletionOutcome,
    ) -> Result<(), ServerError> {
        todo!("Wave 2 (server-core): ClientResultsManager::try_complete_result")
    }

    /// Returns the expected [`ReturnTypeDescriptor`] for an active `invocation_id`.
    pub fn try_get_return_type(&self, _invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        todo!("Wave 2 (server-core): ClientResultsManager::try_get_return_type")
    }

    /// Removes a pending invocation (e.g. on cancellation or send failure).
    pub fn remove_invocation(&self, _invocation_id: &str) {
        todo!("Wave 2 (server-core): ClientResultsManager::remove_invocation")
    }

    /// Fails all pending invocations belonging to `connection_id` with
    /// [`ServerError::ConnectionClosed`].
    pub fn abort_connection(&self, _connection_id: &str) {
        todo!("Wave 2 (server-core): ClientResultsManager::abort_connection")
    }
}

const _: fn() = || {
    let _ = std::any::type_name::<PendingClientResult>();
};
