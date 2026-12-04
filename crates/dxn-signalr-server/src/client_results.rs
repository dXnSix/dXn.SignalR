//! Server-to-client invocation tracking (`ClientResultsManager`).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

use dxn_signalr_protocol::{OwnedCompletionOutcome, OwnedPayload};
use futures_channel::oneshot;

use crate::{
    clients::ReturnTypeDescriptor,
    connection::CancellationToken,
    error::{HubException, ServerError},
};

/// Tracks outstanding server-to-client `InvokeAsync` invocations awaiting a client `Completion`
/// message (ASP.NET Core `ClientResultsManager`).
#[derive(Default)]
pub struct ClientResultsManager {
    pending: Arc<Mutex<HashMap<String, PendingClientResult>>>,
}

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
        connection_id: String,
        invocation_id: String,
        return_type: ReturnTypeDescriptor,
        cancel: &CancellationToken,
    ) -> oneshot::Receiver<Result<OwnedPayload, ServerError>> {
        let (tx, rx) = oneshot::channel();
        if cancel.is_cancelled() {
            let _ = tx.send(Err(ServerError::Cancelled));
            return rx;
        }
        {
            let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            guard.insert(
                invocation_id.clone(),
                PendingClientResult {
                    connection_id,
                    return_type,
                    tx,
                },
            );
        }
        let pending = self.pending.clone();
        cancel.register(move || {
            let entry = pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&invocation_id);
            if let Some(entry) = entry {
                let _ = entry.tx.send(Err(ServerError::Cancelled));
            }
        });
        rx
    }

    /// Completes a pending invocation with `outcome`, validating that `connection_id` matches the
    /// connection that was originally invoked.
    pub fn try_complete_result(
        &self,
        connection_id: &str,
        invocation_id: &str,
        outcome: OwnedCompletionOutcome,
    ) -> Result<(), ServerError> {
        let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(existing) = guard.get(invocation_id) else {
            return Ok(());
        };
        if existing.connection_id != connection_id {
            return Err(ServerError::InvalidOperation(format!(
                "Connection ID '{connection_id}' is not valid for invocation ID '{invocation_id}'."
            )));
        }
        let Some(entry) = guard.remove(invocation_id) else {
            return Ok(());
        };
        drop(guard);

        let result = match outcome {
            OwnedCompletionOutcome::Result(payload) => Ok(payload),
            OwnedCompletionOutcome::Void => {
                serde_json::value::to_raw_value(&serde_json::Value::Null)
                    .map(OwnedPayload::Json)
                    .map_err(|e| ServerError::Internal(e.to_string()))
            }
            OwnedCompletionOutcome::Error(msg) => Err(ServerError::Hub(HubException::new(msg))),
        };
        let _ = entry.tx.send(result);
        Ok(())
    }

    /// Returns the expected [`ReturnTypeDescriptor`] for an active `invocation_id`.
    pub fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(invocation_id)
            .map(|p| p.return_type.clone())
    }

    /// Removes a pending invocation (e.g. on cancellation or send failure).
    pub fn remove_invocation(&self, invocation_id: &str) {
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(invocation_id);
    }

    /// Fails all pending invocations belonging to `connection_id` with
    /// [`ServerError::ConnectionClosed`].
    pub fn abort_connection(&self, connection_id: &str) {
        let to_abort: Vec<PendingClientResult> = {
            let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            let matching_ids: Vec<String> = guard
                .iter()
                .filter(|(_, entry)| entry.connection_id == connection_id)
                .map(|(id, _)| id.clone())
                .collect();
            matching_ids
                .into_iter()
                .filter_map(|id| guard.remove(&id))
                .collect()
        };
        for entry in to_abort {
            let _ = entry.tx.send(Err(ServerError::ConnectionClosed(
                connection_id.to_string(),
            )));
        }
    }
}

const _: fn() = || {
    let _ = std::any::type_name::<PendingClientResult>();
};
