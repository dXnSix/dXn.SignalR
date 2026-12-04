//! Hub lifetime manager abstraction (`HubLifetimeManager`) and in-memory default
//! (`DefaultHubLifetimeManager`).

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, OwnedCompletionOutcome, OwnedPayload};

use crate::{
    client_results::ClientResultsManager,
    clients::ReturnTypeDescriptor,
    connection::{CancellationToken, HubConnectionContext, HubConnectionStore, HubGroupList},
    error::ServerError,
    serialized::EncodedArg,
};

/// Frozen runtime-agnostic lifetime manager contract (`context.md` §3.3), matching ASP.NET Core's
/// `HubLifetimeManager<THub>`.
///
/// Implemented in-memory by [`DefaultHubLifetimeManager`] and across Durable Object shards in
/// `dxn-signalr-cloudflare`.
pub trait HubLifetimeManager: MaybeSendSync {
    /// Registers a newly connected hub connection.
    fn on_connected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Unregisters a disconnected hub connection and cleans up groups and pending client results.
    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connected clients.
    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connected clients except `excluded`.
    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to a single connection.
    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to the specified list of connections.
    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connections in `group`.
    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connections in `group` except `excluded`.
    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connections in any of `groups`.
    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connections belonging to `user_id`.
    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Sends `method(args)` to all connections belonging to any of `user_ids`.
    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Adds `conn_id` to `group`.
    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Removes `conn_id` from `group`.
    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Invokes `method(args)` on `conn_id` and awaits a client return value (`ISingleClientProxy`).
    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>>;
    /// Delivers a client's [`OwnedCompletionOutcome`] for an outstanding server-to-client call.
    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
    /// Looks up the expected [`ReturnTypeDescriptor`] for an active server-to-client invocation.
    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor>;

    // ---- Cancellation-aware convenience methods (defaulting to the frozen 16 methods) ----

    /// Cancellation-aware variant of [`HubLifetimeManager::send_all`].
    fn send_all_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_all(method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_all_except`].
    fn send_all_except_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_all_except(method, args, excluded).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_connection`].
    fn send_connection_with_cancellation<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_connection(conn_id, method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_connections`].
    fn send_connections_with_cancellation<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_connections(conn_ids, method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_group`].
    fn send_group_with_cancellation<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_group(group, method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_group_except`].
    fn send_group_except_with_cancellation<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_group_except(group, method, args, excluded).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_groups`].
    fn send_groups_with_cancellation<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_groups(groups, method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_user`].
    fn send_user_with_cancellation<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_user(user_id, method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::send_users`].
    fn send_users_with_cancellation<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_users(user_ids, method, args).await
        })
    }

    /// Cancellation-aware variant of [`HubLifetimeManager::invoke_connection`].
    fn invoke_connection_with_cancellation<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Hub(crate::HubException::new(
                    "Client didn't provide a result.",
                )));
            }
            self.invoke_connection(conn_id, method, args).await
        })
    }
}

/// Default single-node in-memory [`HubLifetimeManager`] matching ASP.NET Core's
/// `DefaultHubLifetimeManager<THub>`.
#[derive(Default)]
pub struct DefaultHubLifetimeManager {
    connections: HubConnectionStore,
    groups: HubGroupList,
    client_results: ClientResultsManager,
}

impl DefaultHubLifetimeManager {
    /// Creates a new empty [`DefaultHubLifetimeManager`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Accesses the internal connection store.
    pub fn connections(&self) -> &HubConnectionStore {
        &self.connections
    }

    /// Accesses the internal group list.
    pub fn groups(&self) -> &HubGroupList {
        &self.groups
    }

    /// Accesses the internal client-results tracker.
    pub fn client_results(&self) -> &ClientResultsManager {
        &self.client_results
    }
}

impl HubLifetimeManager for DefaultHubLifetimeManager {
    fn on_connected<'a>(
        &'a self,
        _conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::on_connected") },
        )
    }

    fn on_disconnected<'a>(
        &'a self,
        _conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::on_disconnected")
        })
    }

    fn send_all<'a>(
        &'a self,
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_all") })
    }

    fn send_all_except<'a>(
        &'a self,
        _method: &'a str,
        _args: &'a [EncodedArg],
        _excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_all_except")
        })
    }

    fn send_connection<'a>(
        &'a self,
        _conn_id: &'a str,
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_connection")
        })
    }

    fn send_connections<'a>(
        &'a self,
        _conn_ids: &'a [String],
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_connections")
        })
    }

    fn send_group<'a>(
        &'a self,
        _group: &'a str,
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_group") },
        )
    }

    fn send_group_except<'a>(
        &'a self,
        _group: &'a str,
        _method: &'a str,
        _args: &'a [EncodedArg],
        _excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_group_except")
        })
    }

    fn send_groups<'a>(
        &'a self,
        _groups: &'a [String],
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_groups") },
        )
    }

    fn send_user<'a>(
        &'a self,
        _user_id: &'a str,
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_user") })
    }

    fn send_users<'a>(
        &'a self,
        _user_ids: &'a [String],
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::send_users") },
        )
    }

    fn add_to_group<'a>(
        &'a self,
        _conn_id: &'a str,
        _group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubLifetimeManager::add_to_group") },
        )
    }

    fn remove_from_group<'a>(
        &'a self,
        _conn_id: &'a str,
        _group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::remove_from_group")
        })
    }

    fn invoke_connection<'a>(
        &'a self,
        _conn_id: &'a str,
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::invoke_connection")
        })
    }

    fn set_connection_result<'a>(
        &'a self,
        _conn_id: &'a str,
        _invocation_id: &'a str,
        _outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubLifetimeManager::set_connection_result")
        })
    }

    fn try_get_return_type(&self, _invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        todo!("Wave 2 (server-core): DefaultHubLifetimeManager::try_get_return_type")
    }
}
