//! Hub lifetime manager abstraction (`HubLifetimeManager`) and in-memory default
//! (`DefaultHubLifetimeManager`).

use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, OwnedCompletionOutcome, OwnedPayload};

use crate::{
    client_results::ClientResultsManager,
    clients::ReturnTypeDescriptor,
    connection::{CancellationToken, HubConnectionContext, HubConnectionStore, HubGroupList},
    error::ServerError,
    serialized::{EncodedArg, SerializedHubMessage, ServerHubMessage},
};

static NEXT_CLIENT_INVOCATION_ID: AtomicU64 = AtomicU64::new(1);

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

async fn broadcast_to_connections(
    connections: Vec<Arc<HubConnectionContext>>,
    method: &str,
    args: &[EncodedArg],
    cancel: &CancellationToken,
) -> Result<(), ServerError> {
    if cancel.is_cancelled() {
        return Err(ServerError::Cancelled);
    }
    if connections.is_empty() {
        return Ok(());
    }
    let message = SerializedHubMessage::from_message(ServerHubMessage::Invocation {
        invocation_id: None,
        target: method.to_string(),
        arguments: args.to_vec(),
    });
    for conn in connections {
        if cancel.is_cancelled() {
            return Err(ServerError::Cancelled);
        }
        // Per-recipient fault isolation: a single failing transport must never abort the fan-out.
        let _ = conn.write_serialized(&message, cancel).await;
    }
    Ok(())
}

impl HubLifetimeManager for DefaultHubLifetimeManager {
    fn on_connected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.connections.add(conn);
            Ok(())
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let cid = conn.connection_id();
            self.connections.remove(cid);
            self.groups.remove_disconnected_connection(cid);
            self.client_results.abort_connection(cid);
            Ok(())
        })
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let conns = self.connections.all();
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let excluded_set: HashSet<&str> = excluded.iter().map(String::as_str).collect();
            let conns: Vec<Arc<HubConnectionContext>> = self
                .connections
                .all()
                .into_iter()
                .filter(|c| !excluded_set.contains(c.connection_id()))
                .collect();
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let Some(conn) = self.connections.get(conn_id) else {
                return Ok(());
            };
            let msg = ServerHubMessage::Invocation {
                invocation_id: None,
                target: method.to_string(),
                arguments: args.to_vec(),
            };
            let _ = conn.write_message(&msg, &CancellationToken::none()).await;
            Ok(())
        })
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if self.connections.is_empty() || conn_ids.is_empty() {
                return Ok(());
            }
            let mut seen = HashSet::with_capacity(conn_ids.len());
            let mut targets = Vec::new();
            for id in conn_ids {
                if seen.insert(id.as_str()) {
                    if let Some(conn) = self.connections.get(id) {
                        targets.push(conn);
                    }
                }
            }
            broadcast_to_connections(targets, method, args, &CancellationToken::none()).await
        })
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let Some(members) = self.groups.get(group) else {
                return Ok(());
            };
            let conns: Vec<Arc<HubConnectionContext>> = members.into_values().collect();
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let Some(members) = self.groups.get(group) else {
                return Ok(());
            };
            let excluded_set: HashSet<&str> = excluded.iter().map(String::as_str).collect();
            let conns: Vec<Arc<HubConnectionContext>> = members
                .into_iter()
                .filter(|(id, _)| !excluded_set.contains(id.as_str()))
                .map(|(_, conn)| conn)
                .collect();
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut conns = Vec::new();
            for group in groups {
                if let Some(members) = self.groups.get(group) {
                    conns.extend(members.into_values());
                }
            }
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let conns: Vec<Arc<HubConnectionContext>> = self
                .connections
                .all()
                .into_iter()
                .filter(|c| c.user_identifier().as_deref() == Some(user_id))
                .collect();
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let user_set: HashSet<&str> = user_ids.iter().map(String::as_str).collect();
            let conns: Vec<Arc<HubConnectionContext>> = self
                .connections
                .all()
                .into_iter()
                .filter(|c| {
                    c.user_identifier()
                        .as_deref()
                        .is_some_and(|u| user_set.contains(u))
                })
                .collect();
            broadcast_to_connections(conns, method, args, &CancellationToken::none()).await
        })
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some(conn) = self.connections.get(conn_id) {
                self.groups.add(conn, group);
            }
            Ok(())
        })
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.groups.remove(conn_id, group);
            Ok(())
        })
    }

    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            self.invoke_connection_with_cancellation(
                conn_id,
                method,
                args,
                &CancellationToken::none(),
            )
            .await
        })
    }

    fn invoke_connection_with_cancellation<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            let conn = self.connections.get(conn_id).ok_or_else(|| {
                ServerError::Io(format!("Connection '{conn_id}' does not exist."))
            })?;
            let invocation_id = format!(
                "s-{}",
                NEXT_CLIENT_INVOCATION_ID.fetch_add(1, Ordering::SeqCst)
            );
            let rx = self.client_results.add_invocation(
                conn_id.to_string(),
                invocation_id.clone(),
                ReturnTypeDescriptor::of::<OwnedPayload>(),
                cancel,
            );
            let msg = ServerHubMessage::Invocation {
                invocation_id: Some(invocation_id.clone()),
                target: method.to_string(),
                arguments: args.to_vec(),
            };
            if let Err(err) = conn.write_message(&msg, cancel).await {
                self.client_results.remove_invocation(&invocation_id);
                return Err(err);
            }
            match rx.await {
                Ok(res) => res,
                Err(_) => Err(ServerError::ConnectionClosed(conn_id.to_string())),
            }
        })
    }

    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.client_results
                .try_complete_result(conn_id, invocation_id, outcome)
        })
    }

    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        self.client_results.try_get_return_type(invocation_id)
    }
}
