//! Runtime-agnostic [`ConnectionHandler`] boundary and [`HubConnectionHandler`].

use std::{pin::Pin, sync::Arc};

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, TransferFormat};
use futures_channel::mpsc;
use futures_core::Stream;

use crate::{
    auth::{ClaimsPrincipal, UserIdProvider},
    connection::{CancellationToken, FeatureCollection, HubConnectionContext},
    dispatcher::HubDispatcher,
    error::ServerError,
    lifetime::HubLifetimeManager,
    machine::{Clock, ConnectionMachine, ConnectionSnapshot, FrameSink, RawFrame, ServerAction},
    options::HubOptions,
    serialized::{HubProtocolResolver, ServerHubMessage},
};

/// Transport-level connection context handed by HTTP/WebSocket/SSE/LongPolling hosts (such as
/// `dxn-signalr-server-tokio`) to any [`ConnectionHandler`].
///
/// Pure `Http.Connections` tests in `dxn-signalr-server-tokio` use a lightweight mock
/// [`ConnectionHandler`] accepting this struct so Wave 2 (`server-tokio` and `server-core`) run in
/// parallel without circular dependencies.
pub struct TransportConnectionContext {
    /// Public SignalR connection ID.
    pub connection_id: String,
    /// Authenticated or anonymous principal bound to this connection.
    pub user: ClaimsPrincipal,
    /// Connection features (e.g. `HttpContextFeature`, `InherentKeepAliveFeature`,
    /// `ConnectionAuthenticationRefreshFeature`, `StatefulReconnectFeature`).
    pub features: Arc<FeatureCollection>,
    /// Outbound frame sink written by the application handler.
    pub sink: Arc<dyn FrameSink>,
    /// Inbound frame stream delivered from the transport.
    pub inbound: mpsc::Receiver<RawFrame>,
    /// Cancellation token triggered when the transport disconnects or aborts.
    pub connection_aborted: CancellationToken,
    /// Negotiated transfer format (`Text` or `Binary`).
    pub transfer_format: TransferFormat,
    /// Whether stateful reconnect is enabled for this connection.
    pub use_stateful_reconnect: bool,
}

/// Abstract connection application handler (ASP.NET Core `ConnectionHandler`).
///
/// Implemented by [`HubConnectionHandler`] in `dxn-signalr-server` and by lightweight mock
/// handlers in `dxn-signalr-server-tokio`'s transport/dispatcher unit tests.
pub trait ConnectionHandler: MaybeSendSync {
    /// Drives the full lifecycle of an accepted transport connection until completion or abort.
    fn on_connected<'a>(
        &'a self,
        connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
}

/// Top-level SignalR hub connection handler (ASP.NET Core `HubConnectionHandler<THub>`).
pub struct HubConnectionHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<dyn HubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
    clock: Arc<dyn Clock>,
}

impl HubConnectionHandler {
    /// Creates a new [`HubConnectionHandler`].
    pub fn new(
        dispatcher: Arc<dyn HubDispatcher>,
        lifetime_manager: Arc<dyn HubLifetimeManager>,
        protocol_resolver: Arc<dyn HubProtocolResolver>,
        user_id_provider: Arc<dyn UserIdProvider>,
        options: HubOptions,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            dispatcher,
            lifetime_manager,
            protocol_resolver,
            user_id_provider,
            options,
            clock,
        }
    }

    /// Returns the hub options governing this handler.
    pub fn options(&self) -> &HubOptions {
        &self.options
    }

    /// Returns the hub lifetime manager.
    pub fn lifetime_manager(&self) -> &Arc<dyn HubLifetimeManager> {
        &self.lifetime_manager
    }

    /// Returns the hub dispatcher.
    pub fn dispatcher(&self) -> &Arc<dyn HubDispatcher> {
        &self.dispatcher
    }
}

impl ConnectionHandler for HubConnectionHandler {
    fn on_connected<'a>(
        &'a self,
        mut connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let now_ms = self.clock.now_epoch_ms();
            let hub_conn = Arc::new(
                HubConnectionContext::new(
                    connection.connection_id.clone(),
                    connection.sink.clone(),
                    self.options.to_connection_options(),
                )
                .with_features(connection.features.clone()),
            );
            hub_conn.set_user(connection.user.clone());
            let user_id = self.user_id_provider.get_user_id(&hub_conn);
            hub_conn.set_user_identifier(user_id);

            let abort_target = hub_conn.clone();
            connection.connection_aborted.register(move || {
                abort_target.abort();
            });

            let mut machine = ConnectionMachine::new(
                ConnectionSnapshot::new(connection.connection_id, now_ms),
                self.options.clone(),
            );
            let mut lifetime_connected = false;
            let mut hub_connected = false;
            let mut disconnect_error: Option<ServerError> = None;
            let mut closed_cleanly = false;

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                let next_frame = futures_util::future::poll_fn(|cx| {
                    Pin::new(&mut connection.inbound).poll_next(cx)
                })
                .await;
                let Some(frame) = next_frame else {
                    break;
                };

                let was_handshaked = machine.snapshot().handshake_completed;
                let actions = machine.step_frame(frame, self.clock.now_epoch_ms())?;

                if !was_handshaked && machine.snapshot().handshake_completed {
                    if let Some(kind) = machine.snapshot().protocol {
                        let proto = self
                            .protocol_resolver
                            .get_protocol(
                                Some(kind.protocol_name()),
                                self.options.supported_protocols.as_deref(),
                            )?
                            .ok_or_else(|| {
                                ServerError::UnsupportedProtocol(kind.protocol_name().to_string())
                            })?;
                        hub_conn.set_protocol(proto);
                    }
                }

                let mut should_break = false;
                for action in actions {
                    let is_persist_after_handshake =
                        matches!(action, ServerAction::PersistSnapshot)
                            && !lifetime_connected
                            && machine.snapshot().handshake_completed;

                    if let ServerAction::CloseConnection {
                        error,
                        send_close_frame,
                        ..
                    } = action
                    {
                        if let Some(frame) = send_close_frame {
                            let _ = hub_conn.sink().send_frame(frame).await;
                        }
                        if let Some(err_text) = error {
                            disconnect_error = Some(ServerError::Internal(err_text));
                        }
                        closed_cleanly = true;
                        should_break = true;
                        break;
                    }

                    let dispatch_res = self
                        .dispatcher
                        .dispatch_action(hub_conn.clone(), action)
                        .await;
                    if let Err(err) = dispatch_res {
                        log::debug!("hub action error on '{}': {err}", hub_conn.connection_id());
                    }

                    if is_persist_after_handshake {
                        lifetime_connected = true;
                        if let Err(err) = self.lifetime_manager.on_connected(hub_conn.clone()).await
                        {
                            disconnect_error = Some(err);
                            should_break = true;
                            break;
                        }
                        hub_connected = true;
                        if let Err(err) = self.dispatcher.on_connected(hub_conn.clone()).await {
                            let close_msg = ServerHubMessage::Close {
                                error: Some(
                                    err.wire_message(self.options.detailed_errors_enabled()),
                                ),
                                allow_reconnect: false,
                            };
                            let _ = hub_conn
                                .write_message(&close_msg, &CancellationToken::none())
                                .await;
                            hub_conn.abort();
                            disconnect_error = Some(err);
                            should_break = true;
                            break;
                        }
                    }
                }

                if should_break {
                    break;
                }
            }

            if !closed_cleanly {
                if let Ok(eof_actions) = machine.step_disconnect(self.clock.now_epoch_ms()) {
                    for action in eof_actions {
                        if let ServerAction::CloseConnection {
                            error,
                            send_close_frame,
                            ..
                        } = action
                        {
                            if let Some(frame) = send_close_frame {
                                let _ = hub_conn.sink().send_frame(frame).await;
                            }
                            if disconnect_error.is_none() {
                                if let Some(err_text) = error {
                                    disconnect_error = Some(ServerError::Internal(err_text));
                                }
                            }
                        }
                    }
                }
            }

            if hub_connected {
                if let Err(err) = self
                    .dispatcher
                    .on_disconnected(hub_conn.clone(), disconnect_error)
                    .await
                {
                    log::debug!(
                        "hub on_disconnected error on '{}': {err}",
                        hub_conn.connection_id()
                    );
                }
            }
            if lifetime_connected {
                let _ = self
                    .lifetime_manager
                    .on_disconnected(hub_conn.clone())
                    .await;
            }
            Ok(())
        })
    }
}
