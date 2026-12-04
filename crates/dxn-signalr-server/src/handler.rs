//! Runtime-agnostic [`ConnectionHandler`] boundary and [`HubConnectionHandler`].

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, TransferFormat};
use futures_channel::mpsc;

use crate::{
    auth::{ClaimsPrincipal, UserIdProvider},
    connection::{CancellationToken, FeatureCollection},
    dispatcher::HubDispatcher,
    error::ServerError,
    lifetime::HubLifetimeManager,
    machine::{Clock, FrameSink, RawFrame},
    options::HubOptions,
    serialized::HubProtocolResolver,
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
        _connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        let _ = (&self.protocol_resolver, &self.user_id_provider, &self.clock);
        Box::pin(async move { todo!("Wave 2 (server-core): HubConnectionHandler::on_connected") })
    }
}
