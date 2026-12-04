//! Hub method dispatcher (`HubDispatcher` & `DefaultHubDispatcher`).

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync};

use crate::{
    activity::HubActivityObserver,
    auth::{AuthorizationPolicyProvider, HubAuthorizationService},
    connection::HubConnectionContext,
    error::ServerError,
    filter::HubFilter,
    hub::{Hub, HubActivator, HubDescriptor, ServiceProvider},
    lifetime::HubLifetimeManager,
    machine::ServerAction,
    options::HubOptions,
};

/// Dispatches decoded hub protocol actions to hub methods and lifecycle hooks (ASP.NET Core
/// `HubDispatcher<THub>`).
pub trait HubDispatcher: MaybeSendSync {
    /// Invokes the hub's `on_connected` hook (through any configured [`HubFilter`]s).
    fn on_connected<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Invokes the hub's `on_disconnected` hook (through any configured [`HubFilter`]s).
    fn on_disconnected<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
        error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Invokes the hub's `on_authentication_refreshed` hook.
    fn on_authentication_refreshed<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Dispatches a single [`ServerAction`] produced by [`crate::ConnectionMachine`].
    fn dispatch_action<'a>(
        &'a self,
        connection: Arc<HubConnectionContext>,
        action: ServerAction,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Returns the hub's [`HubDescriptor`].
    fn descriptor(&self) -> &HubDescriptor;
}

/// Default [`HubDispatcher`] implementing full ASP.NET Core SignalR dispatch semantics:
/// case-insensitive method lookup, filter chaining, method authorization, parallel invocation
/// limits, streaming, client results, and activity spans.
pub struct DefaultHubDispatcher<H: Hub> {
    descriptor: Arc<HubDescriptor>,
    activator: Arc<dyn HubActivator<H>>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    options: HubOptions,
    services: Arc<ServiceProvider>,
    filters: Vec<Arc<dyn HubFilter>>,
    auth_service: Option<Arc<dyn HubAuthorizationService>>,
    policy_provider: Option<Arc<dyn AuthorizationPolicyProvider>>,
    activity_observer: Option<Arc<dyn HubActivityObserver>>,
}

impl<H: Hub> DefaultHubDispatcher<H> {
    /// Creates a new [`DefaultHubDispatcher`].
    pub fn new(
        descriptor: Arc<HubDescriptor>,
        activator: Arc<dyn HubActivator<H>>,
        lifetime_manager: Arc<dyn HubLifetimeManager>,
        options: HubOptions,
        services: Arc<ServiceProvider>,
    ) -> Self {
        let filters = options.hub_filters.clone();
        Self {
            descriptor,
            activator,
            lifetime_manager,
            options,
            services,
            filters,
            auth_service: None,
            policy_provider: None,
            activity_observer: None,
        }
    }

    /// Attaches an authorization service and policy provider for hub method authorization.
    pub fn with_authorization(
        mut self,
        auth_service: Arc<dyn HubAuthorizationService>,
        policy_provider: Arc<dyn AuthorizationPolicyProvider>,
    ) -> Self {
        self.auth_service = Some(auth_service);
        self.policy_provider = Some(policy_provider);
        self
    }

    /// Attaches a [`HubActivityObserver`] to capture tracing/activity spans.
    pub fn with_activity_observer(mut self, observer: Arc<dyn HubActivityObserver>) -> Self {
        self.activity_observer = Some(observer);
        self
    }

    /// Returns the dispatcher's [`HubOptions`].
    pub fn options(&self) -> &HubOptions {
        &self.options
    }

    /// Returns the configured [`HubLifetimeManager`].
    pub fn lifetime_manager(&self) -> &Arc<dyn HubLifetimeManager> {
        &self.lifetime_manager
    }
}

impl<H: Hub> HubDispatcher for DefaultHubDispatcher<H> {
    fn on_connected<'a>(
        &'a self,
        _connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        let _ = (&self.activator, &self.services, &self.filters);
        Box::pin(async move { todo!("Wave 2 (server-core): DefaultHubDispatcher::on_connected") })
    }

    fn on_disconnected<'a>(
        &'a self,
        _connection: Arc<HubConnectionContext>,
        _error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubDispatcher::on_disconnected") },
        )
    }

    fn on_authentication_refreshed<'a>(
        &'a self,
        _connection: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            todo!("Wave 2 (server-core): DefaultHubDispatcher::on_authentication_refreshed")
        })
    }

    fn dispatch_action<'a>(
        &'a self,
        _connection: Arc<HubConnectionContext>,
        _action: ServerAction,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(
            async move { todo!("Wave 2 (server-core): DefaultHubDispatcher::dispatch_action") },
        )
    }

    fn descriptor(&self) -> &HubDescriptor {
        &self.descriptor
    }
}
