//! Caller context (`HubCallerContext`) and out-of-band hub context (`HubContext`, `TypedHubContext`).

use std::{collections::BTreeMap, marker::PhantomData, sync::Arc};

use crate::{
    auth::ClaimsPrincipal,
    clients::{DefaultHubClients, HubClients, TypedClient, TypedHubClients},
    connection::{CancellationToken, FeatureCollection, HttpContextFeature, HubConnectionContext},
    groups::{DefaultGroupManager, GroupManager},
    lifetime::HubLifetimeManager,
};

/// Context for the client currently invoking a hub method or lifecycle hook (ASP.NET Core
/// `HubCallerContext`).
#[derive(Clone, Debug)]
pub struct HubCallerContext {
    connection: Arc<HubConnectionContext>,
}

impl HubCallerContext {
    /// Creates a [`HubCallerContext`] wrapping `connection`.
    pub fn new(connection: Arc<HubConnectionContext>) -> Self {
        Self { connection }
    }

    /// Returns the caller's connection identifier.
    pub fn connection_id(&self) -> &str {
        self.connection.connection_id()
    }

    /// Returns the caller's resolved user identifier, if any.
    pub fn user_identifier(&self) -> Option<String> {
        self.connection.user_identifier()
    }

    /// Returns the caller's current [`ClaimsPrincipal`].
    pub fn user(&self) -> ClaimsPrincipal {
        self.connection.user()
    }

    /// Returns a snapshot of per-connection key-value items.
    pub fn items(&self) -> BTreeMap<String, serde_json::Value> {
        self.connection.items_snapshot()
    }

    /// Sets a key-value entry in per-connection items.
    pub fn set_item(&self, key: impl Into<String>, value: serde_json::Value) {
        self.connection.set_item(key, value);
    }

    /// Reads a key-value entry from per-connection items.
    pub fn get_item(&self, key: &str) -> Option<serde_json::Value> {
        self.connection.get_item(key)
    }

    /// Returns the connection's [`FeatureCollection`].
    pub fn features(&self) -> &Arc<FeatureCollection> {
        self.connection.features()
    }

    /// Returns the attached [`HttpContextFeature`], if any (ASP.NET Core `GetHttpContext()`).
    pub fn get_http_context(&self) -> Option<Arc<HttpContextFeature>> {
        self.connection.get_http_context()
    }

    /// Returns a [`CancellationToken`] that fires when the caller disconnects or is aborted.
    pub fn connection_aborted(&self) -> CancellationToken {
        self.connection.connection_aborted()
    }

    /// Immediately aborts the caller's connection.
    pub fn abort(&self) {
        self.connection.abort();
    }

    /// Accesses the underlying [`HubConnectionContext`].
    pub fn connection(&self) -> &Arc<HubConnectionContext> {
        &self.connection
    }
}

/// Out-of-band hub context allowing background tasks or HTTP handlers to push messages to hub
/// clients and manage groups (ASP.NET Core `IHubContext<THub>`).
pub struct HubContext<H = ()> {
    clients: Arc<dyn HubClients>,
    groups: Arc<dyn GroupManager>,
    _hub: PhantomData<fn() -> H>,
}

impl<H> Clone for HubContext<H> {
    fn clone(&self) -> Self {
        Self {
            clients: self.clients.clone(),
            groups: self.groups.clone(),
            _hub: PhantomData,
        }
    }
}

impl<H> HubContext<H> {
    /// Creates a [`HubContext`] backed by `lifetime_manager`.
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>) -> Self {
        Self {
            clients: Arc::new(DefaultHubClients::new(lifetime_manager.clone())),
            groups: Arc::new(DefaultGroupManager::new(lifetime_manager)),
            _hub: PhantomData,
        }
    }

    /// Accesses [`HubClients`] for broadcasting or invoking client methods.
    pub fn clients(&self) -> &Arc<dyn HubClients> {
        &self.clients
    }

    /// Accesses [`GroupManager`] for adding/removing connections from groups.
    pub fn groups(&self) -> &Arc<dyn GroupManager> {
        &self.groups
    }
}

/// Strongly-typed out-of-band hub context (ASP.NET Core `IHubContext<THub, TClient>`).
pub struct TypedHubContext<H, C: TypedClient> {
    clients: TypedHubClients<C>,
    groups: Arc<dyn GroupManager>,
    _hub: PhantomData<fn() -> H>,
}

impl<H, C: TypedClient> Clone for TypedHubContext<H, C> {
    fn clone(&self) -> Self {
        Self {
            clients: self.clients.clone(),
            groups: self.groups.clone(),
            _hub: PhantomData,
        }
    }
}

impl<H, C: TypedClient> TypedHubContext<H, C> {
    /// Creates a [`TypedHubContext`] backed by `lifetime_manager`.
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>) -> Self {
        Self {
            clients: TypedHubClients::new(Arc::new(DefaultHubClients::new(
                lifetime_manager.clone(),
            ))),
            groups: Arc::new(DefaultGroupManager::new(lifetime_manager)),
            _hub: PhantomData,
        }
    }

    /// Accesses strongly-typed [`TypedHubClients`].
    pub fn clients(&self) -> &TypedHubClients<C> {
        &self.clients
    }

    /// Accesses [`GroupManager`].
    pub fn groups(&self) -> &Arc<dyn GroupManager> {
        &self.groups
    }
}
