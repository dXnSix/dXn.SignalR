//! SignalR group membership management (`GroupManager`, matching ASP.NET Core `IGroupManager`).

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync};

use crate::{error::ServerError, lifetime::HubLifetimeManager};

/// Manages connection membership in SignalR groups (ASP.NET Core `IGroupManager`).
pub trait GroupManager: MaybeSendSync {
    /// Adds `connection_id` to `group_name`.
    fn add_to_group<'a>(
        &'a self,
        connection_id: &'a str,
        group_name: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Removes `connection_id` from `group_name`.
    fn remove_from_group<'a>(
        &'a self,
        connection_id: &'a str,
        group_name: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>>;
}

/// Default [`GroupManager`] forwarding to a [`HubLifetimeManager`].
#[derive(Clone)]
pub struct DefaultGroupManager {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
}

impl DefaultGroupManager {
    /// Creates a [`DefaultGroupManager`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>) -> Self {
        Self { lifetime_manager }
    }
}

impl GroupManager for DefaultGroupManager {
    fn add_to_group<'a>(
        &'a self,
        connection_id: &'a str,
        group_name: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .add_to_group(connection_id, group_name)
    }

    fn remove_from_group<'a>(
        &'a self,
        connection_id: &'a str,
        group_name: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .remove_from_group(connection_id, group_name)
    }
}
