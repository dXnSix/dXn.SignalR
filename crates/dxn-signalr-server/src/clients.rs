//! Client proxy traits and implementations (`ClientProxy`, `SingleClientProxy`, `HubClients`,
//! `HubCallerClients`, and strongly-typed `TypedClient` proxies).

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync, OwnedPayload};
use serde::de::DeserializeOwned;

use crate::{
    connection::CancellationToken, error::ServerError, lifetime::HubLifetimeManager,
    serialized::EncodedArg,
};

/// Describes the expected return type of an in-flight server-to-client `InvokeAsync` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReturnTypeDescriptor {
    /// Human-readable Rust type name (`std::any::type_name::<T>()`).
    pub type_name: &'static str,
    /// Optional runtime validator/decoder check for type-mismatch detection.
    pub type_id: std::any::TypeId,
}

impl ReturnTypeDescriptor {
    /// Creates a [`ReturnTypeDescriptor`] for Rust type `T`.
    pub fn of<T: 'static>() -> Self {
        Self {
            type_name: std::any::type_name::<T>(),
            type_id: std::any::TypeId::of::<T>(),
        }
    }
}

/// Sends fire-and-forget invocations to one or more SignalR clients (ASP.NET Core `IClientProxy`).
pub trait ClientProxy: MaybeSendSync {
    /// Invokes `method` with `args` on the target client(s).
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Invokes `method` with `args` respecting a [`CancellationToken`].
    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.send_core(method, args).await
        })
    }
}

/// Extension helpers on [`ClientProxy`].
pub trait ClientProxyExt: ClientProxy {
    /// Convenience method sending `args` to `method`.
    fn send<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.send_core(method, args)
    }
}

impl<T: ClientProxy + ?Sized> ClientProxyExt for T {}

/// Extends [`ClientProxy`] with server-to-client invocations that await a return value from a
/// single client (ASP.NET Core `ISingleClientProxy`).
pub trait SingleClientProxy: ClientProxy {
    /// Invokes `method` on the single target client and awaits its raw [`OwnedPayload`] result.
    fn invoke_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>>;

    /// Invokes `method` on the single target client with a [`CancellationToken`].
    fn invoke_core_with_cancellation<'a>(
        &'a self,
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
            self.invoke_core(method, args).await
        })
    }

    /// Upcasts this proxy to `Arc<dyn ClientProxy>` for typed client wrappers.
    fn as_client_proxy(&self) -> Arc<dyn ClientProxy>;
}

/// Extension helpers on [`SingleClientProxy`].
pub trait SingleClientProxyExt: SingleClientProxy {
    /// Invokes `method` on the single target client and decodes the return value into `T`.
    fn invoke<'a, T: DeserializeOwned + Send + 'static>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<T, ServerError>> {
        Box::pin(async move {
            let payload = self.invoke_core(method, args).await?;
            payload.decode::<T>().map_err(ServerError::from)
        })
    }

    /// Invokes `method` with a cancellation token and decodes the return value into `T`.
    fn invoke_with_cancellation<'a, T: DeserializeOwned + Send + 'static>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<T, ServerError>> {
        Box::pin(async move {
            let payload = self
                .invoke_core_with_cancellation(method, args, cancel)
                .await?;
            payload.decode::<T>().map_err(ServerError::from)
        })
    }
}

impl<T: SingleClientProxy + ?Sized> SingleClientProxyExt for T {}

/// Selects target clients for hub broadcasts (ASP.NET Core `IHubClients`).
pub trait HubClients: MaybeSendSync {
    /// Targets all connected clients.
    fn all(&self) -> Arc<dyn ClientProxy>;
    /// Targets all connected clients except `excluded_connection_ids`.
    fn all_except(&self, excluded_connection_ids: Vec<String>) -> Arc<dyn ClientProxy>;
    /// Targets a single connection (supporting `invoke` client results).
    fn client(&self, connection_id: String) -> Arc<dyn SingleClientProxy>;
    /// Targets multiple specific connections.
    fn clients(&self, connection_ids: Vec<String>) -> Arc<dyn ClientProxy>;
    /// Targets all connections in `group_name`.
    fn group(&self, group_name: String) -> Arc<dyn ClientProxy>;
    /// Targets all connections in `group_name` except `excluded_connection_ids`.
    fn group_except(
        &self,
        group_name: String,
        excluded_connection_ids: Vec<String>,
    ) -> Arc<dyn ClientProxy>;
    /// Targets all connections in any of `group_names`.
    fn groups(&self, group_names: Vec<String>) -> Arc<dyn ClientProxy>;
    /// Targets all connections associated with `user_id`.
    fn user(&self, user_id: String) -> Arc<dyn ClientProxy>;
    /// Targets all connections associated with any of `user_ids`.
    fn users(&self, user_ids: Vec<String>) -> Arc<dyn ClientProxy>;
}

/// Extends [`HubClients`] with caller-relative selectors (ASP.NET Core `IHubCallerClients`).
pub trait HubCallerClients: HubClients {
    /// Targets only the invoking client (supporting `invoke` client results).
    fn caller(&self) -> Arc<dyn SingleClientProxy>;
    /// Targets all clients except the invoking client.
    fn others(&self) -> Arc<dyn ClientProxy>;
    /// Targets all clients in `group_name` except the invoking client.
    fn others_in_group(&self, group_name: String) -> Arc<dyn ClientProxy>;
}

/// Trait implemented by strongly-typed client proxy structs generated by `#[hub_client]`.
pub trait TypedClient: Sized + MaybeSendSync {
    /// Wraps a multi-client [`ClientProxy`] (calling a result-returning method returns an error).
    fn from_client_proxy(proxy: Arc<dyn ClientProxy>) -> Self;
    /// Wraps a [`SingleClientProxy`] supporting both `send` and `invoke` methods.
    fn from_single_client_proxy(proxy: Arc<dyn SingleClientProxy>) -> Self;
}

/// Strongly-typed [`HubClients`] wrapper matching ASP.NET Core's `IHubClients<T>`.
pub struct TypedHubClients<C: TypedClient> {
    inner: Arc<dyn HubClients>,
    _marker: std::marker::PhantomData<fn() -> C>,
}

impl<C: TypedClient> Clone for TypedHubClients<C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<C: TypedClient> TypedHubClients<C> {
    /// Wraps an untyped [`HubClients`] instance.
    pub fn new(inner: Arc<dyn HubClients>) -> Self {
        Self {
            inner,
            _marker: std::marker::PhantomData,
        }
    }

    /// Targets all clients.
    pub fn all(&self) -> C {
        C::from_client_proxy(self.inner.all())
    }

    /// Targets all clients except `excluded`.
    pub fn all_except(&self, excluded: Vec<String>) -> C {
        C::from_client_proxy(self.inner.all_except(excluded))
    }

    /// Targets a single connection.
    pub fn client(&self, connection_id: impl Into<String>) -> C {
        C::from_single_client_proxy(self.inner.client(connection_id.into()))
    }

    /// Targets specific connections.
    pub fn clients(&self, connection_ids: Vec<String>) -> C {
        C::from_client_proxy(self.inner.clients(connection_ids))
    }

    /// Targets a group.
    pub fn group(&self, group_name: impl Into<String>) -> C {
        C::from_client_proxy(self.inner.group(group_name.into()))
    }

    /// Targets a group excluding specific connections.
    pub fn group_except(&self, group_name: impl Into<String>, excluded: Vec<String>) -> C {
        C::from_client_proxy(self.inner.group_except(group_name.into(), excluded))
    }

    /// Targets multiple groups.
    pub fn groups(&self, group_names: Vec<String>) -> C {
        C::from_client_proxy(self.inner.groups(group_names))
    }

    /// Targets a single user.
    pub fn user(&self, user_id: impl Into<String>) -> C {
        C::from_client_proxy(self.inner.user(user_id.into()))
    }

    /// Targets multiple users.
    pub fn users(&self, user_ids: Vec<String>) -> C {
        C::from_client_proxy(self.inner.users(user_ids))
    }
}

/// Strongly-typed [`HubCallerClients`] wrapper matching ASP.NET Core's `IHubCallerClients<T>`.
pub struct TypedHubCallerClients<C: TypedClient> {
    inner: Arc<dyn HubCallerClients>,
    _marker: std::marker::PhantomData<fn() -> C>,
}

impl<C: TypedClient> Clone for TypedHubCallerClients<C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<C: TypedClient> TypedHubCallerClients<C> {
    /// Wraps an untyped [`HubCallerClients`] instance.
    pub fn new(inner: Arc<dyn HubCallerClients>) -> Self {
        Self {
            inner,
            _marker: std::marker::PhantomData,
        }
    }

    /// Targets the invoking caller.
    pub fn caller(&self) -> C {
        C::from_single_client_proxy(self.inner.caller())
    }

    /// Targets all other clients.
    pub fn others(&self) -> C {
        C::from_client_proxy(self.inner.others())
    }

    /// Targets all other clients in `group_name`.
    pub fn others_in_group(&self, group_name: impl Into<String>) -> C {
        C::from_client_proxy(self.inner.others_in_group(group_name.into()))
    }

    /// Targets all clients.
    pub fn all(&self) -> C {
        C::from_client_proxy(self.inner.all())
    }

    /// Targets a single connection.
    pub fn client(&self, connection_id: impl Into<String>) -> C {
        C::from_single_client_proxy(self.inner.client(connection_id.into()))
    }

    /// Targets a group.
    pub fn group(&self, group_name: impl Into<String>) -> C {
        C::from_client_proxy(self.inner.group(group_name.into()))
    }
}

/// Proxy targeting all connected clients.
#[derive(Clone)]
pub struct AllClientProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
}

impl AllClientProxy {
    /// Creates an [`AllClientProxy`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>) -> Self {
        Self { lifetime_manager }
    }
}

impl ClientProxy for AllClientProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_all(method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_all_with_cancellation(method, args, cancel)
    }
}

/// Proxy targeting all connected clients except a set of connection IDs.
#[derive(Clone)]
pub struct AllClientsExceptProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    excluded_connection_ids: Vec<String>,
}

impl AllClientsExceptProxy {
    /// Creates an [`AllClientsExceptProxy`].
    pub fn new(
        lifetime_manager: Arc<dyn HubLifetimeManager>,
        excluded_connection_ids: Vec<String>,
    ) -> Self {
        Self {
            lifetime_manager,
            excluded_connection_ids,
        }
    }
}

impl ClientProxy for AllClientsExceptProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_all_except(method, args, &self.excluded_connection_ids)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_all_except_with_cancellation(
            method,
            args,
            &self.excluded_connection_ids,
            cancel,
        )
    }
}

/// Proxy targeting a single connection (supports both `send` and `invoke`).
#[derive(Clone)]
pub struct SingleClientProxyImpl {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    connection_id: String,
}

impl SingleClientProxyImpl {
    /// Creates a [`SingleClientProxyImpl`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, connection_id: String) -> Self {
        Self {
            lifetime_manager,
            connection_id,
        }
    }
}

impl ClientProxy for SingleClientProxyImpl {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_connection(&self.connection_id, method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_connection_with_cancellation(
            &self.connection_id,
            method,
            args,
            cancel,
        )
    }
}

impl SingleClientProxy for SingleClientProxyImpl {
    fn invoke_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        self.lifetime_manager
            .invoke_connection(&self.connection_id, method, args)
    }

    fn invoke_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        self.lifetime_manager.invoke_connection_with_cancellation(
            &self.connection_id,
            method,
            args,
            cancel,
        )
    }

    fn as_client_proxy(&self) -> Arc<dyn ClientProxy> {
        Arc::new(self.clone())
    }
}

/// Proxy targeting multiple specific connections.
#[derive(Clone)]
pub struct MultipleClientProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    connection_ids: Vec<String>,
}

impl MultipleClientProxy {
    /// Creates a [`MultipleClientProxy`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, connection_ids: Vec<String>) -> Self {
        Self {
            lifetime_manager,
            connection_ids,
        }
    }
}

impl ClientProxy for MultipleClientProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_connections(&self.connection_ids, method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_connections_with_cancellation(
            &self.connection_ids,
            method,
            args,
            cancel,
        )
    }
}

/// Proxy targeting a single group.
#[derive(Clone)]
pub struct GroupProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    group_name: String,
}

impl GroupProxy {
    /// Creates a [`GroupProxy`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, group_name: String) -> Self {
        Self {
            lifetime_manager,
            group_name,
        }
    }
}

impl ClientProxy for GroupProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_group(&self.group_name, method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_group_with_cancellation(&self.group_name, method, args, cancel)
    }
}

/// Proxy targeting a group excluding specific connection IDs.
#[derive(Clone)]
pub struct GroupExceptProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    group_name: String,
    excluded_connection_ids: Vec<String>,
}

impl GroupExceptProxy {
    /// Creates a [`GroupExceptProxy`].
    pub fn new(
        lifetime_manager: Arc<dyn HubLifetimeManager>,
        group_name: String,
        excluded_connection_ids: Vec<String>,
    ) -> Self {
        Self {
            lifetime_manager,
            group_name,
            excluded_connection_ids,
        }
    }
}

impl ClientProxy for GroupExceptProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_group_except(
            &self.group_name,
            method,
            args,
            &self.excluded_connection_ids,
        )
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_group_except_with_cancellation(
            &self.group_name,
            method,
            args,
            &self.excluded_connection_ids,
            cancel,
        )
    }
}

/// Proxy targeting multiple groups.
#[derive(Clone)]
pub struct MultipleGroupProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    group_names: Vec<String>,
}

impl MultipleGroupProxy {
    /// Creates a [`MultipleGroupProxy`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, group_names: Vec<String>) -> Self {
        Self {
            lifetime_manager,
            group_names,
        }
    }
}

impl ClientProxy for MultipleGroupProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_groups(&self.group_names, method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_groups_with_cancellation(&self.group_names, method, args, cancel)
    }
}

/// Proxy targeting all connections of a single user.
#[derive(Clone)]
pub struct UserProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    user_id: String,
}

impl UserProxy {
    /// Creates a [`UserProxy`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, user_id: String) -> Self {
        Self {
            lifetime_manager,
            user_id,
        }
    }
}

impl ClientProxy for UserProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager.send_user(&self.user_id, method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_user_with_cancellation(&self.user_id, method, args, cancel)
    }
}

/// Proxy targeting all connections of multiple users.
#[derive(Clone)]
pub struct MultipleUserProxy {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    user_ids: Vec<String>,
}

impl MultipleUserProxy {
    /// Creates a [`MultipleUserProxy`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, user_ids: Vec<String>) -> Self {
        Self {
            lifetime_manager,
            user_ids,
        }
    }
}

impl ClientProxy for MultipleUserProxy {
    fn send_core<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_users(&self.user_ids, method, args)
    }

    fn send_core_with_cancellation<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.lifetime_manager
            .send_users_with_cancellation(&self.user_ids, method, args, cancel)
    }
}

/// Default [`HubClients`] backed by a [`HubLifetimeManager`].
#[derive(Clone)]
pub struct DefaultHubClients {
    lifetime_manager: Arc<dyn HubLifetimeManager>,
}

impl DefaultHubClients {
    /// Creates a [`DefaultHubClients`].
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>) -> Self {
        Self { lifetime_manager }
    }
}

impl HubClients for DefaultHubClients {
    fn all(&self) -> Arc<dyn ClientProxy> {
        Arc::new(AllClientProxy::new(self.lifetime_manager.clone()))
    }

    fn all_except(&self, excluded_connection_ids: Vec<String>) -> Arc<dyn ClientProxy> {
        Arc::new(AllClientsExceptProxy::new(
            self.lifetime_manager.clone(),
            excluded_connection_ids,
        ))
    }

    fn client(&self, connection_id: String) -> Arc<dyn SingleClientProxy> {
        Arc::new(SingleClientProxyImpl::new(
            self.lifetime_manager.clone(),
            connection_id,
        ))
    }

    fn clients(&self, connection_ids: Vec<String>) -> Arc<dyn ClientProxy> {
        Arc::new(MultipleClientProxy::new(
            self.lifetime_manager.clone(),
            connection_ids,
        ))
    }

    fn group(&self, group_name: String) -> Arc<dyn ClientProxy> {
        Arc::new(GroupProxy::new(self.lifetime_manager.clone(), group_name))
    }

    fn group_except(
        &self,
        group_name: String,
        excluded_connection_ids: Vec<String>,
    ) -> Arc<dyn ClientProxy> {
        Arc::new(GroupExceptProxy::new(
            self.lifetime_manager.clone(),
            group_name,
            excluded_connection_ids,
        ))
    }

    fn groups(&self, group_names: Vec<String>) -> Arc<dyn ClientProxy> {
        Arc::new(MultipleGroupProxy::new(
            self.lifetime_manager.clone(),
            group_names,
        ))
    }

    fn user(&self, user_id: String) -> Arc<dyn ClientProxy> {
        Arc::new(UserProxy::new(self.lifetime_manager.clone(), user_id))
    }

    fn users(&self, user_ids: Vec<String>) -> Arc<dyn ClientProxy> {
        Arc::new(MultipleUserProxy::new(
            self.lifetime_manager.clone(),
            user_ids,
        ))
    }
}

/// Default [`HubCallerClients`] scoped to a specific invoking `connection_id`.
#[derive(Clone)]
pub struct DefaultHubCallerClients {
    inner: DefaultHubClients,
    connection_id: String,
}

impl DefaultHubCallerClients {
    /// Creates a [`DefaultHubCallerClients`] for `connection_id`.
    pub fn new(lifetime_manager: Arc<dyn HubLifetimeManager>, connection_id: String) -> Self {
        Self {
            inner: DefaultHubClients::new(lifetime_manager),
            connection_id,
        }
    }
}

impl HubClients for DefaultHubCallerClients {
    fn all(&self) -> Arc<dyn ClientProxy> {
        self.inner.all()
    }

    fn all_except(&self, excluded_connection_ids: Vec<String>) -> Arc<dyn ClientProxy> {
        self.inner.all_except(excluded_connection_ids)
    }

    fn client(&self, connection_id: String) -> Arc<dyn SingleClientProxy> {
        self.inner.client(connection_id)
    }

    fn clients(&self, connection_ids: Vec<String>) -> Arc<dyn ClientProxy> {
        self.inner.clients(connection_ids)
    }

    fn group(&self, group_name: String) -> Arc<dyn ClientProxy> {
        self.inner.group(group_name)
    }

    fn group_except(
        &self,
        group_name: String,
        excluded_connection_ids: Vec<String>,
    ) -> Arc<dyn ClientProxy> {
        self.inner.group_except(group_name, excluded_connection_ids)
    }

    fn groups(&self, group_names: Vec<String>) -> Arc<dyn ClientProxy> {
        self.inner.groups(group_names)
    }

    fn user(&self, user_id: String) -> Arc<dyn ClientProxy> {
        self.inner.user(user_id)
    }

    fn users(&self, user_ids: Vec<String>) -> Arc<dyn ClientProxy> {
        self.inner.users(user_ids)
    }
}

impl HubCallerClients for DefaultHubCallerClients {
    fn caller(&self) -> Arc<dyn SingleClientProxy> {
        self.inner.client(self.connection_id.clone())
    }

    fn others(&self) -> Arc<dyn ClientProxy> {
        self.inner.all_except(vec![self.connection_id.clone()])
    }

    fn others_in_group(&self, group_name: String) -> Arc<dyn ClientProxy> {
        self.inner
            .group_except(group_name, vec![self.connection_id.clone()])
    }
}
