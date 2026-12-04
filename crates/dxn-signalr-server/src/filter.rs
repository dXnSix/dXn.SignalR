//! Hub filter pipeline matching ASP.NET Core's `IHubFilter`, `HubInvocationContext`, and
//! `HubLifetimeContext`.

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync};

use crate::{
    context::HubCallerContext, error::ServerError, hub::ServiceProvider, serialized::EncodedArg,
};

/// Context passed to [`HubFilter::invoke_method`] (ASP.NET Core `HubInvocationContext`).
#[derive(Clone)]
pub struct HubInvocationContext {
    /// Caller context for the invoking connection.
    pub context: HubCallerContext,
    /// Scoped service provider for this invocation.
    pub service_provider: Arc<ServiceProvider>,
    /// Logical hub name.
    pub hub_name: String,
    /// Target hub method name (mutable by filters to redirect invocations).
    pub hub_method_name: String,
    /// Positional invocation arguments (mutable by filters).
    pub hub_method_arguments: Vec<EncodedArg>,
}

/// Context passed to [`HubFilter::on_connected`] and [`HubFilter::on_disconnected`] (ASP.NET Core
/// `HubLifetimeContext`).
#[derive(Clone)]
pub struct HubLifetimeContext {
    /// Caller context for the connection.
    pub context: HubCallerContext,
    /// Scoped service provider for this lifetime event.
    pub service_provider: Arc<ServiceProvider>,
    /// Logical hub name.
    pub hub_name: String,
}

/// Next delegate in the method invocation filter pipeline.
#[cfg(not(target_arch = "wasm32"))]
pub type HubFilterNext<'a> = Box<
    dyn FnOnce(HubInvocationContext) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>>
        + Send
        + 'a,
>;

/// Next delegate in the method invocation filter pipeline (single-threaded on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub type HubFilterNext<'a> = Box<
    dyn FnOnce(HubInvocationContext) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> + 'a,
>;

/// Next delegate in the `on_connected` filter pipeline.
#[cfg(not(target_arch = "wasm32"))]
pub type HubLifetimeNext<'a> =
    Box<dyn FnOnce(HubLifetimeContext) -> BoxFuture<'a, Result<(), ServerError>> + Send + 'a>;

/// Next delegate in the `on_connected` filter pipeline (single-threaded on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub type HubLifetimeNext<'a> =
    Box<dyn FnOnce(HubLifetimeContext) -> BoxFuture<'a, Result<(), ServerError>> + 'a>;

/// Next delegate in the `on_disconnected` filter pipeline.
#[cfg(not(target_arch = "wasm32"))]
pub type HubDisconnectedNext<'a> = Box<
    dyn FnOnce(HubLifetimeContext, Option<ServerError>) -> BoxFuture<'a, Result<(), ServerError>>
        + Send
        + 'a,
>;

/// Next delegate in the `on_disconnected` filter pipeline (single-threaded on `wasm32`).
#[cfg(target_arch = "wasm32")]
pub type HubDisconnectedNext<'a> = Box<
    dyn FnOnce(HubLifetimeContext, Option<ServerError>) -> BoxFuture<'a, Result<(), ServerError>>
        + 'a,
>;

/// Intercepts hub method invocations and connection lifecycle events (ASP.NET Core `IHubFilter`).
///
/// All methods have default pass-through implementations so a filter only needs to override the
/// hooks it cares about.
pub trait HubFilter: MaybeSendSync {
    /// Intercepts a hub method invocation.
    fn invoke_method<'a>(
        &'a self,
        invocation_context: HubInvocationContext,
        next: HubFilterNext<'a>,
    ) -> BoxFuture<'a, Result<Option<EncodedArg>, ServerError>> {
        next(invocation_context)
    }

    /// Intercepts hub `on_connected`.
    fn on_connected<'a>(
        &'a self,
        context: HubLifetimeContext,
        next: HubLifetimeNext<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        next(context)
    }

    /// Intercepts hub `on_disconnected`.
    fn on_disconnected<'a>(
        &'a self,
        context: HubLifetimeContext,
        exception: Option<ServerError>,
        next: HubDisconnectedNext<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        next(context, exception)
    }
}

/// Factory that constructs a transient/scoped [`HubFilter`] per invocation (mirroring ASP.NET Core
/// `AddFilter<TFilter>()` vs singleton `AddFilter(instance)` disposal semantics).
pub trait HubFilterFactory: MaybeSendSync {
    /// Instantiates a [`HubFilter`] using the current invocation's [`ServiceProvider`].
    fn create(&self, services: &ServiceProvider) -> Arc<dyn HubFilter>;
    /// Whether the created filter should be disposed/dropped at the end of the invocation.
    fn owns_instance(&self) -> bool {
        true
    }
}
