//! Hub trait, macro-free [`HubBuilder`], [`HubDescriptor`], [`HubMethodDescriptor`],
//! [`HubActivator`], and runtime-agnostic [`ServiceProvider`].

use std::{
    any::{Any, TypeId},
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, PoisonError, RwLock},
    task::{Context, Waker},
};

use dxn_signalr_protocol::{BoxFuture, MaybeSend, MaybeSendSync};

use crate::{
    auth::{AuthorizationMetadata, AuthorizationPolicyProvider, AuthorizePolicy},
    clients::HubCallerClients,
    context::HubCallerContext,
    error::ServerError,
    groups::GroupManager,
    serialized::EncodedArg,
    streaming::{ClientStreamReceiver, ServerStream},
};

#[cfg(not(target_arch = "wasm32"))]
type AnyService = Box<dyn Any + Send + Sync>;
#[cfg(target_arch = "wasm32")]
type AnyService = Box<dyn Any>;

/// Runtime-agnostic dependency-injection container supporting typed and keyed services
/// (enabling 1:1 parity for ASP.NET Core's DI / `[FromKeyedServices]` hub parameter tests).
#[derive(Default)]
pub struct ServiceProvider {
    typed: RwLock<HashMap<TypeId, AnyService>>,
    keyed: RwLock<HashMap<(TypeId, String), AnyService>>,
}

impl std::fmt::Debug for ServiceProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceProvider").finish()
    }
}

impl ServiceProvider {
    /// Creates an empty [`ServiceProvider`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a singleton service instance of type `T`.
    pub fn register<T: MaybeSendSync + 'static>(&self, service: T) {
        self.register_arc(Arc::new(service));
    }

    /// Registers an already-`Arc`-wrapped singleton service instance of type `T`.
    pub fn register_arc<T: MaybeSendSync + 'static>(&self, service: Arc<T>) {
        if let Ok(mut guard) = self.typed.write() {
            guard.insert(TypeId::of::<T>(), Box::new(service));
        }
    }

    /// Registers a keyed singleton service instance (`[FromKeyedServices("key")]`).
    pub fn register_keyed<T: MaybeSendSync + 'static>(&self, key: impl Into<String>, service: T) {
        if let Ok(mut guard) = self.keyed.write() {
            guard.insert((TypeId::of::<T>(), key.into()), Box::new(Arc::new(service)));
        }
    }

    /// Resolves a registered service of type `T`.
    pub fn get<T: MaybeSendSync + 'static>(&self) -> Option<Arc<T>> {
        self.typed.read().ok().and_then(|guard| {
            guard
                .get(&TypeId::of::<T>())
                .and_then(|any| any.downcast_ref::<Arc<T>>().cloned())
        })
    }

    /// Resolves a keyed service of type `T`.
    pub fn get_keyed<T: MaybeSendSync + 'static>(&self, key: &str) -> Option<Arc<T>> {
        self.keyed.read().ok().and_then(|guard| {
            guard
                .get(&(TypeId::of::<T>(), key.to_string()))
                .and_then(|any| any.downcast_ref::<Arc<T>>().cloned())
        })
    }
}

/// Core SignalR Hub lifecycle trait (ASP.NET Core `Hub`).
///
/// Works both macro-free (with [`HubBuilder`]) and alongside `#[hub]`.
pub trait Hub: MaybeSendSync + 'static {
    /// Called when a new connection completes the SignalR handshake.
    fn on_connected<'a>(
        &'a self,
        _ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }

    /// Called when a connection terminates, optionally with the disconnect error.
    fn on_disconnected<'a>(
        &'a self,
        _ctx: &'a HubMethodContext,
        _error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }

    /// Called after a connection's authentication principal is refreshed via `/refresh` or
    /// Long Polling / stateful reconnect re-authentication (ASP.NET Core `OnAuthenticationRefreshedAsync`).
    fn on_authentication_refreshed<'a>(
        &'a self,
        _ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }

    /// Called when the hub activator releases the hub instance after a method or lifecycle call.
    fn dispose<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Default no-op hub usable with closure-only [`HubBuilder`] registrations.
#[derive(Debug, Default, Clone, Copy)]
pub struct DynamicHub;

impl Hub for DynamicHub {}

/// Runtime context passed into hub methods and lifecycle hooks.
#[derive(Clone)]
pub struct HubMethodContext {
    /// Caller context (`Context`).
    pub context: HubCallerContext,
    /// Caller clients (`Clients`).
    pub clients: Arc<dyn HubCallerClients>,
    /// Group manager (`Groups`).
    pub groups: Arc<dyn GroupManager>,
    /// Scoped service provider.
    pub services: Arc<ServiceProvider>,
}

/// Creates and releases hub instances per invocation (ASP.NET Core `IHubActivator<THub>`).
pub trait HubActivator<H: Hub>: MaybeSendSync {
    /// Creates or resolves a hub instance.
    fn create(&self, services: &ServiceProvider) -> Result<Arc<H>, ServerError>;
    /// Releases a previously created hub instance (calling `dispose` only if activator-owned).
    fn release(&self, hub: Option<Arc<H>>) -> Result<(), ServerError>;
}

/// Default [`HubActivator`] resolving from [`ServiceProvider`] when registered or constructing via
/// a factory closure otherwise (matching `DefaultHubActivator<THub>`).
pub struct DefaultHubActivator<H: Hub> {
    factory: Arc<dyn Fn() -> H + Send + Sync>,
    owned: Mutex<HashSet<usize>>,
}

impl<H: Hub + Default> Default for DefaultHubActivator<H> {
    fn default() -> Self {
        Self::new(H::default)
    }
}

impl<H: Hub> DefaultHubActivator<H> {
    /// Creates a [`DefaultHubActivator`] using `factory` when `H` is not in [`ServiceProvider`].
    pub fn new(factory: impl Fn() -> H + Send + Sync + 'static) -> Self {
        Self {
            factory: Arc::new(factory),
            owned: Mutex::new(HashSet::new()),
        }
    }
}

impl<H: Hub> HubActivator<H> for DefaultHubActivator<H> {
    fn create(&self, services: &ServiceProvider) -> Result<Arc<H>, ServerError> {
        if let Some(hub) = services.get::<H>() {
            return Ok(hub);
        }
        let hub = Arc::new((self.factory)());
        let ptr = Arc::as_ptr(&hub) as usize;
        self.owned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(ptr);
        Ok(hub)
    }

    fn release(&self, hub: Option<Arc<H>>) -> Result<(), ServerError> {
        let Some(hub) = hub else {
            return Err(ServerError::ArgumentNull("hub"));
        };
        let ptr = Arc::as_ptr(&hub) as usize;
        let is_owned = self
            .owned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&ptr);
        if is_owned {
            let mut fut = hub.dispose();
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let _ = fut.as_mut().poll(&mut cx);
        }
        Ok(())
    }
}

/// Classification of a registered SignalR hub method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HubMethodKind {
    /// Standard request/response or fire-and-forget hub method.
    Unary,
    /// Server-to-client streaming method (`StreamInvocation`).
    ServerStream,
    /// Client-to-server upload streaming method.
    ClientStream,
    /// Bidirectional streaming method.
    BidirectionalStream,
}

/// Handler closure for unary hub methods.
pub type UnaryMethodHandler = Arc<
    dyn Fn(
            HubMethodContext,
            Vec<EncodedArg>,
            Vec<ClientStreamReceiver>,
        ) -> BoxFuture<'static, Result<Option<EncodedArg>, ServerError>>
        + Send
        + Sync,
>;

/// Handler closure for server-to-client streaming hub methods.
pub type StreamMethodHandler = Arc<
    dyn Fn(
            HubMethodContext,
            Vec<EncodedArg>,
            Vec<ClientStreamReceiver>,
        ) -> BoxFuture<'static, Result<ServerStream, ServerError>>
        + Send
        + Sync,
>;

/// Metadata and invocation delegate for a single hub method (ASP.NET Core `HubMethodDescriptor`).
pub struct HubMethodDescriptor {
    /// Exposed SignalR wire method name (matched case-insensitively on dispatch).
    pub name: String,
    /// Unary vs streaming method kind.
    pub kind: HubMethodKind,
    /// Number of expected upload stream parameters.
    pub stream_parameter_count: usize,
    /// Authorization metadata declared on this method and its hub.
    pub authorization_metadata: Vec<AuthorizationMetadata>,
    unary_handler: Option<UnaryMethodHandler>,
    stream_handler: Option<StreamMethodHandler>,
    policy_cache: Mutex<HashMap<usize, Arc<AuthorizePolicy>>>,
}

impl std::fmt::Debug for HubMethodDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HubMethodDescriptor")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("stream_parameter_count", &self.stream_parameter_count)
            .field(
                "authorization_metadata_len",
                &self.authorization_metadata.len(),
            )
            .finish()
    }
}

impl HubMethodDescriptor {
    /// Creates a unary [`HubMethodDescriptor`].
    pub fn unary(
        name: impl Into<String>,
        authorization_metadata: Vec<AuthorizationMetadata>,
        handler: UnaryMethodHandler,
    ) -> Self {
        Self {
            name: name.into(),
            kind: HubMethodKind::Unary,
            stream_parameter_count: 0,
            authorization_metadata,
            unary_handler: Some(handler),
            stream_handler: None,
            policy_cache: Mutex::new(HashMap::new()),
        }
    }

    /// Creates a server-to-client streaming [`HubMethodDescriptor`].
    pub fn server_stream(
        name: impl Into<String>,
        authorization_metadata: Vec<AuthorizationMetadata>,
        handler: StreamMethodHandler,
    ) -> Self {
        Self {
            name: name.into(),
            kind: HubMethodKind::ServerStream,
            stream_parameter_count: 0,
            authorization_metadata,
            unary_handler: None,
            stream_handler: Some(handler),
            policy_cache: Mutex::new(HashMap::new()),
        }
    }

    /// Marks this descriptor as expecting `count` client-to-server upload streams.
    pub fn with_upload_streams(mut self, count: usize) -> Self {
        self.stream_parameter_count = count;
        if count > 0 {
            self.kind = match self.kind {
                HubMethodKind::Unary => HubMethodKind::ClientStream,
                HubMethodKind::ServerStream => HubMethodKind::BidirectionalStream,
                other => other,
            };
        }
        self
    }

    /// Combines and optionally caches the effective [`AuthorizePolicy`] for `provider`
    /// (matching `HubMethodDescriptorTests`).
    pub fn get_authorization_policy<'a>(
        &'a self,
        provider: &'a dyn AuthorizationPolicyProvider,
    ) -> BoxFuture<'a, Result<Option<Arc<AuthorizePolicy>>, ServerError>> {
        Box::pin(async move {
            if self
                .authorization_metadata
                .iter()
                .any(|m| matches!(m, AuthorizationMetadata::AllowAnonymous))
            {
                return Ok(None);
            }
            let allows_caching = provider.allows_caching_policies();
            let provider_key =
                provider as *const dyn AuthorizationPolicyProvider as *const () as usize;
            if allows_caching {
                if let Some(cached) = self
                    .policy_cache
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&provider_key)
                    .cloned()
                {
                    return Ok(Some(cached));
                }
            }

            if self.authorization_metadata.is_empty() {
                let fallback = provider.get_fallback_policy().await?;
                return match fallback {
                    Some(policy) => {
                        let arc = Arc::new(policy);
                        if allows_caching {
                            self.policy_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .insert(provider_key, arc.clone());
                        }
                        Ok(Some(arc))
                    }
                    None => Ok(None),
                };
            }

            let mut policies = Vec::with_capacity(self.authorization_metadata.len());
            for meta in &self.authorization_metadata {
                match meta {
                    AuthorizationMetadata::DefaultAuthorize => {
                        policies.push(provider.get_default_policy().await?);
                    }
                    AuthorizationMetadata::NamedPolicy(name) => {
                        let policy = provider.get_policy(name).await?.ok_or_else(|| {
                            ServerError::InvalidOperation(format!(
                                "The AuthorizationPolicy named: '{name}' was not found."
                            ))
                        })?;
                        policies.push(policy);
                    }
                    AuthorizationMetadata::Schemes(schemes) => {
                        let mut policy = provider.get_default_policy().await?;
                        policy
                            .authentication_schemes
                            .extend(schemes.iter().cloned());
                        policies.push(policy);
                    }
                    AuthorizationMetadata::ExplicitPolicy(policy) => {
                        policies.push(policy.clone());
                    }
                    AuthorizationMetadata::Requirement(req) => {
                        policies.push(AuthorizePolicy::new().require(req.clone()));
                    }
                    AuthorizationMetadata::AllowAnonymous => {}
                }
            }
            let combined = Arc::new(AuthorizePolicy::combine(&policies));
            if allows_caching {
                self.policy_cache
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(provider_key, combined.clone());
            }
            Ok(Some(combined))
        })
    }

    /// Invokes the unary handler, if this is a unary/upload method.
    pub fn invoke_unary(
        &self,
        ctx: HubMethodContext,
        args: Vec<EncodedArg>,
        streams: Vec<ClientStreamReceiver>,
    ) -> BoxFuture<'static, Result<Option<EncodedArg>, ServerError>> {
        match &self.unary_handler {
            Some(handler) => handler(ctx, args, streams),
            None => Box::pin(async {
                Err(ServerError::InvalidOperation(
                    "Cannot invoke a streaming hub method as unary.".to_string(),
                ))
            }),
        }
    }

    /// Invokes the server-streaming handler, if this is a streaming method.
    pub fn invoke_stream(
        &self,
        ctx: HubMethodContext,
        args: Vec<EncodedArg>,
        streams: Vec<ClientStreamReceiver>,
    ) -> BoxFuture<'static, Result<ServerStream, ServerError>> {
        match &self.stream_handler {
            Some(handler) => handler(ctx, args, streams),
            None => Box::pin(async {
                Err(ServerError::InvalidOperation(
                    "Cannot invoke a non-streaming hub method as a stream.".to_string(),
                ))
            }),
        }
    }
}

/// Complete immutable descriptor for a registered SignalR hub (ASP.NET Core `HubMetadata` +
/// discovered methods).
#[derive(Debug)]
pub struct HubDescriptor {
    /// Logical hub name.
    pub hub_name: String,
    /// Hub-level authorization metadata inherited by all methods.
    pub authorization_metadata: Vec<AuthorizationMetadata>,
    /// Registered hub methods keyed by lowercase name (case-insensitive lookup).
    methods: HashMap<String, Arc<HubMethodDescriptor>>,
}

impl HubDescriptor {
    /// Looks up a registered method case-insensitively.
    pub fn get_method(&self, name: &str) -> Option<Arc<HubMethodDescriptor>> {
        self.methods.get(&name.to_ascii_lowercase()).cloned()
    }

    /// Returns all registered method descriptors.
    pub fn methods(&self) -> Vec<Arc<HubMethodDescriptor>> {
        self.methods.values().cloned().collect()
    }

    /// Returns the number of registered hub methods.
    pub fn method_count(&self) -> usize {
        self.methods.len()
    }
}

/// Macro-free builder for defining a SignalR hub and registering methods, streaming endpoints,
/// and authorization metadata.
pub struct HubBuilder {
    hub_name: String,
    authorization_metadata: Vec<AuthorizationMetadata>,
    methods: HashMap<String, Arc<HubMethodDescriptor>>,
}

impl HubBuilder {
    /// Starts building a hub named `hub_name`.
    pub fn new(hub_name: impl Into<String>) -> Self {
        Self {
            hub_name: hub_name.into(),
            authorization_metadata: Vec::new(),
            methods: HashMap::new(),
        }
    }

    /// Attaches hub-level authorization metadata.
    pub fn with_authorization(mut self, metadata: AuthorizationMetadata) -> Self {
        self.authorization_metadata.push(metadata);
        self
    }

    /// Registers a unary hub method.
    pub fn method<F>(mut self, name: impl Into<String>, handler: F) -> Result<Self, ServerError>
    where
        F: Fn(
                HubMethodContext,
                Vec<EncodedArg>,
                Vec<ClientStreamReceiver>,
            ) -> BoxFuture<'static, Result<Option<EncodedArg>, ServerError>>
            + Send
            + Sync
            + 'static,
    {
        let name_str = name.into();
        let key = name_str.to_ascii_lowercase();
        if self.methods.contains_key(&key) {
            return Err(ServerError::NotSupported(format!(
                "Duplicate definitions of '{name_str}'. Overloading is not supported."
            )));
        }
        let descriptor = HubMethodDescriptor::unary(
            name_str,
            self.authorization_metadata.clone(),
            Arc::new(handler),
        );
        self.methods.insert(key, Arc::new(descriptor));
        Ok(self)
    }

    /// Registers a server-to-client streaming hub method.
    pub fn stream_method<F>(
        mut self,
        name: impl Into<String>,
        handler: F,
    ) -> Result<Self, ServerError>
    where
        F: Fn(
                HubMethodContext,
                Vec<EncodedArg>,
                Vec<ClientStreamReceiver>,
            ) -> BoxFuture<'static, Result<ServerStream, ServerError>>
            + Send
            + Sync
            + 'static,
    {
        let name_str = name.into();
        let key = name_str.to_ascii_lowercase();
        if self.methods.contains_key(&key) {
            return Err(ServerError::NotSupported(format!(
                "Duplicate definitions of '{name_str}'. Overloading is not supported."
            )));
        }
        let descriptor = HubMethodDescriptor::server_stream(
            name_str,
            self.authorization_metadata.clone(),
            Arc::new(handler),
        );
        self.methods.insert(key, Arc::new(descriptor));
        Ok(self)
    }

    /// Registers a pre-built [`HubMethodDescriptor`] (e.g. with custom authorization or upload
    /// streams).
    pub fn descriptor(mut self, descriptor: HubMethodDescriptor) -> Result<Self, ServerError> {
        let key = descriptor.name.to_ascii_lowercase();
        if self.methods.contains_key(&key) {
            return Err(ServerError::NotSupported(format!(
                "Duplicate definitions of '{}'. Overloading is not supported.",
                descriptor.name
            )));
        }
        self.methods.insert(key, Arc::new(descriptor));
        Ok(self)
    }

    /// Finalizes the [`HubDescriptor`].
    pub fn build(self) -> HubDescriptor {
        HubDescriptor {
            hub_name: self.hub_name,
            authorization_metadata: self.authorization_metadata,
            methods: self.methods,
        }
    }
}

const _: fn() = || {
    fn assert_maybe_send<T: MaybeSend>() {}
    assert_maybe_send::<HubDescriptor>();
};
