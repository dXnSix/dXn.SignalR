//! Hub configuration options with exact ASP.NET Core SignalR defaults.

use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::{
    auth::{DefaultUserIdProvider, UserIdProvider},
    error::ServerError,
    filter::HubFilter,
    lifetime::{DefaultHubLifetimeManager, HubLifetimeManager},
    serialized::{DefaultHubProtocolResolver, HubProtocolResolver},
};

/// Exact ASP.NET Core default handshake timeout (`15s`).
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// Exact ASP.NET Core default server keep-alive interval (`15s`).
pub const DEFAULT_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// Exact ASP.NET Core default client timeout interval (`30s`).
pub const DEFAULT_CLIENT_TIMEOUT_INTERVAL: Duration = Duration::from_secs(30);
/// Exact ASP.NET Core default maximum receive message size (`32_768` bytes = 32 KiB).
pub const DEFAULT_MAXIMUM_RECEIVE_MESSAGE_SIZE: usize = 32_768;
/// Exact ASP.NET Core default upload stream buffer capacity (`10` items).
pub const DEFAULT_STREAM_BUFFER_CAPACITY: usize = 10;
/// Exact ASP.NET Core default maximum parallel invocations per client (`1`).
pub const DEFAULT_MAXIMUM_PARALLEL_INVOCATIONS_PER_CLIENT: usize = 1;
/// Exact ASP.NET Core default stateful reconnect buffer size (`100_000` bytes).
pub const DEFAULT_STATEFUL_RECONNECT_BUFFER_SIZE: usize = 100_000;

/// Global or per-hub server options matching ASP.NET Core's `HubOptions` and `HubOptions<THub>`.
#[derive(Clone)]
pub struct HubOptions {
    /// Time allowed for the initial client handshake (`Some(15s)` by default).
    pub handshake_timeout: Option<Duration>,
    /// Interval at which the server sends keep-alive pings (`Some(15s)` by default).
    pub keep_alive_interval: Option<Duration>,
    /// Elapsed time without client messages before disconnecting (`Some(30s)` by default).
    pub client_timeout_interval: Option<Duration>,
    /// Maximum incoming hub message size in bytes (`Some(32_768)` by default; `None` = unlimited).
    pub maximum_receive_message_size: Option<usize>,
    /// Whether detailed internal errors are sent to clients (`Some(false)` by default).
    pub enable_detailed_errors: Option<bool>,
    /// Maximum buffered items per client-to-server upload stream (`Some(10)` by default).
    pub stream_buffer_capacity: Option<usize>,
    /// Maximum concurrent hub method invocations allowed per client (`1` by default).
    pub maximum_parallel_invocations_per_client: usize,
    /// Maximum unacknowledged bytes buffered for stateful reconnect (`100_000` by default).
    pub stateful_reconnect_buffer_size: usize,
    /// Allowed hub protocol names (`None` = all default registered protocols).
    pub supported_protocols: Option<Vec<String>>,
    /// Disables implicit DI parameter resolution without explicit markers (`false` by default).
    pub disable_implicit_from_services_parameters: bool,
    /// Ordered hub filters applied to invocations and lifetime hooks.
    pub hub_filters: Vec<Arc<dyn HubFilter>>,
}

impl std::fmt::Debug for HubOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HubOptions")
            .field("handshake_timeout", &self.handshake_timeout)
            .field("keep_alive_interval", &self.keep_alive_interval)
            .field("client_timeout_interval", &self.client_timeout_interval)
            .field(
                "maximum_receive_message_size",
                &self.maximum_receive_message_size,
            )
            .field("enable_detailed_errors", &self.enable_detailed_errors)
            .field("stream_buffer_capacity", &self.stream_buffer_capacity)
            .field(
                "maximum_parallel_invocations_per_client",
                &self.maximum_parallel_invocations_per_client,
            )
            .field(
                "stateful_reconnect_buffer_size",
                &self.stateful_reconnect_buffer_size,
            )
            .field("supported_protocols", &self.supported_protocols)
            .field(
                "disable_implicit_from_services_parameters",
                &self.disable_implicit_from_services_parameters,
            )
            .field("hub_filters_count", &self.hub_filters.len())
            .finish()
    }
}

impl Default for HubOptions {
    fn default() -> Self {
        Self {
            handshake_timeout: Some(DEFAULT_HANDSHAKE_TIMEOUT),
            keep_alive_interval: Some(DEFAULT_KEEP_ALIVE_INTERVAL),
            client_timeout_interval: Some(DEFAULT_CLIENT_TIMEOUT_INTERVAL),
            maximum_receive_message_size: Some(DEFAULT_MAXIMUM_RECEIVE_MESSAGE_SIZE),
            enable_detailed_errors: Some(false),
            stream_buffer_capacity: Some(DEFAULT_STREAM_BUFFER_CAPACITY),
            maximum_parallel_invocations_per_client:
                DEFAULT_MAXIMUM_PARALLEL_INVOCATIONS_PER_CLIENT,
            stateful_reconnect_buffer_size: DEFAULT_STATEFUL_RECONNECT_BUFFER_SIZE,
            supported_protocols: None,
            disable_implicit_from_services_parameters: false,
            hub_filters: Vec::new(),
        }
    }
}

impl HubOptions {
    /// Creates [`HubOptions`] with exact ASP.NET Core defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `maximum_parallel_invocations_per_client`, returning [`ServerError::ArgumentOutOfRange`]
    /// if `value < 1` (matching `AddSignalRTests.ThrowsIfSetInvalidValueForMaxInvokes`).
    pub fn set_maximum_parallel_invocations_per_client(
        &mut self,
        value: usize,
    ) -> Result<(), ServerError> {
        if value < 1 {
            return Err(ServerError::ArgumentOutOfRange {
                param: "maximum_parallel_invocations_per_client",
                message: "MaximumParallelInvocationsPerClient must be at least 1.".to_string(),
            });
        }
        self.maximum_parallel_invocations_per_client = value;
        Ok(())
    }

    /// Appends a [`HubFilter`] instance to this options configuration.
    pub fn add_filter(&mut self, filter: Arc<dyn HubFilter>) {
        self.hub_filters.push(filter);
    }

    /// Returns whether detailed errors are enabled (`false` when unset).
    pub fn detailed_errors_enabled(&self) -> bool {
        self.enable_detailed_errors.unwrap_or(false)
    }

    /// Converts these hub options into resolved [`HubConnectionContextOptions`].
    pub fn to_connection_options(&self) -> HubConnectionContextOptions {
        HubConnectionContextOptions {
            keep_alive_interval: self
                .keep_alive_interval
                .unwrap_or(DEFAULT_KEEP_ALIVE_INTERVAL),
            client_timeout_interval: self
                .client_timeout_interval
                .unwrap_or(DEFAULT_CLIENT_TIMEOUT_INTERVAL),
            stream_buffer_capacity: self
                .stream_buffer_capacity
                .unwrap_or(DEFAULT_STREAM_BUFFER_CAPACITY),
            maximum_receive_message_size: self.maximum_receive_message_size,
            maximum_parallel_invocations: self.maximum_parallel_invocations_per_client.max(1),
        }
    }
}

/// Resolved per-connection options matching ASP.NET Core's `HubConnectionContextOptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubConnectionContextOptions {
    /// Keep-alive ping interval.
    pub keep_alive_interval: Duration,
    /// Client inactivity timeout.
    pub client_timeout_interval: Duration,
    /// Upload stream item buffer capacity.
    pub stream_buffer_capacity: usize,
    /// Maximum incoming message size in bytes (`None` = unlimited).
    pub maximum_receive_message_size: Option<usize>,
    /// Maximum parallel hub invocations for this connection.
    pub maximum_parallel_invocations: usize,
}

impl Default for HubConnectionContextOptions {
    fn default() -> Self {
        HubOptions::default().to_connection_options()
    }
}

/// Server-level SignalR builder matching ASP.NET Core's `AddSignalR` / `AddHubOptions<THub>`.
pub struct SignalRServerBuilder {
    global_options: HubOptions,
    hub_options: HashMap<String, HubOptions>,
    user_id_provider: Arc<dyn UserIdProvider>,
    protocol_resolver: Arc<dyn HubProtocolResolver>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
}

impl Default for SignalRServerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SignalRServerBuilder {
    /// Creates a new [`SignalRServerBuilder`] with default SignalR services and options.
    pub fn new() -> Self {
        Self {
            global_options: HubOptions::default(),
            hub_options: HashMap::new(),
            user_id_provider: Arc::new(DefaultUserIdProvider),
            protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            lifetime_manager: Arc::new(DefaultHubLifetimeManager::new()),
        }
    }

    /// Configures global [`HubOptions`] after default setup.
    pub fn configure_global_options(mut self, configure: impl FnOnce(&mut HubOptions)) -> Self {
        configure(&mut self.global_options);
        self
    }

    /// Configures per-hub [`HubOptions`] inheriting defaults from global options without mutating
    /// global options.
    pub fn add_hub_options(
        mut self,
        hub_name: impl Into<String>,
        configure: impl FnOnce(&mut HubOptions),
    ) -> Self {
        let entry = self
            .hub_options
            .entry(hub_name.into())
            .or_insert_with(|| self.global_options.clone());
        configure(entry);
        self
    }

    /// Overrides the [`UserIdProvider`].
    pub fn with_user_id_provider(mut self, provider: Arc<dyn UserIdProvider>) -> Self {
        self.user_id_provider = provider;
        self
    }

    /// Overrides the [`HubProtocolResolver`].
    pub fn with_protocol_resolver(mut self, resolver: Arc<dyn HubProtocolResolver>) -> Self {
        self.protocol_resolver = resolver;
        self
    }

    /// Overrides the [`HubLifetimeManager`].
    pub fn with_lifetime_manager(mut self, manager: Arc<dyn HubLifetimeManager>) -> Self {
        self.lifetime_manager = manager;
        self
    }

    /// Returns the resolved global [`HubOptions`].
    pub fn global_options(&self) -> &HubOptions {
        &self.global_options
    }

    /// Returns the resolved [`HubOptions`] for `hub_name` (falling back to global options).
    pub fn options_for_hub(&self, hub_name: &str) -> HubOptions {
        self.hub_options
            .get(hub_name)
            .cloned()
            .unwrap_or_else(|| self.global_options.clone())
    }

    /// Returns the configured [`UserIdProvider`].
    pub fn user_id_provider(&self) -> &Arc<dyn UserIdProvider> {
        &self.user_id_provider
    }

    /// Returns the configured [`HubProtocolResolver`].
    pub fn protocol_resolver(&self) -> &Arc<dyn HubProtocolResolver> {
        &self.protocol_resolver
    }

    /// Returns the configured [`HubLifetimeManager`].
    pub fn lifetime_manager(&self) -> &Arc<dyn HubLifetimeManager> {
        &self.lifetime_manager
    }
}
