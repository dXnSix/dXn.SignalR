//! Runtime-agnostic ASP.NET Core SignalR server core.
//!
//! `dxn-signalr-server` provides a complete 1:1 port of the ASP.NET Core SignalR server core with
//! **zero** runtime dependencies on Tokio, Hyper, Axum, browser DOM (`web-sys`), or Cloudflare
//! Workers (`worker`):
//!
//! - Pure Sans-I/O connection state machine ([`ConnectionMachine`], [`ConnectionSnapshot`],
//!   [`RawFrame`], [`ServerAction`], [`step_connection`]).
//! - Runtime adapter traits ([`FrameSink`], [`GroupStore`], [`Clock`], [`TimerScheduler`]).
//! - Macro-free hub registration ([`Hub`], [`HubBuilder`], [`HubDescriptor`]) plus optional
//!   proc-macros (`#[hub]`, `#[hub_method]`, `#[hub_client]` via the default `macros` feature).
//! - Client proxies ([`ClientProxy`], [`SingleClientProxy`], [`HubClients`], [`HubCallerClients`],
//!   [`TypedClient`]), groups ([`GroupManager`]), and out-of-band [`HubContext`].
//! - Lifetime management ([`HubLifetimeManager`], [`DefaultHubLifetimeManager`],
//!   [`HubConnectionStore`], [`HubGroupList`], [`SerializedHubMessage`]).
//! - Hub filters ([`HubFilter`]), bidirectional streaming ([`StreamTracker`]), client return
//!   values ([`ClientResultsManager`]), stateful reconnect ([`ServerMessageBuffer`]),
//!   authorization & authentication refresh, and observability ([`HubActivityObserver`]).
//! - Reusable upstream `Specification.Tests` runners behind the `test-support` feature.

#![warn(missing_docs)]

pub mod activity;
pub mod auth;
pub mod client_results;
pub mod clients;
pub mod connection;
pub mod context;
pub mod dispatcher;
pub mod error;
pub mod filter;
pub mod groups;
pub mod handler;
pub mod hub;
pub mod lifetime;
pub mod machine;
pub mod message_buffer;
pub mod options;
pub mod serialized;
pub mod streaming;
#[cfg(feature = "test-support")]
pub mod test_support;

#[cfg(feature = "macros")]
pub use dxn_signalr_macros::{hub, hub_client, hub_method};
pub use dxn_signalr_protocol as protocol;

pub use activity::{HubActivityEvent, HubActivityObserver};
pub use auth::{
    validate_authentication_refresh, AuthenticationRefreshCallback, AuthenticationRefreshContext,
    AuthenticationRefreshedCallback, AuthorizationMetadata, AuthorizationPolicyProvider,
    AuthorizationRequirement, AuthorizePolicy, Claim, ClaimRequirement, ClaimsIdentity,
    ClaimsPrincipal, DefaultHubAuthorizationService, DefaultUserIdProvider,
    DenyAnonymousRequirement, HubAuthorizationService, HubInvocationResource, IdentityKind,
    UserIdProvider, CLAIM_NAME, CLAIM_NAME_IDENTIFIER, CLAIM_ROLE, CLAIM_UPN, DEFAULT_ISSUER,
};
pub use client_results::ClientResultsManager;
pub use clients::{
    AllClientProxy, AllClientsExceptProxy, ClientProxy, ClientProxyExt, DefaultHubCallerClients,
    DefaultHubClients, GroupExceptProxy, GroupProxy, HubCallerClients, HubClients,
    MultipleClientProxy, MultipleGroupProxy, MultipleUserProxy, ReturnTypeDescriptor,
    SingleClientProxy, SingleClientProxyExt, SingleClientProxyImpl, TypedClient,
    TypedHubCallerClients, TypedHubClients, UserProxy,
};
pub use connection::{
    AuthRefreshRegistration, CancellationToken, CancellationTokenSource,
    ConnectionAuthenticationRefreshFeature, FeatureCollection, HttpContextFeature,
    HubConnectionContext, HubConnectionStore, HubGroupList, InherentKeepAliveFeature,
    StatefulReconnectFeature,
};
pub use context::{HubCallerContext, HubContext, TypedHubContext};
pub use dispatcher::{DefaultHubDispatcher, HubDispatcher};
pub use error::{HubException, ServerError};
pub use filter::{
    HubDisconnectedNext, HubFilter, HubFilterFactory, HubFilterNext, HubInvocationContext,
    HubLifetimeContext, HubLifetimeNext,
};
pub use groups::{DefaultGroupManager, GroupManager};
pub use handler::{ConnectionHandler, HubConnectionHandler, TransportConnectionContext};
pub use hub::{
    DefaultHubActivator, DynamicHub, Hub, HubActivator, HubBuilder, HubDescriptor,
    HubMethodContext, HubMethodDescriptor, HubMethodKind, ServiceProvider, StreamMethodHandler,
    UnaryMethodHandler,
};
pub use lifetime::{DefaultHubLifetimeManager, HubLifetimeManager};
pub use machine::{
    step_connection, Clock, ConnectionMachine, ConnectionSnapshot, FrameSink, GroupStore,
    ManualClock, RawFrame, ServerAction, SystemClock, TimerScheduler,
};
pub use message_buffer::ServerMessageBuffer;
pub use options::{
    HubConnectionContextOptions, HubOptions, SignalRServerBuilder, DEFAULT_CLIENT_TIMEOUT_INTERVAL,
    DEFAULT_HANDSHAKE_TIMEOUT, DEFAULT_KEEP_ALIVE_INTERVAL,
    DEFAULT_MAXIMUM_PARALLEL_INVOCATIONS_PER_CLIENT, DEFAULT_MAXIMUM_RECEIVE_MESSAGE_SIZE,
    DEFAULT_STATEFUL_RECONNECT_BUFFER_SIZE, DEFAULT_STREAM_BUFFER_CAPACITY,
};
#[cfg(feature = "messagepack")]
pub use serialized::MessagePackHubProtocol;
pub use serialized::{
    DefaultHubProtocolResolver, EncodedArg, HubProtocol, HubProtocolResolver, JsonHubProtocol,
    SerializedHubMessage, SerializedMessage, ServerHubMessage,
};
pub use streaming::{ClientStreamReceiver, ServerStream, StreamItemDescriptor, StreamTracker};
