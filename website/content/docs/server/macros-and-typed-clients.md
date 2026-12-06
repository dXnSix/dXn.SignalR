---
title: Macros and typed clients
description: Define hubs with #[hub], override wire names with #[hub_method], attach authorization attributes, and generate strongly-typed #[hub_client] proxies.
group: Hubs
order: 30
---

`dxn-signalr-macros` (re-exported by `dxn-signalr-server` under the default `macros` feature) brings ASP.NET Core's attribute-driven hub model and strongly-typed `Hub<T>` client proxies to Rust with compile-time validation.

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    hub, hub_client, protocol::BoxFuture, CancellationToken, Hub, HubCallerClients,
    HubCallerContext, ServerError, TypedHubCallerClients,
};

#[hub_client]
pub trait NotificationClient {
    #[hub_method("Notify")]
    fn notify(&self, message: &str) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("ConfirmAction")]
    fn confirm_action(
        &self,
        prompt: &str,
        cancel: &CancellationToken,
    ) -> BoxFuture<'_, Result<bool, ServerError>>;
}

pub struct NotificationHub;
impl Hub for NotificationHub {}

#[hub]
impl NotificationHub {
    #[authorize("AdminOnly")]
    #[hub_method("BroadcastNotice")]
    pub async fn broadcast_notice(
        &self,
        clients: Arc<dyn HubCallerClients>,
        text: String,
    ) -> Result<(), ServerError> {
        let typed = TypedHubCallerClients::<NotificationClientProxy>::new(clients);
        typed.all().notify(&text).await
    }

    #[allow_anonymous]
    #[hub_method("AskCaller")]
    pub async fn ask_caller(
        &self,
        _ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        cancel: CancellationToken,
        prompt: String,
    ) -> Result<bool, ServerError> {
        let typed = TypedHubCallerClients::<NotificationClientProxy>::new(clients);
        typed.caller().confirm_action(&prompt, &cancel).await
    }
}
```

## `#[hub]` and generated methods

Applying `#[hub]` to an `impl MyHub` block discovers every `pub` instance method (`&self`) and generates two inherent helpers:

- `MyHub::discovered_hub_methods() -> &'static [&'static str]` — lists the wire method names.
- `MyHub::build_hub_descriptor(hub_name, hub: Arc<Self>) -> Result<HubDescriptor, ServerError>` — constructs a `HubDescriptor` with typed argument decoding, arity validation, upload stream binding, authorization metadata, and return-value serialization.

### Compile-time validation

Matching ASP.NET Core SignalR's hub contract, `#[hub]` rejects at compile time:

- **Generic hub methods** (`pub async fn foo<T>(&self, ...)`).
- **Case-insensitive overloading** (two public methods whose wire names collide under ASCII case folding, such as `Send` and `send`, or two methods renamed via `#[hub_method("Ping")]`).

### Method attributes

| Attribute | Effect |
|---|---|
| `#[hub_method("CustomWireName")]` | Overrides the exposed SignalR method name (ASP.NET Core `[HubMethodName("...")]`). |
| `#[authorize]` | Attaches `AuthorizationMetadata::DefaultAuthorize`. |
| `#[authorize("PolicyName")]` | Attaches `AuthorizationMetadata::NamedPolicy("PolicyName")`. |
| `#[allow_anonymous]` | Attaches `AuthorizationMetadata::AllowAnonymous`. |

### Automatic parameter injection

Parameters of these types are injected automatically and do **not** consume positional wire arguments:

| Parameter type | Injected value |
|---|---|
| `&HubCallerContext` or `HubCallerContext` | Current connection's caller context. |
| `&HubMethodContext` or `HubMethodContext` | Full method context (clients, groups, services, caller). |
| `Arc<dyn HubCallerClients>` | Caller-aware client proxies. |
| `Arc<dyn GroupManager>` | Group manager. |
| `&CancellationToken` or `CancellationToken` | Connection-aborted cancellation token. |
| `ClientStreamReceiver` | Bound client-to-server upload stream (ordered by `streamIds`). |

All other parameters (`String`, `&str`, `&[u8]`, primitives, Serde structs) are decoded positionally from wire arguments. Return types can be `()`, `T: Serialize`, `Result<(), ServerError>`, `Result<T, ServerError>`, `ServerStream`, or `Result<ServerStream, ServerError>`.

## `#[hub_client]` strongly-typed proxies

Applying `#[hub_client]` to `pub trait FooClient` generates `pub struct FooClientProxy` implementing both `FooClient` and `dxn_signalr_server::TypedClient`:

- Methods returning `BoxFuture<'_, Result<(), ServerError>>` call `ClientProxy::send_core` (or `send_core_with_cancellation` when a `CancellationToken` parameter is present).
- Methods returning `BoxFuture<'_, Result<T, ServerError>>` (for non-unit `T: DeserializeOwned`) call `SingleClientProxy::invoke_core` (server-to-client client results) and return `ServerError::InvalidOperation` if invoked on a multi-client proxy.
- `#[hub_method("...")]` on any trait method overrides its outgoing wire name.

Use `TypedHubContext::<NotificationClientProxy>::new(lifetime)` for strongly-typed out-of-band broadcasts from background tasks or HTTP handlers.

Next: [Streaming and client results](./streaming-and-client-results.md) or [Filters and authorization](./filters-and-authorization.md).
