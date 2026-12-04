# Macros and typed clients

`dxn-signalr-macros` (re-exported by `dxn-signalr-server` when the default `macros` feature is
enabled) provides three procedural macros that mirror ASP.NET Core's attribute-driven hub model
and strongly-typed `Hub<T>` client proxies.

## `#[hub]` and `#[hub_method("...")]`

Apply `#[hub]` to an `impl MyHub` block to discover all `pub` instance methods (`&self`) and
generate two inherent helper methods on `MyHub`:

- `MyHub::discovered_hub_methods() -> &'static [&'static str]` — returns the wire method names.
- `MyHub::build_hub_descriptor(hub_name, hub: Arc<Self>) -> Result<HubDescriptor, ServerError>` —
  builds a complete `HubDescriptor` with typed argument decoding, argument-count validation, upload
  stream binding, authorization metadata, and return-value serialization.

### Compile-time validation

Matching ASP.NET Core SignalR's hub rules, `#[hub]` rejects at compile time:

- **Generic hub methods** (`pub async fn foo<T>(&self, ...)`).
- **Case-insensitive overloading** (two public methods whose wire names collide under ASCII
  case folding, such as `Send` and `send`, or two methods renamed via `#[hub_method("Ping")]`).

### Wire name overrides and authorization attributes

Inside a `#[hub]` block, you can annotate individual public methods with:

- `#[hub_method("CustomWireName")]` — overrides the exposed SignalR method name (ASP.NET Core's
  `[HubMethodName("...")]`).
- `#[authorize]` — attaches `AuthorizationMetadata::DefaultAuthorize`.
- `#[authorize("PolicyName")]` — attaches `AuthorizationMetadata::NamedPolicy("PolicyName")`.
- `#[allow_anonymous]` — attaches `AuthorizationMetadata::AllowAnonymous`.

### Automatic parameter injection

Parameters of the following types are injected automatically by `#[hub]` and do **not** consume
positional wire arguments from the client:

| Parameter type | Injected value |
|---|---|
| `&HubCallerContext` or `HubCallerContext` | Current connection's caller context |
| `&HubMethodContext` or `HubMethodContext` | Full method context (clients, groups, services, caller) |
| `Arc<dyn HubCallerClients>` | Caller-aware client proxies |
| `Arc<dyn GroupManager>` | Group manager |
| `&CancellationToken` or `CancellationToken` | Connection aborted cancellation token |
| `ClientStreamReceiver` | Bound client-to-server upload stream (ordered by `streamIds`) |

All other parameters (`String`, `&str`, `&[u8]`, primitives, Serde structs) are decoded
positionally from incoming wire arguments. Return types can be `()`, `T: Serialize`,
`Result<(), ServerError>`, `Result<T, ServerError>`, `ServerStream`, or
`Result<ServerStream, ServerError>`.

## `#[hub_client]` strongly-typed proxies

Apply `#[hub_client]` to a trait `pub trait FooClient` to generate `pub struct FooClientProxy`
implementing both `FooClient` and `dxn_signalr_server::TypedClient`:

- Trait methods returning `BoxFuture<'_, Result<(), ServerError>>` invoke
  `ClientProxy::send_core` (or `send_core_with_cancellation` when a `CancellationToken` parameter
  is present).
- Trait methods returning `BoxFuture<'_, Result<T, ServerError>>` (for non-unit `T: DeserializeOwned`)
  invoke `SingleClientProxy::invoke_core` (server-to-client client results) and reject calls made
  on a multi-client proxy with `ServerError::InvalidOperation`.
- `#[hub_method("...")]` on any trait method overrides its outgoing wire name.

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

Use `TypedHubContext::<NotificationClientProxy>::new(lifetime)` for out-of-band strongly-typed
broadcasts from background tasks or HTTP handlers.
