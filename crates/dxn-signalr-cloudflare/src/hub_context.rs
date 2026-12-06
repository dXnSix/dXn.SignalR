//! Internal DO dispatch commands (`/__dispatch`), cross-shard `WireCompletionOutcome`, and
//! external [`CloudflareHubContext`] for pushing messages from external Workers, Queues, Cron
//! triggers, or HTTP endpoints into single-shard or multi-shard Durable Objects.

use std::sync::Arc;

#[cfg(feature = "messagepack")]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use dxn_signalr_protocol::{BoxFuture, OwnedCompletionOutcome, OwnedPayload};
use dxn_signalr_server::{
    EncodedArg, HubConnectionContext, HubContext, HubLifetimeManager, ReturnTypeDescriptor,
    ServerError,
};
use serde::{Deserialize, Serialize};

use crate::{
    error::CloudflareError,
    multi_shard::{CoordinatorCommand, CoordinatorResponse},
    platform::DoShardClient,
};

/// Wire-serializable form of [`OwnedCompletionOutcome`] preserving raw JSON or MessagePack
/// payloads across Durable Object boundaries (`RawResult` forwarding).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WireCompletionOutcome {
    /// Client returned a raw JSON value.
    JsonResult {
        /// Raw JSON text as received from the client.
        raw_json: String,
    },
    /// Client returned raw MessagePack bytes (base64url-encoded for internal JSON RPC).
    MessagePackResult {
        /// Base64url-encoded MessagePack bytes.
        raw_b64: String,
    },
    /// Client returned void (no result).
    Void,
    /// Client returned an error string (`HubException`).
    Error {
        /// Error message provided by the client.
        message: String,
    },
}

impl WireCompletionOutcome {
    /// Converts an [`OwnedCompletionOutcome`] into a wire-serializable [`WireCompletionOutcome`].
    pub fn from_owned(outcome: &OwnedCompletionOutcome) -> Self {
        match outcome {
            OwnedCompletionOutcome::Result(payload) => match payload {
                OwnedPayload::Json(raw) => WireCompletionOutcome::JsonResult {
                    raw_json: raw.get().to_string(),
                },
                OwnedPayload::JsonMember { .. } => {
                    let raw_json = payload
                        .decode::<serde_json::Value>()
                        .ok()
                        .and_then(|v| serde_json::to_string(&v).ok())
                        .unwrap_or_else(|| "null".to_string());
                    WireCompletionOutcome::JsonResult { raw_json }
                }
                #[cfg(feature = "messagepack")]
                OwnedPayload::MessagePack(bytes) => WireCompletionOutcome::MessagePackResult {
                    raw_b64: URL_SAFE_NO_PAD.encode(bytes),
                },
                #[cfg(not(feature = "messagepack"))]
                #[allow(unreachable_patterns)]
                _ => WireCompletionOutcome::Error {
                    message: "MessagePack feature is not enabled in dxn-signalr-cloudflare"
                        .to_string(),
                },
            },
            OwnedCompletionOutcome::Void => WireCompletionOutcome::Void,
            OwnedCompletionOutcome::Error(message) => WireCompletionOutcome::Error {
                message: message.clone(),
            },
        }
    }

    /// Reconstructs an [`OwnedCompletionOutcome`] from this wire payload.
    pub fn into_owned(self) -> Result<OwnedCompletionOutcome, CloudflareError> {
        match self {
            WireCompletionOutcome::JsonResult { raw_json } => {
                let raw = serde_json::value::RawValue::from_string(raw_json)?;
                Ok(OwnedCompletionOutcome::Result(OwnedPayload::Json(raw)))
            }
            WireCompletionOutcome::MessagePackResult { raw_b64 } => {
                #[cfg(feature = "messagepack")]
                {
                    let bytes = URL_SAFE_NO_PAD
                        .decode(raw_b64)
                        .map_err(|e| CloudflareError::Serialization(e.to_string()))?;
                    Ok(OwnedCompletionOutcome::Result(OwnedPayload::MessagePack(
                        bytes,
                    )))
                }
                #[cfg(not(feature = "messagepack"))]
                {
                    let _ = raw_b64;
                    Err(CloudflareError::Serialization(
                        "MessagePack feature is not enabled on this shard".to_string(),
                    ))
                }
            }
            WireCompletionOutcome::Void => Ok(OwnedCompletionOutcome::Void),
            WireCompletionOutcome::Error { message } => Ok(OwnedCompletionOutcome::Error(message)),
        }
    }
}

/// Internal control command sent to a `SignalRHubDO` over `https://signalr.internal/__dispatch`.
///
/// The public Edge Worker router MUST strictly reject external requests to `/__dispatch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum HubControlCommand {
    /// Broadcast `method(args)` to all connections hosted on this shard.
    SendAll {
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Broadcast `method(args)` to all connections hosted on this shard except `excluded`.
    SendAllExcept {
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
        /// Excluded connection IDs.
        excluded: Vec<String>,
    },
    /// Send `method(args)` to a specific `conn_id` on this shard.
    SendConnection {
        /// Target connection ID.
        conn_id: String,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Send `method(args)` to the specified `conn_ids` hosted on this shard.
    SendConnections {
        /// Target connection IDs.
        conn_ids: Vec<String>,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Send `method(args)` to all members of `group` hosted on this shard.
    SendGroup {
        /// Target group name.
        group: String,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Send `method(args)` to members of `group` except `excluded`.
    SendGroupExcept {
        /// Target group name.
        group: String,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
        /// Excluded connection IDs.
        excluded: Vec<String>,
    },
    /// Send `method(args)` to all members of any of `groups` hosted on this shard.
    SendGroups {
        /// Target group names.
        groups: Vec<String>,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Send `method(args)` to all connections of `user_id` hosted on this shard.
    SendUser {
        /// Target user ID.
        user_id: String,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Send `method(args)` to all connections of any of `user_ids` hosted on this shard.
    SendUsers {
        /// Target user IDs.
        user_ids: Vec<String>,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Add `conn_id` (if hosted on this shard) to `group`.
    AddToGroup {
        /// Target connection ID.
        conn_id: String,
        /// Group name.
        group: String,
    },
    /// Remove `conn_id` (if hosted on this shard) from `group`.
    RemoveFromGroup {
        /// Target connection ID.
        conn_id: String,
        /// Group name.
        group: String,
    },
    /// Forward a cross-shard server-to-client `InvokeAsync` request to the shard hosting `conn_id`.
    InvokeConnection {
        /// Target connection ID.
        conn_id: String,
        /// Globally unique server-generated invocation ID.
        invocation_id: String,
        /// Shard ID where the caller is awaiting the result.
        origin_shard: String,
        /// Target client method name.
        method: String,
        /// Positional method arguments.
        args: Vec<EncodedArg>,
    },
    /// Forward a client's raw completion outcome back to the `origin_shard` awaiting `invocation_id`.
    DeliverClientResult {
        /// Connection ID that produced the completion.
        conn_id: String,
        /// Invocation ID being completed.
        invocation_id: String,
        /// Raw completion outcome (`Result` / `Void` / `Error`).
        outcome: WireCompletionOutcome,
    },
    /// Notify an origin shard that `conn_id` disconnected before completing pending client results.
    AbortClientResults {
        /// Disconnected connection ID.
        conn_id: String,
    },
}

/// Response returned by a `SignalRHubDO`'s `/__dispatch` handler.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum HubControlResponse {
    /// Command executed cleanly.
    Ok,
    /// Target connection was hosted on this shard and received the invocation.
    Delivered,
    /// Target connection was not hosted on this shard.
    ConnectionNotFound,
    /// Group transition result for remote `AddToGroup`/`RemoveFromGroup`.
    GroupUpdated {
        /// Whether the group transitioned `0 -> 1` on this shard.
        became_non_empty: bool,
        /// Whether the group transitioned `1 -> 0` on this shard.
        became_empty: bool,
    },
    /// Command failed with an error message.
    Error {
        /// Error description.
        message: String,
    },
}

/// External producer target mode for [`CloudflareHubContext`].
#[derive(Clone)]
enum HubContextTarget {
    SingleShard(String),
    GlobalCoordinator,
}

/// External `IHubContext` handle for Cloudflare Workers, Queues, Cron Triggers, or HTTP handlers
/// to push SignalR messages and manage groups on either a specific Durable Object shard or
/// globally across all shards via `SignalRCoordinatorDO`.
#[derive(Clone)]
pub struct CloudflareHubContext {
    client: Arc<dyn DoShardClient>,
    target: HubContextTarget,
}

impl CloudflareHubContext {
    /// Targets a single Durable Object shard (`shard_id`) via internal `/__dispatch`.
    pub fn for_shard(client: Arc<dyn DoShardClient>, shard_id: impl Into<String>) -> Self {
        Self {
            client,
            target: HubContextTarget::SingleShard(shard_id.into()),
        }
    }

    /// Targets all shards globally via `SignalRCoordinatorDO` parallel fan-out.
    pub fn global(client: Arc<dyn DoShardClient>) -> Self {
        Self {
            client,
            target: HubContextTarget::GlobalCoordinator,
        }
    }

    /// Convenience constructor on `wasm32` targeting a named shard in Durable Object binding
    /// `binding` (e.g. `"SIGNALR_HUB"`).
    #[cfg(target_arch = "wasm32")]
    pub fn for_partition(env: &worker::Env, binding: &str, shard_id: impl Into<String>) -> Self {
        let client = Arc::new(crate::platform::worker_impl::WorkerShardClient::new(
            env.clone(),
            binding,
            None,
        ));
        Self::for_shard(client, shard_id)
    }

    /// Convenience constructor on `wasm32` targeting global multi-shard fan-out via
    /// `coordinator_binding` (e.g. `"SIGNALR_COORDINATOR"`).
    #[cfg(target_arch = "wasm32")]
    pub fn global_from_env(
        env: &worker::Env,
        hub_binding: &str,
        coordinator_binding: &str,
    ) -> Self {
        let client = Arc::new(crate::platform::worker_impl::WorkerShardClient::new(
            env.clone(),
            hub_binding,
            Some(coordinator_binding.to_string()),
        ));
        Self::global(client)
    }

    /// Dispatches a raw [`HubControlCommand`] to the configured target (single shard or global
    /// coordinator).
    pub async fn dispatch(
        &self,
        command: HubControlCommand,
    ) -> Result<HubControlResponse, CloudflareError> {
        match &self.target {
            HubContextTarget::SingleShard(shard) => {
                self.client.dispatch_to_shard(shard, command).await
            }
            HubContextTarget::GlobalCoordinator => {
                match self
                    .client
                    .dispatch_to_coordinator(CoordinatorCommand::Fanout { command })
                    .await?
                {
                    CoordinatorResponse::Ok | CoordinatorResponse::Shards { .. } => {
                        Ok(HubControlResponse::Ok)
                    }
                    CoordinatorResponse::Shard { .. } => Ok(HubControlResponse::Delivered),
                    CoordinatorResponse::Error { message } => {
                        Ok(HubControlResponse::Error { message })
                    }
                }
            }
        }
    }

    /// Wraps this [`CloudflareHubContext`] as a standard [`dxn_signalr_server::HubContext`].
    pub fn as_hub_context<H>(&self) -> HubContext<H> {
        HubContext::new(Arc::new(self.clone()))
    }
}

impl HubLifetimeManager for CloudflareHubContext {
    fn on_connected<'a>(
        &'a self,
        _conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async {
            Err(ServerError::NotSupported(
                "CloudflareHubContext is an external producer and does not host connections"
                    .to_string(),
            ))
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        _conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async {
            Err(ServerError::NotSupported(
                "CloudflareHubContext is an external producer and does not host connections"
                    .to_string(),
            ))
        })
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendAll {
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendAllExcept {
                method: method.to_string(),
                args: args.to_vec(),
                excluded: excluded.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendConnection {
                conn_id: conn_id.to_string(),
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendConnections {
                conn_ids: conn_ids.to_vec(),
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendGroup {
                group: group.to_string(),
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendGroupExcept {
                group: group.to_string(),
                method: method.to_string(),
                args: args.to_vec(),
                excluded: excluded.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendGroups {
                groups: groups.to_vec(),
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendUser {
                user_id: user_id.to_string(),
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::SendUsers {
                user_ids: user_ids.to_vec(),
                method: method.to_string(),
                args: args.to_vec(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::AddToGroup {
                conn_id: conn_id.to_string(),
                group: group.to_string(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.dispatch(HubControlCommand::RemoveFromGroup {
                conn_id: conn_id.to_string(),
                group: group.to_string(),
            })
            .await
            .map(|_| ())
            .map_err(ServerError::from)
        })
    }

    fn invoke_connection<'a>(
        &'a self,
        _conn_id: &'a str,
        _method: &'a str,
        _args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async {
            Err(ServerError::NotSupported(
                "external CloudflareHubContext cannot directly await client results; invoke from inside a Durable Object shard"
                    .to_string(),
            ))
        })
    }

    fn set_connection_result<'a>(
        &'a self,
        _conn_id: &'a str,
        _invocation_id: &'a str,
        _outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }

    fn try_get_return_type(&self, _invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        None
    }
}
