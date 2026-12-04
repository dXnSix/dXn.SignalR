//! Multi-shard Durable Objects coordination: [`SignalRCoordinatorCore`] (SQLite shard directory
//! and parallel fan-out) and [`MultiShardCloudflareLifetimeManager`] (full cross-shard
//! [`HubLifetimeManager`] passing all 23 upstream `ScaleoutHubLifetimeManagerTests`).

use std::{collections::HashSet, sync::Arc};

use dxn_signalr_protocol::{BoxFuture, OwnedCompletionOutcome, OwnedPayload};
use dxn_signalr_server::{
    CancellationToken, EncodedArg, HubConnectionContext, HubLifetimeManager, ReturnTypeDescriptor,
    ServerError,
};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};

use crate::{
    error::CloudflareError,
    hub_context::{HubControlCommand, HubControlResponse, WireCompletionOutcome},
    lifetime::DoLocalLifetimeManager,
    platform::{DoShardClient, DoSqlStorage, DoState, SqlValue},
};

/// Default TTL in milliseconds for durable cross-shard pending client-result entries in SQLite.
pub const DEFAULT_CROSS_SHARD_RESULT_TTL_MS: i64 = 60_000;

/// Internal command sent to `SignalRCoordinatorDO` over `https://signalr.internal/__coordinator`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum CoordinatorCommand {
    /// Registers an active shard in the directory.
    RegisterShard {
        /// Shard identifier.
        shard_id: String,
    },
    /// Unregisters a shard and purges all its directory mappings.
    UnregisterShard {
        /// Shard identifier.
        shard_id: String,
    },
    /// Registers a newly connected SignalR connection on `shard_id`.
    RegisterConnection {
        /// SignalR connection ID.
        conn_id: String,
        /// Hosting Durable Object shard ID.
        shard_id: String,
        /// Optional authenticated user ID.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user_id: Option<String>,
    },
    /// Unregisters a disconnected SignalR connection and updates user/group shard indices on
    /// `1 -> 0` last-member transitions.
    UnregisterConnection {
        /// Disconnected SignalR connection ID.
        conn_id: String,
        /// Hosting Durable Object shard ID.
        shard_id: String,
        /// Optional authenticated user ID.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user_id: Option<String>,
        /// Whether this was the last local connection for `user_id` on `shard_id`.
        last_for_user_on_shard: bool,
        /// Groups that became empty on `shard_id` as a result of this disconnect.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        emptied_groups: Vec<String>,
    },
    /// Records that `shard_id` now has at least one member of `group` (`0 -> 1` transition).
    JoinGroup {
        /// Group name.
        group: String,
        /// Shard identifier.
        shard_id: String,
    },
    /// Records that `shard_id` no longer has any members of `group` (`1 -> 0` transition).
    LeaveGroup {
        /// Group name.
        group: String,
        /// Shard identifier.
        shard_id: String,
    },
    /// Lists all active shard IDs.
    ListAllShards,
    /// Lists shard IDs currently hosting at least one member of `group`.
    ShardsForGroup {
        /// Group name.
        group: String,
    },
    /// Lists distinct shard IDs hosting members of any group in `groups`.
    ShardsForGroups {
        /// Group names.
        groups: Vec<String>,
    },
    /// Lists shard IDs currently hosting at least one connection for `user_id`.
    ShardsForUser {
        /// User identifier.
        user_id: String,
    },
    /// Lists distinct shard IDs hosting connections for any user in `user_ids`.
    ShardsForUsers {
        /// User identifiers.
        user_ids: Vec<String>,
    },
    /// Looks up the shard currently hosting `conn_id`.
    ShardForConnection {
        /// Connection identifier.
        conn_id: String,
    },
    /// Fans out a [`HubControlCommand`] across all relevant shards in parallel.
    Fanout {
        /// Control command to fan out across matching shards.
        command: HubControlCommand,
    },
}

/// Response returned by `SignalRCoordinatorDO`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CoordinatorResponse {
    /// Mutation or fan-out succeeded.
    Ok,
    /// List of matching shard IDs.
    Shards {
        /// Matching shard identifiers.
        shards: Vec<String>,
    },
    /// Optional single shard hosting a connection.
    Shard {
        /// Hosting shard identifier, if connected.
        shard: Option<String>,
    },
    /// Error response.
    Error {
        /// Error description.
        message: String,
    },
}

/// Hibernation-safe SQLite-backed directory and parallel fan-out coordinator
/// (`SignalRCoordinatorDO` core).
///
/// Tracks `group_name -> shards`, `user_id -> shards`, `connection_id -> shard`, and active
/// shards strictly in Durable Object SQLite so coordinator hibernation loses zero routing state.
pub struct SignalRCoordinatorCore {
    sql: Arc<dyn DoSqlStorage>,
    shard_client: Option<Arc<dyn DoShardClient>>,
}

impl SignalRCoordinatorCore {
    /// Creates a [`SignalRCoordinatorCore`] backed by `state`'s SQLite storage and initializes
    /// its directory schema idempotently.
    pub fn new(
        state: Arc<dyn DoState>,
        shard_client: Option<Arc<dyn DoShardClient>>,
    ) -> Result<Self, CloudflareError> {
        let core = Self {
            sql: state.sql(),
            shard_client,
        };
        core.init_schema()?;
        Ok(core)
    }

    /// Initializes the coordinator SQLite directory tables idempotently.
    pub fn init_schema(&self) -> Result<(), CloudflareError> {
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS coord_shards (\
                shard_id TEXT PRIMARY KEY\
             ) WITHOUT ROWID",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS coord_connections (\
                connection_id TEXT PRIMARY KEY,\
                shard_id TEXT NOT NULL,\
                user_id TEXT\
             ) WITHOUT ROWID",
            &[],
        )?;
        self.sql.exec(
            "CREATE INDEX IF NOT EXISTS idx_coord_connections_shard \
             ON coord_connections (shard_id)",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS coord_group_shards (\
                group_name TEXT NOT NULL,\
                shard_id TEXT NOT NULL,\
                PRIMARY KEY (group_name, shard_id)\
             ) WITHOUT ROWID",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS coord_user_shards (\
                user_id TEXT NOT NULL,\
                shard_id TEXT NOT NULL,\
                PRIMARY KEY (user_id, shard_id)\
             ) WITHOUT ROWID",
            &[],
        )?;
        Ok(())
    }

    /// Handles a [`CoordinatorCommand`] against SQLite (and dispatches in parallel for `Fanout`).
    pub async fn handle_command(
        &self,
        command: CoordinatorCommand,
    ) -> Result<CoordinatorResponse, CloudflareError> {
        match command {
            CoordinatorCommand::RegisterShard { shard_id } => {
                self.sql.exec(
                    "INSERT OR IGNORE INTO coord_shards (shard_id) VALUES (?)",
                    &[SqlValue::from(shard_id)],
                )?;
                Ok(CoordinatorResponse::Ok)
            }
            CoordinatorCommand::UnregisterShard { shard_id } => {
                self.sql.exec(
                    "DELETE FROM coord_connections WHERE shard_id = ?",
                    &[SqlValue::from(shard_id.as_str())],
                )?;
                self.sql.exec(
                    "DELETE FROM coord_group_shards WHERE shard_id = ?",
                    &[SqlValue::from(shard_id.as_str())],
                )?;
                self.sql.exec(
                    "DELETE FROM coord_user_shards WHERE shard_id = ?",
                    &[SqlValue::from(shard_id.as_str())],
                )?;
                self.sql.exec(
                    "DELETE FROM coord_shards WHERE shard_id = ?",
                    &[SqlValue::from(shard_id)],
                )?;
                Ok(CoordinatorResponse::Ok)
            }
            CoordinatorCommand::RegisterConnection {
                conn_id,
                shard_id,
                user_id,
            } => {
                self.sql.exec(
                    "INSERT OR IGNORE INTO coord_shards (shard_id) VALUES (?)",
                    &[SqlValue::from(shard_id.as_str())],
                )?;
                self.sql.exec(
                    "INSERT OR REPLACE INTO coord_connections (connection_id, shard_id, user_id) \
                     VALUES (?, ?, ?)",
                    &[
                        SqlValue::from(conn_id),
                        SqlValue::from(shard_id.as_str()),
                        SqlValue::from(user_id.clone()),
                    ],
                )?;
                if let Some(uid) = user_id {
                    if !uid.is_empty() {
                        self.sql.exec(
                            "INSERT OR IGNORE INTO coord_user_shards (user_id, shard_id) \
                             VALUES (?, ?)",
                            &[SqlValue::from(uid), SqlValue::from(shard_id)],
                        )?;
                    }
                }
                Ok(CoordinatorResponse::Ok)
            }
            CoordinatorCommand::UnregisterConnection {
                conn_id,
                shard_id,
                user_id,
                last_for_user_on_shard,
                emptied_groups,
            } => {
                self.sql.exec(
                    "DELETE FROM coord_connections WHERE connection_id = ?",
                    &[SqlValue::from(conn_id)],
                )?;
                if last_for_user_on_shard {
                    if let Some(uid) = user_id {
                        self.sql.exec(
                            "DELETE FROM coord_user_shards WHERE user_id = ? AND shard_id = ?",
                            &[SqlValue::from(uid), SqlValue::from(shard_id.as_str())],
                        )?;
                    }
                }
                for group in emptied_groups {
                    self.sql.exec(
                        "DELETE FROM coord_group_shards WHERE group_name = ? AND shard_id = ?",
                        &[SqlValue::from(group), SqlValue::from(shard_id.as_str())],
                    )?;
                }
                Ok(CoordinatorResponse::Ok)
            }
            CoordinatorCommand::JoinGroup { group, shard_id } => {
                self.sql.exec(
                    "INSERT OR IGNORE INTO coord_shards (shard_id) VALUES (?)",
                    &[SqlValue::from(shard_id.as_str())],
                )?;
                self.sql.exec(
                    "INSERT OR IGNORE INTO coord_group_shards (group_name, shard_id) VALUES (?, ?)",
                    &[SqlValue::from(group), SqlValue::from(shard_id)],
                )?;
                Ok(CoordinatorResponse::Ok)
            }
            CoordinatorCommand::LeaveGroup { group, shard_id } => {
                self.sql.exec(
                    "DELETE FROM coord_group_shards WHERE group_name = ? AND shard_id = ?",
                    &[SqlValue::from(group), SqlValue::from(shard_id)],
                )?;
                Ok(CoordinatorResponse::Ok)
            }
            CoordinatorCommand::ListAllShards => Ok(CoordinatorResponse::Shards {
                shards: self.list_all_shards()?,
            }),
            CoordinatorCommand::ShardsForGroup { group } => Ok(CoordinatorResponse::Shards {
                shards: self.shards_for_group(&group)?,
            }),
            CoordinatorCommand::ShardsForGroups { groups } => Ok(CoordinatorResponse::Shards {
                shards: self.shards_for_groups(&groups)?,
            }),
            CoordinatorCommand::ShardsForUser { user_id } => Ok(CoordinatorResponse::Shards {
                shards: self.shards_for_user(&user_id)?,
            }),
            CoordinatorCommand::ShardsForUsers { user_ids } => Ok(CoordinatorResponse::Shards {
                shards: self.shards_for_users(&user_ids)?,
            }),
            CoordinatorCommand::ShardForConnection { conn_id } => Ok(CoordinatorResponse::Shard {
                shard: self.shard_for_connection(&conn_id)?,
            }),
            CoordinatorCommand::Fanout { command: cmd } => self.handle_fanout(cmd).await,
        }
    }

    /// Clears all directory tables (useful for resetting coordinator state cleanly).
    pub fn clear_all(&self) -> Result<(), CloudflareError> {
        self.sql.exec("DELETE FROM coord_connections", &[])?;
        self.sql.exec("DELETE FROM coord_group_shards", &[])?;
        self.sql.exec("DELETE FROM coord_user_shards", &[])?;
        self.sql.exec("DELETE FROM coord_shards", &[])?;
        Ok(())
    }

    fn list_all_shards(&self) -> Result<Vec<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT shard_id FROM coord_shards ORDER BY shard_id ASC",
            &[],
        )?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                r.first()
                    .and_then(SqlValue::as_text)
                    .map(ToString::to_string)
            })
            .collect())
    }

    fn shards_for_group(&self, group: &str) -> Result<Vec<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT shard_id FROM coord_group_shards WHERE group_name = ? ORDER BY shard_id ASC",
            &[SqlValue::from(group)],
        )?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                r.first()
                    .and_then(SqlValue::as_text)
                    .map(ToString::to_string)
            })
            .collect())
    }

    fn shards_for_groups(&self, groups: &[String]) -> Result<Vec<String>, CloudflareError> {
        let mut set = HashSet::new();
        for g in groups {
            for s in self.shards_for_group(g)? {
                set.insert(s);
            }
        }
        let mut out: Vec<String> = set.into_iter().collect();
        out.sort();
        Ok(out)
    }

    fn shards_for_user(&self, user_id: &str) -> Result<Vec<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT shard_id FROM coord_user_shards WHERE user_id = ? ORDER BY shard_id ASC",
            &[SqlValue::from(user_id)],
        )?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                r.first()
                    .and_then(SqlValue::as_text)
                    .map(ToString::to_string)
            })
            .collect())
    }

    fn shards_for_users(&self, user_ids: &[String]) -> Result<Vec<String>, CloudflareError> {
        let mut set = HashSet::new();
        for u in user_ids {
            for s in self.shards_for_user(u)? {
                set.insert(s);
            }
        }
        let mut out: Vec<String> = set.into_iter().collect();
        out.sort();
        Ok(out)
    }

    fn shard_for_connection(&self, conn_id: &str) -> Result<Option<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT shard_id FROM coord_connections WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        Ok(rows
            .first()
            .and_then(|r| r.first())
            .and_then(SqlValue::as_text)
            .map(ToString::to_string))
    }

    async fn handle_fanout(
        &self,
        cmd: HubControlCommand,
    ) -> Result<CoordinatorResponse, CloudflareError> {
        let Some(ref client) = self.shard_client else {
            return Err(CloudflareError::InvalidConfig(
                "coordinator requires a DoShardClient to execute Fanout".to_string(),
            ));
        };

        let target_shards: Vec<String> = match &cmd {
            HubControlCommand::SendAll { .. } | HubControlCommand::SendAllExcept { .. } => {
                self.list_all_shards()?
            }
            HubControlCommand::SendConnection { conn_id, .. }
            | HubControlCommand::AddToGroup { conn_id, .. }
            | HubControlCommand::RemoveFromGroup { conn_id, .. }
            | HubControlCommand::InvokeConnection { conn_id, .. } => {
                self.shard_for_connection(conn_id)?.into_iter().collect()
            }
            HubControlCommand::SendConnections { conn_ids, .. } => {
                let mut set = HashSet::new();
                for cid in conn_ids {
                    if let Some(s) = self.shard_for_connection(cid)? {
                        set.insert(s);
                    }
                }
                let mut out: Vec<String> = set.into_iter().collect();
                out.sort();
                out
            }
            HubControlCommand::SendGroup { group, .. }
            | HubControlCommand::SendGroupExcept { group, .. } => self.shards_for_group(group)?,
            HubControlCommand::SendGroups { groups, .. } => self.shards_for_groups(groups)?,
            HubControlCommand::SendUser { user_id, .. } => self.shards_for_user(user_id)?,
            HubControlCommand::SendUsers { user_ids, .. } => self.shards_for_users(user_ids)?,
            HubControlCommand::DeliverClientResult { .. }
            | HubControlCommand::AbortClientResults { .. } => self.list_all_shards()?,
        };

        if target_shards.is_empty() {
            return Ok(CoordinatorResponse::Ok);
        }

        let futs = target_shards
            .iter()
            .map(|shard| client.dispatch_to_shard(shard, cmd.clone()));
        let _ = join_all(futs).await;
        Ok(CoordinatorResponse::Ok)
    }
}

/// Multi-shard Durable Objects [`HubLifetimeManager`] coordinating across shards via
/// `SignalRCoordinatorDO` and parallel inter-DO `/__dispatch` fan-out.
///
/// Features:
/// - **Local fast-path** for `send_connection` and `invoke_connection` targeting a local socket
///   (zero coordinator / backplane publish, matching ASP.NET Core scaleout spec 12/23).
/// - **Minimal coordinator writes**: group membership notifications are sent to
///   `SignalRCoordinatorDO` strictly on `0 -> 1` (first local member) and `1 -> 0` (last local
///   member) transitions.
/// - **Parallel `join_all` fan-out** across all target shards with per-shard and per-socket fault
///   isolation.
/// - **Cross-shard `InvokeAsync` + `RawResult` forwarding**: stores pending invocation provenance
///   in SQLite `signalr_pending_results` on the target shard so completion replies survive target
///   hibernation and cleanly abort remote callers if the client disconnects.
pub struct MultiShardCloudflareLifetimeManager {
    local: Arc<DoLocalLifetimeManager>,
    client: Arc<dyn DoShardClient>,
    result_ttl_ms: i64,
}

impl MultiShardCloudflareLifetimeManager {
    /// Creates a new [`MultiShardCloudflareLifetimeManager`] wrapping `local` and `client`.
    pub fn new(local: Arc<DoLocalLifetimeManager>, client: Arc<dyn DoShardClient>) -> Self {
        Self {
            local,
            client,
            result_ttl_ms: DEFAULT_CROSS_SHARD_RESULT_TTL_MS,
        }
    }

    /// Configures the TTL in milliseconds for cross-shard pending client results.
    pub fn with_result_ttl_ms(mut self, ttl_ms: i64) -> Self {
        self.result_ttl_ms = ttl_ms.max(1);
        self
    }

    /// Returns a reference to the local [`DoLocalLifetimeManager`].
    pub fn local(&self) -> &Arc<DoLocalLifetimeManager> {
        &self.local
    }

    /// Returns this shard's logical identifier.
    pub fn shard_id(&self) -> String {
        self.local.state().shard_id()
    }

    /// Returns a reference to the inter-DO [`DoShardClient`].
    pub fn shard_client(&self) -> &Arc<dyn DoShardClient> {
        &self.client
    }

    async fn query_shards(&self, cmd: CoordinatorCommand) -> Result<Vec<String>, ServerError> {
        match self
            .client
            .dispatch_to_coordinator(cmd)
            .await
            .map_err(ServerError::from)?
        {
            CoordinatorResponse::Shards { shards } => Ok(shards),
            CoordinatorResponse::Shard { shard } => Ok(shard.into_iter().collect()),
            CoordinatorResponse::Ok => Ok(Vec::new()),
            CoordinatorResponse::Error { message } => Err(ServerError::Io(message)),
        }
    }

    async fn fanout_remote_shards(&self, target_shards: Vec<String>, cmd: HubControlCommand) {
        let my_shard = self.shard_id();
        let remotes: Vec<String> = target_shards
            .into_iter()
            .filter(|s| s != &my_shard)
            .collect();
        if remotes.is_empty() {
            return;
        }
        let futs = remotes
            .iter()
            .map(|shard| self.client.dispatch_to_shard(shard, cmd.clone()));
        // Per-shard fault isolation: one unreachable/failing remote shard must never throw.
        let _ = join_all(futs).await;
    }

    /// Handles an incoming internal `/__dispatch` [`HubControlCommand`] targeted at this shard.
    pub async fn handle_internal_dispatch(
        &self,
        command: HubControlCommand,
    ) -> Result<HubControlResponse, CloudflareError> {
        match command {
            HubControlCommand::SendAll { method, args } => {
                let _ = self.local.send_all(&method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendAllExcept {
                method,
                args,
                excluded,
            } => {
                let _ = self.local.send_all_except(&method, &args, &excluded).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendConnection {
                conn_id,
                method,
                args,
            } => {
                let _ = self.local.send_connection(&conn_id, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendConnections {
                conn_ids,
                method,
                args,
            } => {
                let _ = self.local.send_connections(&conn_ids, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendGroup {
                group,
                method,
                args,
            } => {
                let _ = self.local.send_group(&group, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendGroupExcept {
                group,
                method,
                args,
                excluded,
            } => {
                let _ = self
                    .local
                    .send_group_except(&group, &method, &args, &excluded)
                    .await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendGroups {
                groups,
                method,
                args,
            } => {
                let _ = self.local.send_groups(&groups, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendUser {
                user_id,
                method,
                args,
            } => {
                let _ = self.local.send_user(&user_id, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::SendUsers {
                user_ids,
                method,
                args,
            } => {
                let _ = self.local.send_users(&user_ids, &method, &args).await;
                Ok(HubControlResponse::Ok)
            }
            HubControlCommand::AddToGroup { conn_id, group } => {
                let Some(transition) = self.local.add_local_to_group(&conn_id, &group)? else {
                    return Ok(HubControlResponse::ConnectionNotFound);
                };
                if transition.became_non_empty {
                    let _ = self
                        .client
                        .dispatch_to_coordinator(CoordinatorCommand::JoinGroup {
                            group,
                            shard_id: self.shard_id(),
                        })
                        .await;
                }
                Ok(HubControlResponse::GroupUpdated {
                    became_non_empty: transition.became_non_empty,
                    became_empty: transition.became_empty,
                })
            }
            HubControlCommand::RemoveFromGroup { conn_id, group } => {
                let Some(transition) = self.local.remove_local_from_group(&conn_id, &group)? else {
                    return Ok(HubControlResponse::ConnectionNotFound);
                };
                if transition.became_empty {
                    let _ = self
                        .client
                        .dispatch_to_coordinator(CoordinatorCommand::LeaveGroup {
                            group,
                            shard_id: self.shard_id(),
                        })
                        .await;
                }
                Ok(HubControlResponse::GroupUpdated {
                    became_non_empty: transition.became_non_empty,
                    became_empty: transition.became_empty,
                })
            }
            HubControlCommand::InvokeConnection {
                conn_id,
                invocation_id,
                origin_shard,
                method,
                args,
            } => {
                if !self.local.has_connection(&conn_id) {
                    return Ok(HubControlResponse::ConnectionNotFound);
                }
                let expires_at_ms = self
                    .local
                    .state()
                    .now_epoch_ms()
                    .saturating_add(self.result_ttl_ms);
                self.local.store().insert_pending_result(
                    &invocation_id,
                    &conn_id,
                    &origin_shard,
                    expires_at_ms,
                )?;
                match self.local.send_local_client_invocation(
                    &conn_id,
                    &invocation_id,
                    &method,
                    &args,
                ) {
                    Ok(true) => Ok(HubControlResponse::Delivered),
                    Ok(false) => {
                        let _ = self.local.store().delete_pending_result(&invocation_id);
                        Ok(HubControlResponse::ConnectionNotFound)
                    }
                    Err(err) => {
                        let _ = self.local.store().delete_pending_result(&invocation_id);
                        Ok(HubControlResponse::Error {
                            message: err.to_string(),
                        })
                    }
                }
            }
            HubControlCommand::DeliverClientResult {
                conn_id,
                invocation_id,
                outcome,
            } => {
                let owned = outcome.into_owned()?;
                match self.local.client_results().try_complete_result(
                    &conn_id,
                    &invocation_id,
                    owned,
                ) {
                    Ok(()) => Ok(HubControlResponse::Ok),
                    Err(err) => Ok(HubControlResponse::Error {
                        message: err.to_string(),
                    }),
                }
            }
            HubControlCommand::AbortClientResults { conn_id } => {
                self.local.client_results().abort_connection(&conn_id);
                Ok(HubControlResponse::Ok)
            }
        }
    }
}

impl HubLifetimeManager for MultiShardCloudflareLifetimeManager {
    fn on_connected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let cid = conn.connection_id().to_string();
            let user_id = conn.user_identifier();
            self.local.on_connected(conn).await?;
            self.client
                .dispatch_to_coordinator(CoordinatorCommand::RegisterConnection {
                    conn_id: cid,
                    shard_id: self.shard_id(),
                    user_id,
                })
                .await
                .map_err(ServerError::from)?;
            Ok(())
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let cid = conn.connection_id().to_string();
            let user_id = conn.user_identifier();
            let (emptied_groups, pending_origins) = self
                .local
                .cleanup_disconnected(&cid)
                .map_err(ServerError::from)?;
            let last_for_user = user_id
                .as_deref()
                .is_some_and(|u| self.local.local_user_connection_count(u) == 0);
            let _ = self
                .client
                .dispatch_to_coordinator(CoordinatorCommand::UnregisterConnection {
                    conn_id: cid.clone(),
                    shard_id: self.shard_id(),
                    user_id,
                    last_for_user_on_shard: last_for_user,
                    emptied_groups,
                })
                .await;
            if !pending_origins.is_empty() {
                let cmd = HubControlCommand::AbortClientResults { conn_id: cid };
                let futs = pending_origins
                    .iter()
                    .map(|origin| self.client.dispatch_to_shard(origin, cmd.clone()));
                let _ = join_all(futs).await;
            }
            Ok(())
        })
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let shards = self.query_shards(CoordinatorCommand::ListAllShards).await?;
            let _ = self.local.send_all(method, args).await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendAll {
                    method: method.to_string(),
                    args: args.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let shards = self.query_shards(CoordinatorCommand::ListAllShards).await?;
            let _ = self.local.send_all_except(method, args, excluded).await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendAllExcept {
                    method: method.to_string(),
                    args: args.to_vec(),
                    excluded: excluded.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            // Local fast-path: bypasses coordinator/backplane publish (Scaleout spec 12/23!).
            if self.local.has_connection(conn_id) {
                return self.local.send_connection(conn_id, method, args).await;
            }
            let shards = self
                .query_shards(CoordinatorCommand::ShardForConnection {
                    conn_id: conn_id.to_string(),
                })
                .await?;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendConnection {
                    conn_id: conn_id.to_string(),
                    method: method.to_string(),
                    args: args.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut local_ids = Vec::new();
            let mut remote_ids = Vec::new();
            for cid in conn_ids {
                if self.local.has_connection(cid) {
                    local_ids.push(cid.clone());
                } else {
                    remote_ids.push(cid.clone());
                }
            }
            if !local_ids.is_empty() {
                let _ = self.local.send_connections(&local_ids, method, args).await;
            }
            if !remote_ids.is_empty() {
                let mut target_shards = HashSet::new();
                for cid in &remote_ids {
                    if let Ok(shards) = self
                        .query_shards(CoordinatorCommand::ShardForConnection {
                            conn_id: cid.clone(),
                        })
                        .await
                    {
                        for s in shards {
                            target_shards.insert(s);
                        }
                    }
                }
                self.fanout_remote_shards(
                    target_shards.into_iter().collect(),
                    HubControlCommand::SendConnections {
                        conn_ids: remote_ids,
                        method: method.to_string(),
                        args: args.to_vec(),
                    },
                )
                .await;
            }
            Ok(())
        })
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let shards = self
                .query_shards(CoordinatorCommand::ShardsForGroup {
                    group: group.to_string(),
                })
                .await?;
            let _ = self.local.send_group(group, method, args).await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendGroup {
                    group: group.to_string(),
                    method: method.to_string(),
                    args: args.to_vec(),
                },
            )
            .await;
            Ok(())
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
            let shards = self
                .query_shards(CoordinatorCommand::ShardsForGroup {
                    group: group.to_string(),
                })
                .await?;
            let _ = self
                .local
                .send_group_except(group, method, args, excluded)
                .await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendGroupExcept {
                    group: group.to_string(),
                    method: method.to_string(),
                    args: args.to_vec(),
                    excluded: excluded.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let shards = self
                .query_shards(CoordinatorCommand::ShardsForGroups {
                    groups: groups.to_vec(),
                })
                .await?;
            let _ = self.local.send_groups(groups, method, args).await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendGroups {
                    groups: groups.to_vec(),
                    method: method.to_string(),
                    args: args.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let shards = self
                .query_shards(CoordinatorCommand::ShardsForUser {
                    user_id: user_id.to_string(),
                })
                .await?;
            let _ = self.local.send_user(user_id, method, args).await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendUser {
                    user_id: user_id.to_string(),
                    method: method.to_string(),
                    args: args.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let shards = self
                .query_shards(CoordinatorCommand::ShardsForUsers {
                    user_ids: user_ids.to_vec(),
                })
                .await?;
            let _ = self.local.send_users(user_ids, method, args).await;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::SendUsers {
                    user_ids: user_ids.to_vec(),
                    method: method.to_string(),
                    args: args.to_vec(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some(transition) = self
                .local
                .add_local_to_group(conn_id, group)
                .map_err(ServerError::from)?
            {
                if transition.became_non_empty {
                    let _ = self
                        .client
                        .dispatch_to_coordinator(CoordinatorCommand::JoinGroup {
                            group: group.to_string(),
                            shard_id: self.shard_id(),
                        })
                        .await;
                }
                return Ok(());
            }
            let shards = self
                .query_shards(CoordinatorCommand::ShardForConnection {
                    conn_id: conn_id.to_string(),
                })
                .await?;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::AddToGroup {
                    conn_id: conn_id.to_string(),
                    group: group.to_string(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if let Some(transition) = self
                .local
                .remove_local_from_group(conn_id, group)
                .map_err(ServerError::from)?
            {
                if transition.became_empty {
                    let _ = self
                        .client
                        .dispatch_to_coordinator(CoordinatorCommand::LeaveGroup {
                            group: group.to_string(),
                            shard_id: self.shard_id(),
                        })
                        .await;
                }
                return Ok(());
            }
            let shards = self
                .query_shards(CoordinatorCommand::ShardForConnection {
                    conn_id: conn_id.to_string(),
                })
                .await?;
            self.fanout_remote_shards(
                shards,
                HubControlCommand::RemoveFromGroup {
                    conn_id: conn_id.to_string(),
                    group: group.to_string(),
                },
            )
            .await;
            Ok(())
        })
    }

    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            self.invoke_connection_with_cancellation(
                conn_id,
                method,
                args,
                &CancellationToken::none(),
            )
            .await
        })
    }

    fn invoke_connection_with_cancellation<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            // Local fast-path: never hits coordinator/backplane.
            if self.local.has_connection(conn_id) {
                return self
                    .local
                    .invoke_connection_with_cancellation(conn_id, method, args, cancel)
                    .await;
            }

            let target_shards = self
                .query_shards(CoordinatorCommand::ShardForConnection {
                    conn_id: conn_id.to_string(),
                })
                .await?;
            let Some(target_shard) = target_shards.into_iter().next() else {
                return Err(ServerError::ConnectionNotFound(conn_id.to_string()));
            };

            let invocation_id = self.local.next_invocation_id();
            let rx = self.local.client_results().add_invocation(
                conn_id.to_string(),
                invocation_id.clone(),
                ReturnTypeDescriptor::of::<OwnedPayload>(),
                cancel,
            );

            let resp = self
                .client
                .dispatch_to_shard(
                    &target_shard,
                    HubControlCommand::InvokeConnection {
                        conn_id: conn_id.to_string(),
                        invocation_id: invocation_id.clone(),
                        origin_shard: self.shard_id(),
                        method: method.to_string(),
                        args: args.to_vec(),
                    },
                )
                .await;

            match resp {
                Ok(HubControlResponse::Delivered) => {}
                Ok(HubControlResponse::ConnectionNotFound) => {
                    self.local
                        .client_results()
                        .remove_invocation(&invocation_id);
                    return Err(ServerError::ConnectionNotFound(conn_id.to_string()));
                }
                Ok(HubControlResponse::Error { message }) => {
                    self.local
                        .client_results()
                        .remove_invocation(&invocation_id);
                    return Err(ServerError::Io(message));
                }
                Ok(_) => {}
                Err(err) => {
                    self.local
                        .client_results()
                        .remove_invocation(&invocation_id);
                    return Err(ServerError::from(err));
                }
            }

            match rx.await {
                Ok(res) => res,
                Err(_) => Err(ServerError::ConnectionClosed(conn_id.to_string())),
            }
        })
    }

    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            // 1. Check local origin pending invocations first.
            if self
                .local
                .client_results()
                .try_get_return_type(invocation_id)
                .is_some()
            {
                return self.local.client_results().try_complete_result(
                    conn_id,
                    invocation_id,
                    outcome,
                );
            }

            // 2. Check durable SQLite pending cross-shard invocations (survives hibernation!).
            let pending = self
                .local
                .store()
                .lookup_pending_result(invocation_id)
                .map_err(ServerError::from)?;
            let Some((expected_conn_id, origin_shard)) = pending else {
                return Ok(());
            };
            if expected_conn_id != conn_id {
                return Err(ServerError::InvalidOperation(format!(
                    "Connection ID '{conn_id}' is not valid for invocation ID '{invocation_id}'."
                )));
            }
            self.local
                .store()
                .delete_pending_result(invocation_id)
                .map_err(ServerError::from)?;

            let wire_outcome = WireCompletionOutcome::from_owned(&outcome);
            match self
                .client
                .dispatch_to_shard(
                    &origin_shard,
                    HubControlCommand::DeliverClientResult {
                        conn_id: conn_id.to_string(),
                        invocation_id: invocation_id.to_string(),
                        outcome: wire_outcome,
                    },
                )
                .await
                .map_err(ServerError::from)?
            {
                HubControlResponse::Ok | HubControlResponse::Delivered => Ok(()),
                HubControlResponse::Error { message } => {
                    Err(ServerError::InvalidOperation(message))
                }
                HubControlResponse::ConnectionNotFound
                | HubControlResponse::GroupUpdated { .. } => Ok(()),
            }
        })
    }

    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        self.local.try_get_return_type(invocation_id)
    }
}
