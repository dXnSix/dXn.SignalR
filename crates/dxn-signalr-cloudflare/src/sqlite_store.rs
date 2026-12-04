//! Durable Object SQLite storage layer for SignalR groups, spilled connection items,
//! multiplexed timers, pending cross-shard client results, and optional hibernation-safe upload
//! stream buffering.
//!
//! All tables are created idempotently on Durable Object cold start and reconciled against
//! `state.get_websockets()` to clean up any orphaned rows left by ungraceful DO resets.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{GroupStore, ServerError};

use crate::{
    error::CloudflareError,
    platform::{DoSqlStorage, SqlValue},
};

/// Report returned by [`SqliteHubStore::reconcile_orphans`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanReconcileReport {
    /// Connection IDs discovered in SQLite that no longer exist in `state.get_websockets()`.
    pub orphaned_connection_ids: Vec<String>,
    /// Groups that became completely empty as a result of orphan cleanup.
    pub emptied_groups: Vec<String>,
}

/// Result of removing a connection from a group or disconnecting it, used to drive
/// first/last-member notifications to `SignalRCoordinatorDO`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupTransition {
    /// Whether this connection was newly added (0 -> 1 first member on this shard).
    pub became_non_empty: bool,
    /// Whether this removal emptied the group on this shard (1 -> 0 last member).
    pub became_empty: bool,
}

/// Durable Object SQLite store backing `signalr_groups`, `signalr_connection_items`,
/// `signalr_timers`, `signalr_upload_streams`, and `signalr_pending_results`.
#[derive(Clone)]
pub struct SqliteHubStore {
    sql: Arc<dyn DoSqlStorage>,
}

impl SqliteHubStore {
    /// Creates a [`SqliteHubStore`] wrapping `sql` and ensures all required tables and indexes
    /// exist.
    pub fn new(sql: Arc<dyn DoSqlStorage>) -> Result<Self, CloudflareError> {
        let store = Self { sql };
        store.init_schema()?;
        Ok(store)
    }

    /// Returns a reference to the underlying [`DoSqlStorage`].
    pub fn sql(&self) -> &Arc<dyn DoSqlStorage> {
        &self.sql
    }

    /// Initializes the Durable Object SQLite schema idempotently.
    pub fn init_schema(&self) -> Result<(), CloudflareError> {
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS signalr_groups (\
                group_name TEXT NOT NULL,\
                connection_id TEXT NOT NULL,\
                PRIMARY KEY (group_name, connection_id)\
             ) WITHOUT ROWID",
            &[],
        )?;
        self.sql.exec(
            "CREATE INDEX IF NOT EXISTS idx_signalr_groups_conn \
             ON signalr_groups (connection_id)",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS signalr_connection_items (\
                connection_id TEXT NOT NULL,\
                item_key TEXT NOT NULL,\
                item_value TEXT NOT NULL,\
                PRIMARY KEY (connection_id, item_key)\
             ) WITHOUT ROWID",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS signalr_timers (\
                timer_id TEXT PRIMARY KEY,\
                kind TEXT NOT NULL,\
                connection_id TEXT NOT NULL,\
                fire_at_ms INTEGER NOT NULL,\
                payload BLOB NOT NULL\
             )",
            &[],
        )?;
        self.sql.exec(
            "CREATE INDEX IF NOT EXISTS idx_signalr_timers_fire \
             ON signalr_timers (fire_at_ms)",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS signalr_upload_streams (\
                connection_id TEXT NOT NULL,\
                stream_id TEXT NOT NULL,\
                seq INTEGER NOT NULL,\
                payload BLOB NOT NULL,\
                PRIMARY KEY (connection_id, stream_id, seq)\
             ) WITHOUT ROWID",
            &[],
        )?;
        self.sql.exec(
            "CREATE TABLE IF NOT EXISTS signalr_pending_results (\
                invocation_id TEXT PRIMARY KEY,\
                connection_id TEXT NOT NULL,\
                origin_shard TEXT NOT NULL,\
                expires_at_ms INTEGER NOT NULL\
             )",
            &[],
        )?;
        self.sql.exec(
            "CREATE INDEX IF NOT EXISTS idx_signalr_pending_results_conn \
             ON signalr_pending_results (connection_id)",
            &[],
        )?;
        Ok(())
    }

    // --------------------------------------------------------------------------------------------
    // signalr_groups
    // --------------------------------------------------------------------------------------------

    /// Adds `conn_id` to `group` idempotently and reports whether the group transitioned `0 -> 1`.
    pub fn add_to_group(
        &self,
        group: &str,
        conn_id: &str,
    ) -> Result<GroupTransition, CloudflareError> {
        let before = self.group_member_count(group)?;
        self.sql.exec(
            "INSERT OR IGNORE INTO signalr_groups (group_name, connection_id) VALUES (?, ?)",
            &[SqlValue::from(group), SqlValue::from(conn_id)],
        )?;
        let after = self.group_member_count(group)?;
        Ok(GroupTransition {
            became_non_empty: before == 0 && after > 0,
            became_empty: false,
        })
    }

    /// Removes `conn_id` from `group` idempotently and reports whether the group transitioned `1 -> 0`.
    pub fn remove_from_group(
        &self,
        group: &str,
        conn_id: &str,
    ) -> Result<GroupTransition, CloudflareError> {
        let before = self.group_member_count(group)?;
        self.sql.exec(
            "DELETE FROM signalr_groups WHERE group_name = ? AND connection_id = ?",
            &[SqlValue::from(group), SqlValue::from(conn_id)],
        )?;
        let after = self.group_member_count(group)?;
        Ok(GroupTransition {
            became_non_empty: false,
            became_empty: before > 0 && after == 0,
        })
    }

    /// Removes `conn_id` from every group it belongs to, returning all groups that became empty on
    /// this shard (`1 -> 0` transitions).
    pub fn remove_connection_from_all_groups(
        &self,
        conn_id: &str,
    ) -> Result<Vec<String>, CloudflareError> {
        let groups = self.groups_for_connection(conn_id)?;
        if groups.is_empty() {
            return Ok(Vec::new());
        }
        self.sql.exec(
            "DELETE FROM signalr_groups WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        let mut emptied = Vec::new();
        for g in groups {
            if self.group_member_count(&g)? == 0 {
                emptied.push(g);
            }
        }
        Ok(emptied)
    }

    /// Returns all connection IDs currently belonging to `group`.
    pub fn group_members(&self, group: &str) -> Result<Vec<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT connection_id FROM signalr_groups WHERE group_name = ?",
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

    /// Returns all group names to which `conn_id` belongs.
    pub fn groups_for_connection(&self, conn_id: &str) -> Result<Vec<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT group_name FROM signalr_groups WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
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

    /// Returns the number of local members in `group`.
    pub fn group_member_count(&self, group: &str) -> Result<usize, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT COUNT(*) FROM signalr_groups WHERE group_name = ?",
            &[SqlValue::from(group)],
        )?;
        Ok(rows
            .first()
            .and_then(|r| r.first())
            .and_then(SqlValue::as_i64)
            .unwrap_or(0)
            .max(0) as usize)
    }

    // --------------------------------------------------------------------------------------------
    // signalr_connection_items (spilled HubCallerContext.Items)
    // --------------------------------------------------------------------------------------------

    /// Replaces all spilled `HubCallerContext.Items` for `conn_id`.
    pub fn replace_connection_items(
        &self,
        conn_id: &str,
        items: &BTreeMap<String, serde_json::Value>,
    ) -> Result<(), CloudflareError> {
        self.delete_connection_items(conn_id)?;
        for (k, v) in items {
            let encoded = serde_json::to_string(v)?;
            self.sql.exec(
                "INSERT OR REPLACE INTO signalr_connection_items \
                 (connection_id, item_key, item_value) VALUES (?, ?, ?)",
                &[
                    SqlValue::from(conn_id),
                    SqlValue::from(k.as_str()),
                    SqlValue::from(encoded),
                ],
            )?;
        }
        Ok(())
    }

    /// Loads all spilled `HubCallerContext.Items` for `conn_id`.
    pub fn load_connection_items(
        &self,
        conn_id: &str,
    ) -> Result<BTreeMap<String, serde_json::Value>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT item_key, item_value FROM signalr_connection_items WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        let mut map = BTreeMap::new();
        for row in rows {
            if let (Some(key), Some(val_json)) = (
                row.first().and_then(SqlValue::as_text),
                row.get(1).and_then(SqlValue::as_text),
            ) {
                let val: serde_json::Value = serde_json::from_str(val_json)?;
                map.insert(key.to_string(), val);
            }
        }
        Ok(map)
    }

    /// Deletes all spilled `HubCallerContext.Items` for `conn_id`.
    pub fn delete_connection_items(&self, conn_id: &str) -> Result<(), CloudflareError> {
        self.sql.exec(
            "DELETE FROM signalr_connection_items WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        Ok(())
    }

    // --------------------------------------------------------------------------------------------
    // signalr_upload_streams (optional hibernation-safe client->server stream buffering)
    // --------------------------------------------------------------------------------------------

    /// Appends a client-to-server upload stream item to SQLite so buffered upload streams can
    /// survive hibernation between frames.
    pub fn append_upload_stream_item(
        &self,
        conn_id: &str,
        stream_id: &str,
        payload: &[u8],
    ) -> Result<i64, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM signalr_upload_streams \
             WHERE connection_id = ? AND stream_id = ?",
            &[SqlValue::from(conn_id), SqlValue::from(stream_id)],
        )?;
        let next_seq = rows
            .first()
            .and_then(|r| r.first())
            .and_then(SqlValue::as_i64)
            .unwrap_or(1);
        self.sql.exec(
            "INSERT INTO signalr_upload_streams (connection_id, stream_id, seq, payload) \
             VALUES (?, ?, ?, ?)",
            &[
                SqlValue::from(conn_id),
                SqlValue::from(stream_id),
                SqlValue::Integer(next_seq),
                SqlValue::Blob(payload.to_vec()),
            ],
        )?;
        Ok(next_seq)
    }

    /// Reads and clears all buffered upload stream items for `(conn_id, stream_id)` in sequence
    /// order.
    pub fn take_upload_stream_items(
        &self,
        conn_id: &str,
        stream_id: &str,
    ) -> Result<Vec<Vec<u8>>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT payload FROM signalr_upload_streams \
             WHERE connection_id = ? AND stream_id = ? ORDER BY seq ASC",
            &[SqlValue::from(conn_id), SqlValue::from(stream_id)],
        )?;
        self.sql.exec(
            "DELETE FROM signalr_upload_streams WHERE connection_id = ? AND stream_id = ?",
            &[SqlValue::from(conn_id), SqlValue::from(stream_id)],
        )?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.first().and_then(SqlValue::as_blob).map(|b| b.to_vec()))
            .collect())
    }

    /// Deletes all buffered upload stream rows for `conn_id`.
    pub fn delete_upload_streams_for_connection(
        &self,
        conn_id: &str,
    ) -> Result<(), CloudflareError> {
        self.sql.exec(
            "DELETE FROM signalr_upload_streams WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        Ok(())
    }

    // --------------------------------------------------------------------------------------------
    // signalr_pending_results (cross-shard / durable client-result correlation)
    // --------------------------------------------------------------------------------------------

    /// Persists a pending server-to-client invocation so cross-shard completion replies survive
    /// target-shard hibernation.
    pub fn insert_pending_result(
        &self,
        invocation_id: &str,
        conn_id: &str,
        origin_shard: &str,
        expires_at_ms: i64,
    ) -> Result<(), CloudflareError> {
        self.sql.exec(
            "INSERT OR REPLACE INTO signalr_pending_results \
             (invocation_id, connection_id, origin_shard, expires_at_ms) VALUES (?, ?, ?, ?)",
            &[
                SqlValue::from(invocation_id),
                SqlValue::from(conn_id),
                SqlValue::from(origin_shard),
                SqlValue::Integer(expires_at_ms),
            ],
        )?;
        Ok(())
    }

    /// Looks up `(connection_id, origin_shard)` for `invocation_id` without removing it.
    pub fn lookup_pending_result(
        &self,
        invocation_id: &str,
    ) -> Result<Option<(String, String)>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT connection_id, origin_shard FROM signalr_pending_results WHERE invocation_id = ?",
            &[SqlValue::from(invocation_id)],
        )?;
        Ok(rows.first().and_then(|row| {
            let cid = row.first().and_then(SqlValue::as_text)?;
            let origin = row.get(1).and_then(SqlValue::as_text)?;
            Some((cid.to_string(), origin.to_string()))
        }))
    }

    /// Deletes a pending client result record by `invocation_id`.
    pub fn delete_pending_result(&self, invocation_id: &str) -> Result<(), CloudflareError> {
        self.sql.exec(
            "DELETE FROM signalr_pending_results WHERE invocation_id = ?",
            &[SqlValue::from(invocation_id)],
        )?;
        Ok(())
    }

    /// Removes and returns all distinct origin shards that have pending cross-shard invocations
    /// targeting `conn_id` (used to abort remote callers on disconnect).
    pub fn take_pending_origins_for_connection(
        &self,
        conn_id: &str,
    ) -> Result<Vec<String>, CloudflareError> {
        let rows = self.sql.exec(
            "SELECT DISTINCT origin_shard FROM signalr_pending_results WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        self.sql.exec(
            "DELETE FROM signalr_pending_results WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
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

    // --------------------------------------------------------------------------------------------
    // Full connection cleanup & cold-start orphan reconciliation
    // --------------------------------------------------------------------------------------------

    /// Cleans up all SQLite state owned by `conn_id` (groups, spilled items, timers, upload
    /// buffers, and pending results) and returns `(emptied_groups, pending_origin_shards)`.
    pub fn cleanup_connection(
        &self,
        conn_id: &str,
    ) -> Result<(Vec<String>, Vec<String>), CloudflareError> {
        let emptied_groups = self.remove_connection_from_all_groups(conn_id)?;
        self.delete_connection_items(conn_id)?;
        self.delete_upload_streams_for_connection(conn_id)?;
        self.sql.exec(
            "DELETE FROM signalr_timers WHERE connection_id = ?",
            &[SqlValue::from(conn_id)],
        )?;
        let pending_origins = self.take_pending_origins_for_connection(conn_id)?;
        Ok((emptied_groups, pending_origins))
    }

    /// Reconciles all SQLite tables against the authoritative set of `live_connection_ids`
    /// returned by `state.get_websockets()` on cold start or periodic sweep alarm.
    pub fn reconcile_orphans(
        &self,
        live_connection_ids: &HashSet<String>,
    ) -> Result<OrphanReconcileReport, CloudflareError> {
        let mut stored_ids = HashSet::new();
        for query in [
            "SELECT DISTINCT connection_id FROM signalr_groups",
            "SELECT DISTINCT connection_id FROM signalr_connection_items",
            "SELECT DISTINCT connection_id FROM signalr_upload_streams",
            "SELECT DISTINCT connection_id FROM signalr_pending_results",
            "SELECT DISTINCT connection_id FROM signalr_timers WHERE connection_id != ''",
        ] {
            let rows = self.sql.exec(query, &[])?;
            for row in rows {
                if let Some(cid) = row.first().and_then(SqlValue::as_text) {
                    if !cid.is_empty() {
                        stored_ids.insert(cid.to_string());
                    }
                }
            }
        }

        let mut report = OrphanReconcileReport::default();
        let mut emptied_set = HashSet::new();
        for cid in stored_ids {
            if !live_connection_ids.contains(&cid) {
                let (emptied, _) = self.cleanup_connection(&cid)?;
                for g in emptied {
                    if emptied_set.insert(g.clone()) {
                        report.emptied_groups.push(g);
                    }
                }
                report.orphaned_connection_ids.push(cid);
            }
        }
        report.orphaned_connection_ids.sort();
        report.emptied_groups.sort();
        Ok(report)
    }
}

impl GroupStore for SqliteHubStore {
    fn add<'a>(
        &'a self,
        group: &'a str,
        conn_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.add_to_group(group, conn_id)
                .map(|_| ())
                .map_err(ServerError::from)
        })
    }

    fn remove<'a>(
        &'a self,
        group: &'a str,
        conn_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.remove_from_group(group, conn_id)
                .map(|_| ())
                .map_err(ServerError::from)
        })
    }

    fn remove_all_for_connection<'a>(
        &'a self,
        conn_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.remove_connection_from_all_groups(conn_id)
                .map(|_| ())
                .map_err(ServerError::from)
        })
    }

    fn members<'a>(&'a self, group: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>> {
        Box::pin(async move { self.group_members(group).map_err(ServerError::from) })
    }
}
