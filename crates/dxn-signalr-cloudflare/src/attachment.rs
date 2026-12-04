//! Hibernation-safe per-WebSocket attachment serialization (`<= 16 KiB`) with transparent
//! SQLite spill for oversized `HubCallerContext.Items`, plus immutable WebSocket tag helpers.

use dxn_signalr_server::ConnectionSnapshot;

use crate::{
    error::CloudflareError,
    platform::{
        validate_attachment_size, validate_ws_tags, DoWebSocket,
        DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES, MAX_ATTACHMENT_BYTES,
    },
    sqlite_store::SqliteHubStore,
};

/// Formats the immutable connection identity tag (`"cid:<conn_id>"`).
pub fn connection_tag(conn_id: &str) -> String {
    format!("cid:{conn_id}")
}

/// Formats the immutable user identity tag (`"uid:<user_id>"`).
pub fn user_tag(user_id: &str) -> String {
    format!("uid:{user_id}")
}

/// Builds the immutable tag slice for accepting a hibernatable WebSocket.
///
/// Only immutable connection (`cid:<id>`) and optional user (`uid:<uid>`) tags are ever placed
/// on a Cloudflare WebSocket. Dynamic SignalR groups live exclusively in SQLite `signalr_groups`.
pub fn build_immutable_tags(
    conn_id: &str,
    user_id: Option<&str>,
) -> Result<Vec<String>, CloudflareError> {
    let mut tags = Vec::with_capacity(2);
    tags.push(connection_tag(conn_id));
    if let Some(uid) = user_id {
        if !uid.is_empty() {
            tags.push(user_tag(uid));
        }
    }
    let refs: Vec<&str> = tags.iter().map(String::as_str).collect();
    validate_ws_tags(&refs)?;
    Ok(tags)
}

/// Extracts `connection_id` from a WebSocket's immutable tags (`cid:<id>`).
pub fn connection_id_from_tags(tags: &[String]) -> Option<&str> {
    tags.iter().find_map(|t| t.strip_prefix("cid:"))
}

/// Extracts `user_id` from a WebSocket's immutable tags (`uid:<uid>`).
pub fn user_id_from_tags(tags: &[String]) -> Option<&str> {
    tags.iter().find_map(|t| t.strip_prefix("uid:"))
}

/// Persists `snapshot` onto `ws` via `serialize_attachment_bytes`, enforcing Cloudflare's 16 KiB
/// hard limit and transparently spilling `snapshot.items` into `signalr_connection_items` whenever
/// the encoded snapshot exceeds `spill_threshold_bytes`.
pub fn save_connection_snapshot(
    ws: &dyn DoWebSocket,
    store: &SqliteHubStore,
    snapshot: &mut ConnectionSnapshot,
    spill_threshold_bytes: usize,
) -> Result<usize, CloudflareError> {
    let effective_threshold = if spill_threshold_bytes == 0 {
        DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES
    } else {
        spill_threshold_bytes.min(MAX_ATTACHMENT_BYTES)
    };

    let mut to_persist = snapshot.clone();
    // If previously spilled, keep items inline check fresh so shrinking items can un-spill cleanly.
    to_persist.items_spilled_to_sql = false;
    let inline_bytes = serde_json::to_vec(&to_persist)?;

    if inline_bytes.len() <= effective_threshold && inline_bytes.len() <= MAX_ATTACHMENT_BYTES {
        if snapshot.items_spilled_to_sql {
            store.delete_connection_items(&snapshot.connection_id)?;
            snapshot.items_spilled_to_sql = false;
        }
        ws.serialize_attachment_bytes(&inline_bytes)?;
        return Ok(inline_bytes.len());
    }

    // Spill `HubCallerContext.Items` to SQLite `signalr_connection_items` and keep attachment tiny.
    store.replace_connection_items(&snapshot.connection_id, &snapshot.items)?;
    to_persist.items.clear();
    to_persist.items_spilled_to_sql = true;

    let spilled_bytes = serde_json::to_vec(&to_persist)?;
    validate_attachment_size(&spilled_bytes)?;
    ws.serialize_attachment_bytes(&spilled_bytes)?;
    snapshot.items_spilled_to_sql = true;
    Ok(spilled_bytes.len())
}

/// Loads `ConnectionSnapshot` from `ws`'s attachment, transparently rehydrating spilled
/// `HubCallerContext.Items` from SQLite `signalr_connection_items` when `items_spilled_to_sql`
/// is set.
pub fn load_connection_snapshot(
    ws: &dyn DoWebSocket,
    store: &SqliteHubStore,
) -> Result<Option<ConnectionSnapshot>, CloudflareError> {
    let Some(bytes) = ws.deserialize_attachment_bytes()? else {
        return Ok(None);
    };
    let mut snapshot: ConnectionSnapshot = serde_json::from_slice(&bytes)?;
    if snapshot.items_spilled_to_sql {
        snapshot.items = store.load_connection_items(&snapshot.connection_id)?;
    }
    Ok(Some(snapshot))
}
