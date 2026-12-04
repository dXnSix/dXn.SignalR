//! Cloudflare Workers and Durable Objects adapter for [`dxn_signalr_server`].
//!
//! `dxn-signalr-cloudflare` runs [`dxn_signalr_server`] natively on Cloudflare Workers and
//! SQLite-backed Durable Objects using the **WebSocket Hibernation API**:
//!
//! - **Thin `DoPlatform` seam ([`platform`])**: isolates Cloudflare's `worker` SDK (`wasm32`)
//!   behind pure Rust traits ([`DoState`], [`DoWebSocket`], [`DoSqlStorage`], [`DoShardClient`])
//!   so all logic runs identically on Cloudflare Workers (`wasm32-unknown-unknown`) and native
//!   host tests with in-memory SQLite and full hibernation eviction simulation.
//! - **Stateless Edge Worker router ([`edge`], [`negotiate_token`])**: CORS preflight, JWT /
//!   Bearer / `?access_token` auth before touching any DO, header sanitization, pluggable
//!   [`ShardRouter`] (single DO, path partition sharding, sticky pool sharding), HMAC-SHA256
//!   signed `connectionToken` (zero DO wake on `/negotiate`), WebSockets-only transport
//!   advertisement, `skipNegotiation` upgrades, and strict public blocking of `/__dispatch`.
//! - **Hibernation-first Durable Object engine ([`do_hub`], [`attachment`], [`sqlite_store`],
//!   [`alarms`], [`lifetime`])**: immutable `cid:`/`uid:` WebSocket tags only, `<= 16 KiB`
//!   `ConnectionSnapshot` attachments with transparent SQLite spill (`signalr_connection_items`),
//!   SQLite `signalr_groups` + orphan reconciliation, edge JSON ping auto-response
//!   (`{"type":6}\x1e`, 0 DO wake), zero-allocation MessagePack ping fast-path (`[0x02, 0x91, 0x06]`),
//!   single multiplexed DO alarm (`signalr_timers`), and `SerializedHubMessage` broadcast
//!   deduplication.
//! - **External `CloudflareHubContext` & Multi-Shard Coordination ([`hub_context`], [`multi_shard`])**:
//!   single-shard `/__dispatch` control, SQLite-backed `SignalRCoordinatorDO` shard directory,
//!   parallel cross-DO fan-out, and cross-shard `InvokeAsync` with `RawResult` forwarding.

#![warn(missing_docs)]
#![cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]

pub mod alarms;
pub mod attachment;
pub mod do_hub;
pub mod edge;
pub mod error;
pub mod hub_context;
pub mod lifetime;
pub mod multi_shard;
pub mod negotiate_token;
pub mod platform;
pub mod sqlite_store;

pub use dxn_signalr_protocol as protocol;
pub use dxn_signalr_server as server;

pub use alarms::{MultiplexedAlarmScheduler, ScheduledTimer, TimerKind};
pub use attachment::{
    build_immutable_tags, connection_id_from_tags, connection_tag, load_connection_snapshot,
    save_connection_snapshot, user_id_from_tags, user_tag,
};
pub use do_hub::{CloudflareHubOptions, SignalRHubDoCore, UpgradeMetadata};
pub use edge::{
    extract_bearer_or_query_token, is_internal_dispatch_path, sanitize_and_inject_headers,
    AllowAnonymousValidator, AuthOutcome, CorsConfig, EdgeAuthValidator, EdgeHttpRequest,
    EdgeHttpResponse, EdgeRouteAction, EdgeWorkerRouter, JwtHs256Validator,
    PathPartitionShardRouter, ShardRouter, SingleShardRouter, StaticBearerValidator,
    StickyPoolShardRouter, HEADER_AUTH_TYPE, HEADER_CLAIMS, HEADER_CONNECTION_ID, HEADER_HUB_PATH,
    HEADER_SHARD_ID, HEADER_USER_ID,
};
pub use error::CloudflareError;
pub use hub_context::{
    CloudflareHubContext, HubControlCommand, HubControlResponse, WireCompletionOutcome,
};
pub use lifetime::DoLocalLifetimeManager;
pub use multi_shard::{
    CoordinatorCommand, CoordinatorResponse, MultiShardCloudflareLifetimeManager,
    SignalRCoordinatorCore, DEFAULT_CROSS_SHARD_RESULT_TTL_MS,
};
pub use negotiate_token::{
    generate_connection_id, ConnectionTokenPayload, ConnectionTokenSigner, DEFAULT_TOKEN_TTL_MS,
};
pub use platform::{
    validate_attachment_size, validate_auto_response, validate_ws_tags, DoClock, DoShardClient,
    DoSqlStorage, DoState, DoWebSocket, SqlRow, SqlValue, WsFrameSink,
    DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES, INTERNAL_COORDINATOR_URL, INTERNAL_DISPATCH_URL,
    JSON_PING_PAYLOAD, MAX_ATTACHMENT_BYTES, MAX_AUTO_RESPONSE_CHARS, MAX_WS_TAGS, MAX_WS_TAG_LEN,
    MSGPACK_PING_BYTES,
};
pub use sqlite_store::{GroupTransition, OrphanReconcileReport, SqliteHubStore};
