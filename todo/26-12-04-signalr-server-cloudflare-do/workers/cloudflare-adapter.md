# Worker Brief: `cloudflare-adapter`

- **Role:** Cloudflare Workers & Durable Objects Adapter Engineer
- **Workspace:** `inherit`
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-cloudflare` (per-worker worktree branched from Wave 2 — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 3 — Parallel Track A with `aspire-interop` (depends on: Wave 2 `server-core` & `server-tokio` landed on `feat/signalr-server-cloudflare-do`)
- **Thread:** `t-cloudflare-do`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md` (especially §3.3 Frozen Traits and §3.4 Frozen Cloudflare Fixture & Aspire Contract)
2. Wave 2 landed crates inside `d:\Work\projects\dXn\dXn.SignalR-wt-cloudflare`:
   - `crates/dxn-signalr-protocol/src/`
   - `crates/dxn-signalr-server/src/{machine,lifetime,groups,connection,dispatcher,streaming,client_results}.rs`
   - `crates/dxn-signalr-server/tests/scaleout_spec.rs` (the reusable 23-test `ScaleoutHubLifetimeManagerTests` runner!)
   - `crates/dxn-signalr-cloudflare/` (Wave 1 skeleton)

## Ownership & Boundaries

- **You own (strictly inside `d:\Work\projects\dXn\dXn.SignalR-wt-cloudflare`):**
  - `crates/dxn-signalr-cloudflare/**`
  - `tests/cloudflare-fixture/**` `(new — standalone cdylib Worker + DO test app with its own [workspace] & wrangler.toml)`
- **Do NOT modify:**
  - The primary checkout `d:\Work\projects\dXn\dXn.SignalR`.
  - `crates/dxn-signalr-protocol/**`, `crates/dxn-signalr-client/**`, `crates/dxn-signalr-server/**`, `crates/dxn-signalr-server-tokio/**`, `tests/rust-test-server/**`, `dotnet/**`, `tools-node/**`, `docs/**`, or root `Cargo.toml` (`tests/cloudflare-fixture` is already in root `exclude`).
  - If you discover any bug in `dxn-signalr-server` or need a contract adjustment with `aspire-interop`, post to `@coordinator` immediately instead of editing outside your ownership.

## Tasks

1. Verify `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-cloudflare` on branch `feat/signalr-server-cloudflare-do/cloudflare-adapter`.
2. **Design Thin `DoPlatform` Seam (`src/platform.rs`) for Both Real `worker` (`wasm32`) and `MockDoHost` (Native Host Tests):**
   - Abstract `State`, `WebSocket`, `SqlStorage`, `Alarm`, `Clock` (`worker::Date::now()` on `wasm32`, mockable clock on host), and inter-DO `ShardClient` (`stub.fetch_with_request` on `wasm32`, in-process multi-DO router in `MockDoHost`) behind a clean trait.
   - Gate the `worker` crate (`workers-rs`, modern native `async fn` `DurableObject` trait with `&self` + `RefCell`, zero `web-sys`/`gloo-*` browser client deps!) cleanly so:
     - `cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib` compiles with Cloudflare's real `worker` SDK.
     - `cargo test -p dxn-signalr-cloudflare --all-features` runs full deterministic host unit/hibernation/scaleout tests using `MockDoHost` + real in-memory `rusqlite` (dev-dependency on native host only)!
3. **Implement Edge Worker Router, Stateless `/negotiate`, Auth & CORS (`src/edge.rs`, `src/negotiate_token.rs`):**
   - Stateless Edge Worker `POST /{hub}/negotiate?negotiateVersion=0|1`:
     - Handles `OPTIONS` CORS preflight (reflecting allowed `Origin`, `Access-Control-Allow-Credentials: true`, headers `x-requested-with, x-signalr-user-agent, authorization, content-type`).
     - Validates JWT / Bearer / `?access_token` auth before touching any DO; strips untrusted client `X-SignalR-*` headers before forwarding verified claims.
     - Resolves target DO shard via pluggable `ShardRouter` (supporting **Single Hub DO**, **Room/Tenant Partition Sharding**, and **Token-Encoded Sticky Sharding**).
     - Mints HMAC-SHA256–signed `connectionToken` encoding `{shard_id, conn_id, user_id, exp}` (zero DO wake on `/negotiate`!).
     - Advertises **WebSockets only** (`availableTransports: [{ transport: "WebSockets", transferFormats: ["Text", "Binary"] }]`) to preserve DO hibernation.
   - `GET /{hub}` WebSocket Upgrade: validates signed `connectionToken` (or `?access_token` for `skipNegotiation=true`), routes to exact target DO via `stub.fetch_with_request()`.
   - Strictly blocks public access (`404`/`403`) to internal dispatch route `/__dispatch`.
4. **Implement Hibernation-First `SignalRHubDO` (`src/do_hub.rs`, `src/attachment.rs`, `src/sqlite_store.rs`, `src/alarms.rs`, `src/lifetime.rs`):**
   - **Immutable WS Tags (max 10, 256 chars):** Call `accept_websocket_with_tags(&server, &["cid:<id>", "uid:<uid>"])` ONLY for immutable connection/user identity (giving O(1) `Clients.Client`/`User` lookup via `get_websockets_with_tag`). Never store dynamic groups in WS tags!
   - **Per-Socket Attachments (≤16 KiB limit):** Persist `ConnectionSnapshot` (`schema_version`, `connection_id`, `protocol`, `protocol_version`, `handshake_completed`, `user_id`, compact `claims`, bounded `items`, `items_spilled_to_sql`) via `ws.serialize_attachment()` / `deserialize_attachment()`. Enforce the 16 KiB ceiling explicitly and transparently spill oversized `HubCallerContext.Items` to SQLite `signalr_connection_items`.
   - **SQLite Group Store & Orphan Cleanup (`sqlite_store.rs`):**
     - Schema: `signalr_groups(group_name, connection_id) WITHOUT ROWID` + `idx_signalr_groups_conn`, `signalr_connection_items(connection_id, item_key, item_value) WITHOUT ROWID`, `signalr_timers(timer_id, kind, connection_id, fire_at_ms, payload)` + `idx_signalr_timers_fire`.
     - Reconcile orphaned SQLite rows against `state.get_websockets()` on cold start (`new()`) or periodic sweep alarm (protects against ungraceful DO resets).
   - **Edge Ping Auto-Response + MessagePack Fast-Path:**
     - In `new(state, env)`, configure `state.set_websocket_auto_response(WebSocketRequestResponsePair::new("{\"type\":6}\x1e", "{\"type\":6}\x1e"))` so JSON pings auto-respond at Cloudflare's edge with **0 DO wake / 0 GB-s cost**.
     - In `websocket_message`, add a zero-allocation fast-path matching exact MessagePack binary ping `[0x02, 0x91, 0x06]` and replying `ws.send_with_bytes(&[0x02, 0x91, 0x06])` before touching attachments or SQLite.
   - **Multiplexed Single Alarm (`alarms.rs`):** Multiplex handshake timeouts (15s), client-result timeouts, and zombie sweeps through `signalr_timers`, always scheduling the single DO alarm for `MIN(fire_at_ms)`.
   - **Streaming & Client Results Under Hibernation:**
     - Server→Client streaming (`wait_until` + ephemeral `RefCell` abort map; `CancelInvocation` aborts cleanly).
     - Client→Server streaming (active in-memory channel + optional SQLite-buffered hibernation-safe upload mode).
     - Server→Client `InvokeAsync` (inline `oneshot` with **strict rule: never hold `RefCell` borrow across `.await`** + optional durable SQLite/Alarm callback mode).
   - **Broadcast Optimization:** Encode outbound frames at most once per active protocol (JSON / MessagePack) via `SerializedHubMessage`, caching `conn_id -> HubProtocolKind` in an ephemeral `RefCell` map warmed lazily from attachments, and isolating per-socket send errors.
5. **Implement External `CloudflareHubContext` & Multi-Shard Cross-DO Fan-Out (`src/hub_context.rs`, `src/multi_shard.rs`):**
   - Single-shard `CloudflareHubContext::for_partition(env, binding, shard)` dispatching `HubControlCommand` via `stub.fetch_with_request("https://signalr.internal/__dispatch")`.
   - Multi-shard `MultiShardCloudflareLifetimeManager` + `SignalRCoordinatorDO` (SQLite shard directory tracking `group_name -> shards`, `user_id -> shards`, and active shards, updated only on first/last member transitions; parallel `join_all` fan-out across target shards + cross-shard `InvokeAsync` client-result correlation with `RawResult` forwarding!).
6. **Build Tier 1 `MockDoHost` Tests + Run ALL 23 `ScaleoutHubLifetimeManagerTests`:**
   - `tests/mock_do_host.rs`: Enforces exact Cloudflare hard limits (rejects attachment > 16,384 B, > 10 tags, tag > 256 chars, tag mutation, binary auto-response, auto-response > 2,048 chars), uses real in-memory `rusqlite`, and provides **`host.simulate_hibernation()`** (completely dropping & reconstructing `SignalRHubDO`!).
   - `tests/hibernation_eviction.rs`: Tests handshake → hibernate → group join → hibernate → group broadcast → hibernate → items spill → hibernate → disconnect cleanup → alarm timeout!
   - `tests/ping_auto_response.rs`: Verifies JSON ping `{"type":6}\x1e` replies **without waking `websocket_message`** and updates auto-response timestamp, while MessagePack `[0x02, 0x91, 0x06]` hits fast-path and replies `[0x02, 0x91, 0x06]`.
   - `tests/scaleout_23_spec.rs`: Instantiates **multiple simulated DO shards + `SignalRCoordinatorDO`** on `MockDoHost` (including across simulated hibernations!) and runs **100% of all 23 `ScaleoutHubLifetimeManagerTests`** from `dxn-signalr-server`'s `run_scaleout_lifetime_manager_spec`!
7. **Create `tests/cloudflare-fixture/` `(new)` Matching `context.md` §3.4 Contract:**
   - Standalone `cdylib` crate (`[workspace]` table of its own, `worker-build` compatible, `--panic-unwind` ready) + `wrangler.toml` with `[[migrations]] new_sqlite_classes = ["SignalRHubDO", "SignalRCoordinatorDO"]`.
   - Implement every exact endpoint specified in `context.md` §3.4 (`/health`, `/e2e/reset`, `/test`, `/test-connected`, `/test-auth`, `/hubs/sharded/{shard}`, `/e2e/hub-context/broadcast`).

## Acceptance Criteria & Verification

- [ ] `crates/dxn-signalr-cloudflare` compiles cleanly for `wasm32-unknown-unknown` with **zero** browser DOM deps (`gloo-net`, `gloo-timers`, `web-sys::EventSource`).
- [ ] All Tier 1 `MockDoHost` hibernation tests, ping auto-response tests, limit-enforcement tests, and **all 23 `ScaleoutHubLifetimeManagerTests`** pass on native host `cargo test`.
- [ ] `tests/cloudflare-fixture/` compiles cleanly to `wasm32-unknown-unknown` (and builds with `worker-build` if available locally).
- [ ] Run and pass inside `d:\Work\projects\dXn\dXn.SignalR-wt-cloudflare`:
  ```powershell
  cargo fmt --all --check
  cargo clippy -p dxn-signalr-cloudflare --all-targets --all-features -- -D warnings
  cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
  cargo test -p dxn-signalr-cloudflare --all-features
  cargo check --manifest-path tests/cloudflare-fixture/Cargo.toml --target wasm32-unknown-unknown
  $env:RUSTDOCFLAGS="-D warnings"; cargo doc -p dxn-signalr-cloudflare --all-features --no-deps
  ```
- [ ] Commit all changes cleanly on branch `feat/signalr-server-cloudflare-do/cloudflare-adapter` ready for merge into `..\dXn.SignalR-wt-server`.

## Reporting & Handoff

When finished, post `@coordinator [done] ...` on the board including:
- Worktree path (`d:\Work\projects\dXn\dXn.SignalR-wt-cloudflare`) and branch/commit hash.
- Exact test pass counts (including confirmation that all **23/23 `ScaleoutHubLifetimeManagerTests`** and hibernation eviction tests passed).
- Confirmation of `wasm32-unknown-unknown` build for both `dxn-signalr-cloudflare` and `tests/cloudflare-fixture/`.
- Any runtime notes for `aspire-interop` / Wave 4 `verifier`.
