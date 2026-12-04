# Shared Context & Architecture

Read this entire file before executing any worker brief in `workers/`.

## 1. Problem & Locked-In Session Decisions

- **Problem statement:** Expand `dXn.SignalR` from a Rust SignalR Client into a complete, full-stack ASP.NET Core SignalR implementation in Rust — containing the **SignalR Client**, a **1:1 port of the ASP.NET Core SignalR Server** (100% of server API and 100% of behavioral/protocol/hub/transport tests cloned and passing), and a **Cloudflare Workers & Durable Objects adapter** (with hibernation, SQLite groups/timers, and multi-shard fan-out) — orchestrated and verified end-to-end through **.NET Aspire**.
- **Agreed decisions & rationale:**
  1. **Upstream target = latest ASP.NET Core SignalR (`dotnet/aspnetcore/src/SignalR`):** `SignalR/SignalR` is legacy ASP.NET SignalR 2.x (`.NET Framework 4.5` / OWIN) and has **zero wire compatibility** with `dXn.SignalR`. The authoritative upstream reference is sparsely cloned (read-only) at `d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR` (commit `d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3`: 174 `.cs` files / 18,147 LOC, 797 unique tests across 74 `.cs` files).
     - *Fallback if missing:* `git clone --depth 1 --filter=blob:none --sparse https://github.com/dotnet/aspnetcore.git artifacts-temp/upstream-aspnetcore-signalr`; then `git -C artifacts-temp/upstream-aspnetcore-signalr sparse-checkout set src/SignalR`.
  2. **100% test parity via `tests/parity/test-parity-manifest.json`:** Every single one of the **797** unique upstream server/common tests (666 `[Fact]` + 131 `[Theory]` across `SignalR.Common.Tests` [122], `Http.Connections.Tests` [257], `SignalR.Tests` [383], and `Specification.Tests` [35]) MUST be tracked by exact `Namespace.Class.Method`.
     - Port **100%** of behavioral, protocol, framing, handshake, negotiate, hub, dispatcher, lifetime manager, filter, streaming, client-result, stateful reconnect, auth/refresh, and transport tests (preserving every `[Theory]` data case).
     - Port and run all **23 `ScaleoutHubLifetimeManagerTests`** against our multi-shard Cloudflare DO / backplane harness.
     - Log strictly `.NET`-runtime-only internals (`NewtonsoftJsonHubProtocol`, `MemoryBufferWriter`, `Utf8BufferTextReader/Writer`, `NativeAotTests`, `HttpConnectionsEventSource` ETW, runtime IL `TypedClientBuilder` internals replaced by proc-macro compile/runtime tests) as explicit, justified `excluded` entries in `test-parity-manifest.json` — never silently dropped.
  3. **Pure Virtual Cargo Workspace + Client Rename:** Reorganize `dXn.SignalR` into a pure virtual workspace at root `Cargo.toml` with 6 clean member crates under `crates/`:
     - `crates/dxn-signalr-protocol` (shared zero-runtime wire layer)
     - `crates/dxn-signalr-client` (existing client renamed from `dxn-signalr`)
     - `crates/dxn-signalr-macros` (`#[hub]`, `#[hub_method]`, `#[hub_client]`)
     - `crates/dxn-signalr-server` (runtime-agnostic server core)
     - `crates/dxn-signalr-server-tokio` (native Tokio HTTP/WS/SSE/LP host)
     - `crates/dxn-signalr-cloudflare` (Cloudflare Workers & Durable Objects adapter)
     - Dependent downstream apps will be adapted separately later; browser `wasm32` (`gloo`/`web-sys`) stays 100% isolated from Cloudflare Workers `wasm32` (`worker`).
  4. **Transports scope:**
     - `dxn-signalr-server-tokio`: Full parity — WebSockets (HTTP/1.1 Upgrade + HTTP/2 Extended CONNECT RFC 8441), Server-Sent Events (Text-only + `POST`), Long Polling (`GET`/`POST`/`DELETE`), Stateful Reconnect (`useStatefulReconnect`, `Ack`/`Sequence`), and `POST /refresh`.
     - `dxn-signalr-cloudflare`: **WebSockets-only by default** (`availableTransports: [{ transport: "WebSockets", transferFormats: ["Text", "Binary"] }]`), because open SSE streams and pending Long Polling fetches prevent Durable Object hibernation.
  5. **Hub authoring API:** Provide **both** a macro-free core trait/builder API (`Hub`, `HubBuilder`, manual method registration) AND ergonomic proc-macros (`#[hub]`, `#[hub_method("CustomName")]`, `#[hub_client]` for strongly-typed `Hub<T>`).
  6. **Cloudflare Durable Objects baseline (all in Phase 4 / Wave 3):**
     - **SQLite-backed Durable Objects** (`new_sqlite_classes`) using `state.storage().sql()`.
     - **WebSocket Hibernation API** (`accept_websocket_with_tags`, `serialize_attachment`, `set_websocket_auto_response`, `websocket_message`/`close`/`error`).
     - Immutable WS tags (`cid:<id>`, `uid:<uid>`) for O(1) `Client`/`User` lookup; dynamic Groups in DO SQLite (`signalr_groups`); compact `ConnectionAttachment` (≤16 KiB) with SQLite spill (`signalr_connection_items`); single DO Alarm multiplexed via `signalr_timers` SQLite table.
     - JSON ping auto-response `("{\"type\":6}\x1e", "{\"type\":6}\x1e")` (0 DO wake / 0 GB-s idle); MessagePack binary ping `[0x02, 0x91, 0x06]` zero-allocation fast-path reply in `websocket_message`.
     - Single-shard, room/tenant-sharded, AND **global multi-shard cross-DO fan-out** (`CloudflareHubContext` + Coordinator DO shard directory / fan-out backplane, verified by all 23 `ScaleoutHubLifetimeManagerTests`).
  7. **Single lockstep release tag `vX.Y.Z`:** All 6 workspace crates share `[workspace.package] version` and release under a single `vX.Y.Z` tag and single GitHub Release via `release-plz` (`git_only = true`, `publish = false`).
  8. **Strict SignalR-only repo cleanup:** Remove all `RayX`, `RayX.GameX`, `rayx_devkit`, and unrelated external-consumer mentions from active docs, skills, website, and `.NET` comments, AND remove the historical `.agentx/` directory (plus the AgentX block in `AGENTS.md`/`CLAUDE.md`).
  9. **Aspire E2E keeps `.NET` `dXn.SignalR.TestService` AND adds Rust Tokio + Cloudflare `wrangler dev` servers:** Selectable via `DXN_SIGNALR_E2E_SERVERS` (`dotnet`, `rust`, `cloudflare`, or comma-separated) to prove true bidirectional interop (Rust/.NET/JS clients ↔ ASP.NET Core, Rust Tokio, and Cloudflare `workerd` servers) while preserving Kestrel-specific client tests (`http3`, `windows-auth`).
- **Explicit non-goals:**
  - Legacy ASP.NET SignalR 2.x protocol support.
  - Redis, SQL Server, or Azure Service Bus backplanes.
  - Publishing to crates.io (`publish = false`).
  - Modifying the primary checkout (`d:\Work\projects\dXn\dXn.SignalR`) directly.

---

## 2. Verified Codebase Map

### Existing Files in `d:\Work\projects\dXn\dXn.SignalR`
- `Cargo.toml` — Currently root `[package] name = "dxn-signalr"` (v1.1.1, Rust `1.97`, edition `2021`); becomes pure `[workspace]` manifest in Wave 0.
- `build.rs`, `src/**`, `tests/public_*.rs`, `tests/documentation_examples.rs`, `tests/e2e/**`, `tests/perf/**`, `benches/**` — Existing client crate; moves to `crates/dxn-signalr-client/` in Wave 0 (protocol modules extracted to `crates/dxn-signalr-protocol/`).
- `src/platform.rs` — Existing `MaybeSend`, `MaybeSendSync`, `LockExt`, `RwLockExt` (reused across protocol & server core).
- `src/protocol/{mod,hub_protocol,negotiate,framing,codec,invoke,msgpack,stateful,case_insensitive,messages}.rs` — Existing panic-free wire protocol layer (note: `src/protocol/close.rs` is an uncompiled orphan file to delete during extraction).
- `src/communication/{transport,liveness,stateful}.rs` — Pure transport enum, clock-injected liveness tracker, and `StatefulMessageBuffer` (extract shared core pieces into `dxn-signalr-protocol`).
- `tests/wasm-fixture/Cargo.toml`, `tests/e2e-scenarios/Cargo.toml`, `tests/android-harness/Cargo.toml` — Isolated test/harness crates (update path from `"../.."` to `"../../crates/dxn-signalr-client"` and rename dep to `dxn-signalr-client`).
- `release-plz.toml`, `.github/workflows/{quality,e2e,perf,release-plz}.yml`, `.gitignore` — Release & CI configuration.
- `dotnet/dXn.SignalR.AppHost/src/{AppHost,RepositoryLayout,TestCertificates,ThreadedWasm,WasmBindgenToolchain}.cs` — Aspire orchestrator (already uses `AddExecutable` + `WaitForCompletion` for cargo/tools).
- `dotnet/dXn.SignalR.TestService/src/**` — Reference ASP.NET Core 10 SignalR test service (KEEP intact for bidirectional interop!).
- `dotnet/dXn.SignalR.E2E.Tests/src/Contracts/{Cargo,ManifestHygieneTests,MobileTlsTests,WasmGatingTests,WasmTransportTests,ThreadedWasmBuildTests,RepositoryTests,WorkflowContractTests,ReleaseAutomationTests,ReleaseConsumptionTests}.cs` — Static repo & manifest contract tests.
- `dotnet/dXn.SignalR.E2E.Tests/src/Scenarios/{CellRunners,MobileCellRunners,ScenarioCatalog}.cs`, `Performance/{PerformanceRunner,MicroBenchmarkBudget}.cs`, `Infrastructure/AspireEnvironment.cs` — E2E & perf orchestration.
- `tools-node/` — Playwright specs (`chromium`, `firefox`, `webkit`) & Node tooling.
- `AGENTS.md`, `CLAUDE.md`, `README.md`, `docs/**`, `website/**`, `.claude/skills/dxn-signalr/**` — Docs & guidance (contain the 12 active files with `RayX` mentions).
- `.agentx/**` — Historical AgentX directory to remove in Wave 0.

### New Files & Crates to Create `(new)`
- `crates/dxn-signalr-protocol/` `(new)` — Pure Rust, zero-runtime wire protocol crate (`Cargo.toml`, `src/{lib,error,platform,hub_protocol,transport,negotiate,handshake,framing,codec,invoke,msgpack,stateful,case_insensitive,liveness}.rs`, `tests/protocol_parity.rs`).
- `crates/dxn-signalr-client/` `(new)` — Moved & renamed existing client crate depending on `dxn-signalr-protocol`.
- `crates/dxn-signalr-macros/` `(new)` — Proc-macro crate (`#[hub]`, `#[hub_method]`, `#[hub_client]`).
- `crates/dxn-signalr-server/` `(new)` — Runtime-agnostic SignalR server core (`Cargo.toml`, `src/{lib,error,options,hub,context,clients,groups,lifetime,store,dispatcher,filter,streaming,client_results,connection,machine,auth,serialized}.rs`, `tests/{hub_connection_handler,lifetime_manager,scaleout_spec,filters,streaming,client_results,stateful_reconnect,auth_refresh,macros_typed_client}.rs`).
- `crates/dxn-signalr-server-tokio/` `(new)` — Native Tokio + Hyper/Axum HTTP Connections & Transports host (`Cargo.toml`, `src/{lib,options,manager,dispatcher,negotiate,refresh,auth,transports/{mod,websockets,sse,long_polling},axum}.rs`, `tests/{http_connection_dispatcher,http_connection_manager,negotiate_protocol,transports,auth_refresh,stateful_reconnect,functional_e2e}.rs`).
- `crates/dxn-signalr-cloudflare/` `(new)` — Cloudflare Workers + Durable Objects adapter (`Cargo.toml`, `src/{lib,platform,edge,negotiate_token,do_hub,attachment,sqlite_store,alarms,lifetime,hub_context,multi_shard}.rs`, `tests/{mock_do_host,hibernation_eviction,ping_auto_response,scaleout_23_spec}.rs`).
- `tests/parity/test-parity-manifest.json` `(new)` — Complete 797-test traceability manifest linking every upstream C# test to its Rust test or explicit `.NET`-only exclusion.
- `tests/rust-test-server/` `(new)` — Standalone Rust Tokio test-service binary for Aspire E2E (excluded from root workspace default build if appropriate, or workspace member with `publish = false`).
- `tests/cloudflare-fixture/` `(new)` — Standalone `cdylib` Cloudflare Worker + Durable Object test fixture (`Cargo.toml` with own `[workspace]`, `wrangler.toml`, `src/lib.rs`) excluded from root `[workspace]`, built with `worker-build` and run by `wrangler dev` / Vitest.

---

## 3. Frozen Interfaces & Shared Contracts

All parallel waves depend on these exact contracts. Do **not** change these signatures silently — coordinate via `@coordinator` on the board if an adjustment is required.

### 3.1 Workspace & Crate Dependency DAG

```toml
# Root Cargo.toml (pure virtual workspace)
[workspace]
resolver = "2"
members = [
    "crates/dxn-signalr-protocol",
    "crates/dxn-signalr-client",
    "crates/dxn-signalr-macros",
    "crates/dxn-signalr-server",
    "crates/dxn-signalr-server-tokio",
    "crates/dxn-signalr-cloudflare",
]
exclude = [
    "tests/wasm-fixture",
    "tests/e2e-scenarios",
    "tests/android-harness",
    "tests/rust-test-server",
    "tests/cloudflare-fixture",
]

[workspace.package]
version = "2.0.0" # or 1.2.0 — single lockstep version across all 6 crates
edition = "2021"
rust-version = "1.97"
license = "MIT"
repository = "https://github.com/dXnSix/dXn.SignalR"
```

- **Strict dependency rule:** `dxn-signalr-protocol` and `dxn-signalr-server` MUST have **zero** dependencies on `tokio`, `hyper`, `axum`, `worker`, `web-sys`, `gloo-net`, or `gloo-timers`. Both MUST pass `cargo check --target wasm32-unknown-unknown --all-features --lib`.

### 3.2 `dxn-signalr-protocol` Server-Symmetry Contract (Wave 0)

In addition to all existing client codecs, `dxn-signalr-protocol` MUST expose:
- `HubProtocolKind::{Json, MessagePack}` (`version = 1 | 2`, `is_version_supported(v) => v == 1 || v == 2`, `from_protocol_name(&str)`).
- Full bidirectional `InboundMessage<'a>` decoding for all 9 SignalR message types:
  - `1` (`Invocation`): `invocation_id: Option<&'a str>`, `target: &'a str`, `arguments: Vec<Payload<'a>>`, `headers: Option<BTreeMap<String, String>>`, `stream_ids: Vec<&'a str>`.
  - `2` (`StreamItem`): `invocation_id: &'a str`, `item: Payload<'a>`, `headers`.
  - `3` (`Completion`): `invocation_id: &'a str`, `outcome: CompletionOutcome<'a>`, `headers`.
  - `4` (`StreamInvocation`): `invocation_id: &'a str`, `target: &'a str`, `arguments: Vec<Payload<'a>>`, `headers`, `stream_ids`.
  - `5` (`CancelInvocation`): `invocation_id: &'a str`, `headers`.
  - `6` (`Ping`), `7` (`Close { error: Option<String>, allow_reconnect: bool }`), `8` (`Ack { sequence_id: u64 }`), `9` (`Sequence { sequence_id: u64 }`), `Other(u8)` (silently ignored for forward compatibility).
- Full bidirectional outbound encoders including `OutboundMessage::close(protocol, error: Option<&str>, allow_reconnect: bool)`, `OutboundMessage::ping(protocol)`, `OutboundMessage::ack(protocol, seq)`, `OutboundMessage::sequence(protocol, seq)`, and optional headers on `Invocation`/`StreamItem`/`Completion`.
- Server handshake helpers:
  - `parse_handshake_request(frame: &[u8]) -> Result<(HandshakeRequest, &[u8]), ProtocolError>` (splits at first `0x1E`, preserves trailing coalesced bytes).
  - `encode_handshake_response(error: Option<&str>) -> SerializedFrame` (`{}\x1e` or `{"error":"..."}\x1e`).
- Server negotiate models: `NegotiateResponseV0`, `NegotiateResponseV1` (with `connection_id`, `connection_token`, `negotiate_version`, `available_transports`, `use_stateful_reconnect`, `token_lifetime_seconds`), `NegotiateRedirect { url, access_token }`, `NegotiateError { error }`, plus `NegotiateProtocol::parse_response` (rejecting legacy SignalR 2.x `"ProtocolVersion"`).
- Shared `MaybeSend`, `MaybeSendSync`, and `BoxFuture<'a, T>` (`Send` when `not(target_arch = "wasm32")`, unconstrained on `target_arch = "wasm32"`).

### 3.3 `dxn-signalr-server` Frozen Runtime-Agnostic Traits (Wave 1 → Waves 2 & 3)

```rust
/// Pure Sans-I/O protocol state machine (synchronous, deterministic, panic-free).
/// Tokio keeps ConnectionSnapshot in RAM; Cloudflare DO persists it in ws.serialize_attachment().
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionSnapshot {
    pub schema_version: u8,
    pub connection_id: String,
    pub protocol: Option<HubProtocolKind>,
    pub protocol_version: u8,
    pub handshake_completed: bool,
    pub user_id: Option<String>,
    pub claims: Vec<(String, String)>,
    pub items: BTreeMap<String, serde_json::Value>,
    pub items_spilled_to_sql: bool,
    pub connected_at_ms: i64,
    pub last_activity_ms: i64,
}

pub enum RawFrame {
    Text(String),
    Binary(Vec<u8>),
}

pub enum ServerAction {
    SendFrame(RawFrame),
    PersistSnapshot,
    InvokeHub {
        invocation_id: Option<String>,
        target: String,
        arguments: Vec<OwnedPayload>,
        headers: BTreeMap<String, String>,
        stream_ids: Vec<String>,
    },
    StartServerStream {
        invocation_id: String,
        target: String,
        arguments: Vec<OwnedPayload>,
        headers: BTreeMap<String, String>,
        stream_ids: Vec<String>,
    },
    PushClientStreamItem { stream_id: String, item: OwnedPayload },
    CompleteClientStream { stream_id: String, error: Option<String> },
    CancelInvocation { invocation_id: String },
    ResolveClientResult { invocation_id: String, outcome: OwnedCompletionOutcome },
    AckReceived { sequence_id: u64 },
    SequenceReceived { sequence_id: u64 },
    CloseConnection { error: Option<String>, allow_reconnect: bool, send_close_frame: Option<RawFrame> },
}

pub trait FrameSink: MaybeSendSync {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>>;
    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
}

pub trait GroupStore: MaybeSendSync {
    fn add<'a>(&'a self, group: &'a str, conn_id: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
    fn remove<'a>(&'a self, group: &'a str, conn_id: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
    fn remove_all_for_connection<'a>(&'a self, conn_id: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
    fn members<'a>(&'a self, group: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>>;
}

pub trait HubLifetimeManager: MaybeSendSync {
    fn on_connected<'a>(&'a self, conn: Arc<HubConnectionContext>) -> BoxFuture<'a, Result<(), ServerError>>;
    fn on_disconnected<'a>(&'a self, conn: Arc<HubConnectionContext>) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_all<'a>(&'a self, method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_all_except<'a>(&'a self, method: &'a str, args: &'a [EncodedArg], excluded: &'a [String]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_connection<'a>(&'a self, conn_id: &'a str, method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_connections<'a>(&'a self, conn_ids: &'a [String], method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_group<'a>(&'a self, group: &'a str, method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_group_except<'a>(&'a self, group: &'a str, method: &'a str, args: &'a [EncodedArg], excluded: &'a [String]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_groups<'a>(&'a self, groups: &'a [String], method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_user<'a>(&'a self, user_id: &'a str, method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn send_users<'a>(&'a self, user_ids: &'a [String], method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<(), ServerError>>;
    fn add_to_group<'a>(&'a self, conn_id: &'a str, group: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
    fn remove_from_group<'a>(&'a self, conn_id: &'a str, group: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
    fn invoke_connection<'a>(&'a self, conn_id: &'a str, method: &'a str, args: &'a [EncodedArg]) -> BoxFuture<'a, Result<OwnedPayload, ServerError>>;
    fn set_connection_result<'a>(&'a self, conn_id: &'a str, invocation_id: &'a str, outcome: OwnedCompletionOutcome) -> BoxFuture<'a, Result<(), ServerError>>;
    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor>;
}

pub trait Clock: MaybeSendSync {
    fn now_epoch_ms(&self) -> i64;
}

pub trait TimerScheduler: MaybeSendSync {
    fn schedule<'a>(&'a self, timer_id: &'a str, fire_at_ms: i64, payload: Vec<u8>) -> BoxFuture<'a, Result<(), ServerError>>;
    fn cancel<'a>(&'a self, timer_id: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;
}
```

- **Upstream `HubOptions` defaults (exact match):**
  - `handshake_timeout = 15s`, `keep_alive_interval = 15s`, `client_timeout_interval = 30s`, `maximum_receive_message_size = Some(32_768)`, `enable_detailed_errors = false`, `stream_buffer_capacity = 10`, `maximum_parallel_invocations_per_client = 1`, `stateful_reconnect_buffer_size = 100_000`.
- **Reusable 23-test Scaleout Spec:** `dxn-signalr-server` exports a test-support harness `run_scaleout_lifetime_manager_spec` covering all 23 tests from `server/Specification.Tests/src/ScaleoutHubLifetimeManagerTests.cs`, invoked by `dxn-signalr-cloudflare` against its multi-shard DO backplane.

### 3.4 Frozen Cloudflare Fixture & Aspire Contract (Wave 3: `cloudflare-adapter` ↔ `aspire-interop`)

Both Wave 3 parallel workers build against this exact fixture contract so neither touches the other's files:
- Fixture directory: `tests/cloudflare-fixture/` (owned by `cloudflare-adapter`), `wrangler.toml` with SQLite DO bindings `SIGNALR_HUB` (`SignalRHubDO`) and `SIGNALR_COORDINATOR` (`SignalRCoordinatorDO`) under `[[migrations]] new_sqlite_classes = ["SignalRHubDO", "SignalRCoordinatorDO"]`.
- Build command (invoked by Aspire): `worker-build --release` inside `tests/cloudflare-fixture/`.
- Run command (invoked by Aspire): `pnpm --dir tools-node exec wrangler dev --config ../tests/cloudflare-fixture/wrangler.toml --port <PORT> --ip 127.0.0.1 --local`.
- HTTP/SignalR endpoints exposed by `tests/cloudflare-fixture/`:
  - `GET /health` → `200 OK` (`"ok"`)
  - `POST /e2e/reset` → `200 OK` (clears test shard state)
  - `POST /test/negotiate` & `GET /test` (WS upgrade, supports `?skipNegotiation` / direct WS) → standard `TestHub` parity methods (`Echo`, `Add`, `ThrowHubException`, `ThrowError`, `JoinGroup`, `LeaveGroup`, `SendToGroup`, `BroadcastAll`, `SendToUser`, `TriggerCallback`, `RequestClientResult`, `CounterStream`, `SumStream`, `OnConnected` greeting on `/test-connected`, Bearer auth on `/test-auth`).
  - `POST /hubs/sharded/{shard}/negotiate` & `GET /hubs/sharded/{shard}` → room/tenant-sharded DO hub + `POST /e2e/hub-context/broadcast` exercising external `CloudflareHubContext` (single-shard & multi-shard global fan-out).
- Internal DO dispatch route `https://signalr.internal/__dispatch` MUST be blocked (`404`/`403`) on the public Edge Worker router.

### 3.5 `tests/parity/test-parity-manifest.json` Schema

```json
{
  "upstream_repo": "https://github.com/dotnet/aspnetcore",
  "upstream_commit": "d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3",
  "upstream_total_tests": 797,
  "entries": [
    {
      "upstream_project": "Microsoft.AspNetCore.SignalR.Common.Tests",
      "upstream_file": "common/SignalR.Common/test/JsonHubProtocolTests.cs",
      "upstream_test": "JsonHubProtocolTests.WriteMessage_Invocation",
      "kind": "fact",
      "status": "ported",
      "rust_crate": "dxn-signalr-protocol",
      "rust_test": "protocol_parity::json_hub_protocol::write_message_invocation",
      "exclusion_reason": null
    }
  ]
}
```
- Allowed `status` values: `"ported"` | `"excluded"`. Every `"excluded"` entry MUST have a non-empty `exclusion_reason` restricted strictly to `.NET`-runtime-only internals (e.g., `NewtonsoftJson`, `NativeAot`, `Utf8BufferTextReader/Writer`, `MemoryBufferWriter`, ETW `EventSource`). Zero silent omissions allowed.

---

## 4. Repository Rules & Invariants

- **Strict crates.io only:** Git dependencies and `[patch]` entries in any `Cargo.toml` are forbidden. `publish = false` on every crate.
- **No shell scripts:** Do NOT add `.ps1`, `.sh`, `.mjs`, `.cmd`, `.bat` test scripts or `scripts/` directories (enforced by `RepositoryTests`). Service-dependent tests run ONLY through Aspire (`dotnet test`) or `cargo test`. Never bind fixed ports (`5220`, `7878`).
- **No test hooks in production library `src/`:** Fault controls and probes live strictly in test binaries (`dotnet/dXn.SignalR.TestService`, `tests/rust-test-server`, `tests/cloudflare-fixture`) or `#[cfg(test)]` modules.
- **Panic-free protocol & machine code:** Keep `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing))]` on `dxn-signalr-protocol` and `dxn-signalr-server`'s Sans-I/O `machine.rs`.
- **Uniform `cfg(target_arch = "wasm32")`:** Never use `target_family` in library `src/`. Keep `compile_error!` on non-`unknown` wasm32 in `dxn-signalr-client`.
- **Rustdoc & docs examples:** `#![warn(missing_docs)]` on public crates; `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps`; every ` ```rust ` block in `README.md` and `docs/*.md` MUST have a compiled copy in `documentation_examples.rs`.
- **Conventional Commits:** `feat(scope): ...`, `fix(scope): ...`, `refactor(scope): ...`, `test(scope): ...`, `ci(scope): ...`, `docs(scope): ...`. Never add Claude co-author lines. Never use `!` or `BREAKING CHANGE:` unless explicitly authorized.
- **Worktree discipline:** NEVER edit files in `d:\Work\projects\dXn\dXn.SignalR` (primary checkout). Always verify `git rev-parse --show-toplevel` matches your assigned worktree path before editing or running builds.
- **Windows PowerShell 5.1:** Never use `&&` or `||` in shell commands; use `;` and check `$LASTEXITCODE`.

---

## 5. Global Verification Commands

Run inside the target worktree (`d:\Work\projects\dXn\dXn.SignalR-wt-server` or per-worker worktree):

- **Format & Lint:**
  ```powershell
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features -- -D warnings
  cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
  ```
- **WASM cross-checks (proving zero browser/Workers bleed):**
  ```powershell
  cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
  cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
  cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib
  cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
  ```
- **Unit, Parity & Doc Tests:**
  ```powershell
  cargo test --workspace --all-features
  $env:RUSTDOCFLAGS="-D warnings"; cargo doc --workspace --all-features --no-deps
  ```
- **.NET Static Contracts & Aspire Bidirectional E2E:**
  ```powershell
  dotnet build dXn.SignalR.slnx
  dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain|Category=Platform"
  $env:DXN_SIGNALR_E2E_SERVERS="dotnet,rust,cloudflare"; $env:DXN_SIGNALR_E2E_TARGETS="native,chromium"; dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
  ```
- **Release config dry-run:**
  ```powershell
  release-plz update --dry-run
  ```
