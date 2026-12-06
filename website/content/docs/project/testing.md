---
title: Testing and CI
description: How the six-crate dXn.SignalR workspace is tested — unit and property tests, 797-test ASP.NET Core parity, Cloudflare MockDoHost/workerd, Aspire multi-server E2E, and CI checks.
group: Project
order: 30
---

For contributors, and for readers deciding how far to trust a platform or protocol claim. The workspace is validated across unit/property suites, an upstream ASP.NET Core parity manifest, Cloudflare Durable Object hibernation tiers, and live Aspire bidirectional E2E runs against ASP.NET Core, Rust Tokio, and Cloudflare `wrangler dev`.

| Layer | Where | Runs with |
|---|---|---|
| Unit and property tests | `#[cfg(test)]` modules across all 6 crates, `dxn-signalr-protocol` `proptest` suites, `dxn-signalr-client/tests/public_*.rs` | `cargo test --workspace --all-features` (no server needed) |
| Upstream ASP.NET Core parity (797 tests) | `tests/parity/test-parity-manifest.json`, `crates/dxn-signalr-server/tests/`, `crates/dxn-signalr-server-tokio/tests/` | `cargo test -p dxn-signalr-server -p dxn-signalr-server-tokio --all-features` |
| Cloudflare Tier 1 (`MockDoHost`) & Tier 2 (`workerd`) | `crates/dxn-signalr-cloudflare/tests/` (including 23/23 `ScaleoutHubLifetimeManagerTests`), `tools-node/vitest.workerd.config.ts` | `cargo test -p dxn-signalr-cloudflare --all-features`; `pnpm --dir tools-node run test:workerd` |
| Documentation examples | rustdoc across all crates, `dxn-signalr-client`, `tests/rust-test-server`, and `dxn-signalr-cloudflare` `documentation_examples.rs` | `cargo test --workspace --all-features` and `cargo test --manifest-path tests/rust-test-server/Cargo.toml` |
| End-to-end & bidirectional interop | `crates/dxn-signalr-client/tests/e2e/`, `tests/wasm-fixture/`, `tests/rust-test-server/`, `tests/cloudflare-fixture/`, Playwright in `tools-node/` | the Aspire runner (`Category=E2E`, `Category=ServerInterop`) |
| Static contracts | `dotnet/dXn.SignalR.E2E.Tests/src/Contracts` | `dotnet test` categories |
| Benchmarks & reference workloads | `benches/hot_paths.rs`, `benches/connection.rs`, `tests/perf` | see [Performance](./performance.md) |

Plain `cargo test --workspace --all-features` never needs a running server: the `e2e` test target is declared with `test = false`.

## Rust checks

The toolchain is pinned to Rust 1.97.0 (`rust-toolchain.toml`), which is also the minimum supported version. Before committing a library change:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
cargo check --workspace --all-targets --all-features
cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo test --manifest-path tests/rust-test-server/Cargo.toml
```

## Multi-server end-to-end tests with Aspire

Service-dependent tests run only through .NET Aspire (`dotnet/dXn.SignalR.AppHost`). Depending on `DXN_SIGNALR_E2E_SERVERS`, the AppHost composes the ASP.NET Core reference service (`dotnet`), the standalone Rust Tokio SignalR server (`rust`), and/or the Cloudflare Durable Objects fixture served via `wrangler dev --local` (`cloudflare`), alongside the test proxy, browser WASM fixture host, and auto-provisioned `wasm-bindgen-cli` / `worker-build` tools. Every endpoint is allocated dynamically.

```bash
# Default: native Rust client against ASP.NET Core
dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E

# Against the Rust Tokio server (bidirectional interop with .NET & JS clients)
DXN_SIGNALR_E2E_SERVERS=rust DXN_SIGNALR_E2E_TARGETS=native dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E

# Against Cloudflare Durable Objects (wrangler dev)
DXN_SIGNALR_E2E_SERVERS=cloudflare dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E

# Browser WASM matrix
DXN_SIGNALR_E2E_TARGETS=chromium,firefox,webkit dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
```

| Variable | Values | Default |
|---|---|---|
| `DXN_SIGNALR_E2E_SERVERS` | `dotnet`, `rust`, `cloudflare`, or `all` | `dotnet` |
| `DXN_SIGNALR_E2E_TARGETS` | `native`, `chromium`, `firefox`, `webkit`, `android`, `ios`, `android-app`, `android-app-release`, or `all` | `native` |
| `DXN_SIGNALR_E2E_PROTOCOLS` | `json`, `messagepack`, or `all` | `all` |
| `DXN_SIGNALR_E2E_SCENARIOS` | scenario names, or `all` | `all` |
| `DXN_SIGNALR_E2E_TRANSPORTS` | `websockets`, `long-polling`, `server-sent-events`, or `all` | `websockets` |
| `DXN_SIGNALR_SOAK_SECONDS` | how long `soak-chaos` runs | `120` |

## CI workflows

- **Quality (`quality.yml`):** Every push to `master` runs `rustfmt`, `clippy`, and `unit-contract` (JSON `--no-default-features` and MessagePack `--all-features`). Pull requests also run the full native OS/toolchain matrix, WASM checks, Android/iOS checks, threaded WASM, `rustdoc`, `dependency-security`, and static `contracts`.
- **End-to-end (`e2e.yml`):** Runs Aspire E2E matrices on pull requests and manual dispatch across native, browsers, Android, iOS, and multi-server interop.
- **Docs (`docs.yml`):** Builds `website/`, verifies every internal link and anchor with `pnpm check:links`, and deploys to GitHub Pages on pushes to `master`.

Next: [Architecture](./architecture.md) or [Releases](./releasing.md).
