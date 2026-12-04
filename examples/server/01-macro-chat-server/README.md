# 01 — Macro Chat Server (`#[hub]` + `#[hub_client]` on Axum)

A full-stack, strongly-typed multi-room chat application built with `#[hub]`, `#[hub_method("...")]`,
and `#[hub_client]` (`TypedHubCallerClients`), mounted on `axum::Router` via
`SignalRRouterExt::map_hub` and serving a live interactive web frontend directly at `GET /`.

## What this example demonstrates

- Compile-time validated hub methods via `#[hub]` and `#[hub_method("CustomName")]`.
- Strongly-typed client proxy generation via `#[hub_client]` (`ChatClientProxy`).
- Group management (`GroupManager::add_to_group` / `remove_from_group`) and live room counts (`GetRooms`).
- Caller-aware routing (`caller()`, `others_in_group(...)`, and `all_except(...)`).
- An always-running companion Rust `dxn-signalr-client` peer (**`Alice (Rust)`**) that verifies all
  chat flows on startup and stays **`Running`** continuously in `#rust-room` to greet and reply to
  your browser live (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/01-macro-chat-server
aspire run
```

Open the Aspire Dashboard URL printed in the terminal, wait for both `macro-chat-server` and
`macro-chat-client` to show **`Running`**, and **click the `macro-chat-server` HTTP URL** to open
the Interactive Room Chat UI.

## Interactive Web UI Workflows

- **Identity**: Change your display name and click **Apply** (`WhoAmI` shows your `ConnectionId`).
- **Rooms**: Auto-joins `#rust-room` (where Rust peer `Alice (Rust)` greets you); click `#general`,
  `#ops`, or enter a custom room to switch rooms, view live member counts, or click **Leave Room**.
- **Room Messages**: Type in the composer and click **Send** (`SendToRoom` via `others_in_group`) —
  `Alice (Rust)` replies live in `#rust-room`.
- **System Announcements**: Send a `BroadcastExcept` (`all_except`) banner, optionally toggling
  **Exclude my own connectionId** to verify exclusion routing live.
