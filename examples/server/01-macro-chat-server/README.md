# 01 — Macro Chat Server (`#[hub]` + `#[hub_client]` on Axum)

A full-stack, strongly-typed multi-room chat application built with `#[hub]`, `#[hub_method("...")]`,
and `#[hub_client]` (`TypedHubCallerClients`), cleanly separated into a **pure SignalR backend API**
(`macro-chat-server`) and a **Rust `dxn-signalr-client` interactive web app** (`macro-chat-client`).

## What this example demonstrates

- **Pure SignalR backend (`macro-chat-server`):** Mounts `/hubs/chat` via `SignalRRouterExt::map_hub`,
  returns JSON API metadata at `GET /`, and serves `GET /health` with zero static web assets.
- Compile-time validated hub methods via `#[hub]` and `#[hub_method("CustomName")]`.
- Strongly-typed client proxy generation via `#[hub_client]` (`ChatClientProxy`).
- Group management (`GroupManager::add_to_group` / `remove_from_group`) and live room counts (`GetRooms`).
- Caller-aware routing (`caller()`, `others_in_group(...)`, and `all_except(...)`).
- **Client-hosted interactive UI (`macro-chat-client`):** Runs the 3-client verification showcase on
  startup, keeps Rust peer **`Alice (Rust)`** online in `#rust-room`, and hosts an interactive UI on
  its own Aspire HTTP URL (`CLIENT_PORT`) powered by a real Rust `dxn-signalr-client` connection and
  SSE (`/events`) — zero JavaScript SignalR SDK needed (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/01-macro-chat-server
aspire run
```

Open the Aspire Dashboard URL printed in the terminal, wait for both `macro-chat-server` and
`macro-chat-client` to show **`Running`**, and **click the `macro-chat-client` HTTP URL** to open
the Interactive Room Chat UI powered by `dxn-signalr-client`.

## Interactive Client UI Workflows

- **Identity**: Change your display name and click **Apply** (`WhoAmI` shows the Rust client's `ConnectionId`).
- **Rooms**: Auto-joins `#rust-room` (where Rust peer `Alice (Rust)` greets you); click `#general`,
  `#ops`, or enter a custom room to invoke `JoinRoom` / `LeaveRoom` and refresh `GetRooms`.
- **Room Messages**: Type in the composer and click **Send** (`SendToRoom` via `others_in_group`) —
  `Alice (Rust)` replies live in `#rust-room`.
- **System Announcements**: Send a `BroadcastExcept` (`all_except`) banner, optionally toggling
  **Exclude my own connectionId** to verify exclusion routing live.
