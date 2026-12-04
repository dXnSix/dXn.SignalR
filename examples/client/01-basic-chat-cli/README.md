# 01 — Live Multi-User SignalR Chat Room

Full-stack interactive multi-user SignalR chat room with a clean Aspire separation between the pure SignalR backend API (`chat-server`) and the interactive Rust `dxn-signalr-client` app (`chat-client`) hosting its own dark-mode web UI alongside a second live Rust peer (`rust-bot`).

## Demonstrated Features

- Clean client/server separation in Aspire: `chat-server` is a pure SignalR backend API (`GET /` returns JSON service metadata; `/chat` hosts `ChatHub`), while `chat-client` runs `dxn-signalr-client` and serves the interactive UI at its own clickable `http://localhost:<port>` endpoint
- `SignalRClient::connect_with` with dynamic Aspire endpoint wiring
- `invoke_with_args` for request/response hub methods (`JoinRoom`, `WhoAmI`, `RoomStats`, `GetHistory`, `LeaveRoom`)
- `send_with_args` for fire-and-forget broadcasts (`SendMessage`)
- `register` and `register_typed` server-to-client callbacks (`UserJoined`, `UserLeft`, `ReceiveMessage`) streamed live to the UI via SSE (`/events`)
- Dynamic `CallbackHandler::unregister` / subscription toggle executed directly on the live Rust `dxn-signalr-client`
- Structured `ErrorKind::Hub` (`HubException`) error handling via `error.server_message()`
- Second live Rust peer (`rust-bot`) replying to messages in real time (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `chat-server` (pure SignalR backend) and `chat-client` (interactive Rust client UI) stay **Running (Healthy)**.
2. Click the **`chat-client`** HTTP URL to launch the **Live Multi-User Chat Room** UI at `/`.
3. Try these interactive controls in your browser (all executed live by Rust `dxn-signalr-client`):
   - Choose a display name and room (`lobby`), then chat live with the running Rust `rust-bot` peer (try `/stats`, `/ping`, `/whoami`, or any message).
   - Click **Invoke WhoAmI** and **Invoke RoomStats** to inspect structured JSON responses.
   - Toggle the **ReceiveMessage Subscription** switch off/on to execute real `CallbackHandler::unregister()` / re-register calls on the Rust client.
   - Click **Trigger HubException ("forbidden")** to observe structured `ErrorKind::Hub` moderation errors.
