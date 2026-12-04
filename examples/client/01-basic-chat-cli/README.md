# 01 — Live Multi-User SignalR Chat Room

Full-stack interactive multi-user SignalR chat room pairing a dark-mode browser frontend served at `GET /` with an always-running Rust `dxn-signalr-client` companion bot (`rust-bot`) over the JSON hub protocol, orchestrated with .NET Aspire.

## Demonstrated Features

- `SignalRClient::connect_with` with dynamic Aspire endpoint wiring
- `invoke_with_args` for request/response hub methods (`JoinRoom`, `WhoAmI`, `RoomStats`, `GetHistory`, `LeaveRoom`)
- `send_with_args` for fire-and-forget broadcasts (`SendMessage`)
- `register` and `register_typed` server-to-client callbacks (`UserJoined`, `UserLeft`, `ReceiveMessage`)
- Dynamic `CallbackHandler::unregister` / subscription toggle
- Structured `ErrorKind::Hub` (`HubException`) error handling via `error.server_message()`
- Always-running live Rust companion bot (`rust-bot`) replying to browser messages in real time (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `chat-server` and `chat-client` stay **Running** (green).
2. Click the `chat-server` HTTP URL to launch the **Live Multi-User Chat Room** UI at `/`.
3. Try these interactive controls in your browser:
   - Choose a display name and room (`lobby`), then chat live with the running Rust `rust-bot` (try `/stats`, `/ping`, `/whoami`, or any message).
   - Click **Invoke WhoAmI** and **Invoke RoomStats** to inspect structured JSON responses.
   - Toggle the **ReceiveMessage Subscription** switch off/on to test live callback unregistration.
   - Click **Trigger HubException ("forbidden")** to observe structured server moderation errors.
