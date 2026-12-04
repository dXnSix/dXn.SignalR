# 01 — Basic Chat CLI

Demonstrates a complete multi-user SignalR chat workflow using `dxn-signalr-client` over the JSON hub protocol, orchestrated with .NET Aspire.

## Demonstrated Features

- `SignalRClient::connect_with` with dynamic Aspire endpoint wiring
- `invoke_with_args` for request/response hub methods (`JoinRoom`, `GetHistory`, `LeaveRoom`)
- `send_with_args` for fire-and-forget broadcasts (`SendMessage`)
- `register` and `register_typed` server-to-client callbacks (`UserJoined`, `ReceiveMessage`)
- `CallbackHandler::unregister` to detach callbacks dynamically
- Structured `ErrorKind::Hub` (`HubException`) error handling via `error.server_message()`
- Graceful `stop().await` and `disconnect()`

## Run with Aspire

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

Open the Aspire Dashboard URL printed in the terminal to inspect the `chat-server` and `chat-client` logs and health check.
