# 03 — Streaming & Uploads

Demonstrates all three SignalR streaming and bidirectional RPC patterns with `dxn-signalr-client`:

1. **Server-to-client streaming (`enumerate_with_args`)** with early cancellation (dropping `ManualStream` sends `CancelInvocation`).
2. **Client-to-server bounded upload streaming** (`ArgumentConfiguration::stream` backed by a bounded `futures::channel::mpsc` channel).
3. **Bidirectional server-to-client `ClientResult`** (`register` + `ctx.expects_result()` + `InvocationContext::spawn` + `ctx.complete(decision)`).

## Run with Aspire

```bash
cd examples/client/03-streaming-and-uploads
aspire run
```
