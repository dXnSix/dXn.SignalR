# Streaming and client results

`dxn-signalr-server` supports all three ASP.NET Core SignalR advanced invocation patterns over both
JSON and MessagePack: server-to-client streaming, client-to-server upload streaming, and
server-to-client invocations returning a value (`InvokeAsync`).

## Server-to-client streaming (`ServerStream`)

Streaming hub methods handle `StreamInvocation` (message type `4`) and return a `ServerStream`
(`Pin<Box<dyn Stream<Item = Result<EncodedArg, ServerError>> + Send>>` natively, `!Send` on
`wasm32`). Each yielded `Ok(EncodedArg)` is sent as a `StreamItem` (type `2`), followed by a final
`Completion` (type `3`). Yielding `Err(err)` sends a `Completion` with an error message and ends
the stream.

When the client sends `CancelInvocation` (type `5`), `DefaultHubDispatcher` triggers the stream's
`CancellationToken` and drops the stream immediately.

With `HubBuilder`:

```rust
use dxn_signalr_server::{EncodedArg, HubBuilder, HubDescriptor, ServerError, ServerStream};
use futures_util::stream;

fn build_counter_hub() -> Result<HubDescriptor, ServerError> {
    Ok(HubBuilder::new("StreamHub")
        .stream_method("Count", |_ctx, args, _streams| {
            Box::pin(async move {
                let count: i32 = args
                    .first()
                    .map(|a| a.decode())
                    .transpose()?
                    .unwrap_or(5);
                let items: Vec<Result<EncodedArg, ServerError>> =
                    (1..=count).map(|n| Ok(EncodedArg::from(n))).collect();
                Ok(Box::pin(stream::iter(items)) as ServerStream)
            })
        })?
        .build())
}
```

With `#[hub]`, any public method whose return type is `ServerStream` or
`Result<ServerStream, ServerError>` is automatically registered as a server streaming method.

## Client-to-server upload streaming (`ClientStreamReceiver` & `StreamTracker`)

Clients can attach one or more upload stream IDs (`streamIds`) to any unary or streaming hub
invocation. The server manages bounded per-stream channels via `StreamTracker` (default capacity
`HubOptions::stream_buffer_capacity = Some(10)`):

- Declare upload stream count on a `HubMethodDescriptor` with `.with_upload_streams(n)` (or accept
  `ClientStreamReceiver` parameters directly in a `#[hub]` method, which sets the count
  automatically).
- Each receiver wraps a `futures_channel::mpsc::Receiver<Result<OwnedPayload, ServerError>>`
  accessible via `receiver.into_inner()`.
- **Race-free registration via `dispatch_action_owned`:** When a transport delivers an `Invocation`
  and its first `StreamItem` frames in the same read batch, `HubDispatcher::dispatch_action_owned`
  registers every upload `stream_id` in `StreamTracker` **synchronously before** returning the
  spawned future. Subsequent `PushClientStreamItem` and `CompleteClientStream` actions therefore
  never race ahead of the spawned hub task.

```rust
use std::sync::Arc;
use dxn_signalr_server::{
    ClientStreamReceiver, EncodedArg, HubBuilder, HubDescriptor, HubMethodDescriptor, ServerError,
};
use futures_util::StreamExt;

fn build_upload_hub() -> Result<HubDescriptor, ServerError> {
    let sum_desc = HubMethodDescriptor::unary(
        "SumStream",
        Vec::new(),
        Arc::new(|_ctx, _args, mut streams: Vec<ClientStreamReceiver>| {
            Box::pin(async move {
                let mut rx = streams
                    .pop()
                    .ok_or_else(|| ServerError::InvalidArguments("missing stream".into()))?
                    .into_inner();
                let mut total: i64 = 0;
                while let Some(item) = rx.next().await {
                    let payload = item?;
                    let value: i64 = payload.decode()?;
                    total += value;
                }
                Ok(Some(EncodedArg::from(total)))
            })
        }),
    )
    .with_upload_streams(1);

    Ok(HubBuilder::new("UploadHub").descriptor(sum_desc)?.build())
}
```

## Server-to-client client results (`SingleClientProxy::invoke_core`)

To ask a specific client for a return value (matching ASP.NET Core's `ISingleClientProxy.InvokeAsync<T>`):

1. Obtain a `SingleClientProxy` via `ctx.clients.caller()` or `ctx.clients.client(connection_id)`
   (or a `#[hub_client]` proxy built via `TypedHubCallerClients::caller()` / `.client(id)`).
2. Call `invoke_core(method, args)` (returning `OwnedPayload`) or import `SingleClientProxyExt`
   and call `invoke::<T>(method, args)` / `invoke_with_cancellation::<T>(...)`.
3. Internally, `ClientResultsManager` allocates a unique server invocation ID, registers a one-shot
   completion slot bound to the target connection, and resolves it when `ServerAction::ResolveClientResult`
   arrives from that client (or fails it if the client disconnects, cancels, or returns an error).

> [!IMPORTANT]
> If a hub method awaits `ctx.clients.caller().invoke::<T>(...)` on the **same** connection that
> invoked the hub method, configure `hub_options.maximum_parallel_invocations_per_client = 2` (or
> higher) or ensure the dispatcher processes incoming client-result `Completion` frames without
> waiting for the invocation semaphore. `DefaultHubDispatcher` always processes
> `ResolveClientResult` outside the invocation concurrency gate so caller round-trips complete
> cleanly without deadlocking.

```rust
use dxn_signalr_server::{
    EncodedArg, HubBuilder, HubDescriptor, ServerError, SingleClientProxyExt,
};

fn build_client_result_hub() -> Result<HubDescriptor, ServerError> {
    Ok(HubBuilder::new("ApprovalHub")
        .method("RequestApproval", |ctx, args, _streams| {
            Box::pin(async move {
                let amount: f64 = args
                    .first()
                    .ok_or_else(|| ServerError::InvalidArguments("missing amount".into()))?
                    .decode()?;
                let approved: bool = ctx
                    .clients
                    .caller()
                    .invoke("ConfirmPurchase", &[EncodedArg::from_serialize(&amount)?])
                    .await?;
                Ok(Some(EncodedArg::from(approved)))
            })
        })?
        .build())
}
```
