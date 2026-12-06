---
title: Streaming and client results
description: Stream items to clients with ServerStream, consume client upload streams with ClientStreamReceiver, and invoke client methods returning values via SingleClientProxy.
group: Hubs
order: 40
---

`dxn-signalr-server` supports all three ASP.NET Core SignalR advanced invocation patterns over both JSON and MessagePack: server-to-client streaming, client-to-server upload streaming, and server-to-client calls returning a value (`InvokeAsync`).

## Server-to-client streaming (`ServerStream`)

Streaming hub methods handle `StreamInvocation` (message type `4`) and return a `ServerStream` (`Pin<Box<dyn Stream<Item = Result<EncodedArg, ServerError>> + Send>>` natively, `!Send` on `wasm32`). Each `Ok(EncodedArg)` emits a `StreamItem` (type `2`), followed by a `Completion` (type `3`); an `Err(err)` emits an error `Completion` and ends the stream. When a client sends `CancelInvocation` (type `5`), `DefaultHubDispatcher` triggers the stream's `CancellationToken` and drops the stream immediately.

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

With `#[hub]`, any public method returning `ServerStream` or `Result<ServerStream, ServerError>` is registered as a server streaming method automatically.

## Client-to-server upload streaming (`ClientStreamReceiver`)

Clients can attach one or more upload stream IDs (`streamIds`) to any unary or streaming hub invocation. The server manages bounded per-stream channels through `StreamTracker` (default capacity `HubOptions::stream_buffer_capacity = Some(10)`):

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

With `#[hub]`, accepting one or more `ClientStreamReceiver` parameters automatically sets the upload stream count.

:::tip Race-free stream registration
When a transport delivers an `Invocation` and its initial `StreamItem` frames in the same read batch, `HubDispatcher::dispatch_action_owned` registers every `stream_id` in `StreamTracker` synchronously before returning the spawned future, so coalesced items never race ahead of hub task startup.
:::

## Server-to-client client results (`SingleClientProxy`)

To ask a specific client for a return value (matching ASP.NET Core `ISingleClientProxy.InvokeAsync<T>`), obtain a `SingleClientProxy` from `ctx.clients.caller()` or `ctx.clients.client(connection_id)` (or via a `#[hub_client]` proxy) and call `invoke_core` or `SingleClientProxyExt::invoke::<T>`:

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

Internally, `ClientResultsManager` allocates a unique server invocation ID, binds a one-shot completion slot to the target connection, and resolves it when `ServerAction::ResolveClientResult` arrives (or fails it if the client disconnects, cancels, or returns an error).

:::info No self-deadlock on caller round-trips
`DefaultHubDispatcher` processes `ResolveClientResult` outside the per-connection invocation semaphore, so awaiting `ctx.clients.caller().invoke::<T>(...)` inside a hub method completes cleanly without deadlocking even with `maximum_parallel_invocations_per_client = 1`.
:::

Next: [Filters and authorization](./filters-and-authorization.md) or see [Example 03 — Upload streaming and client results](../examples/server-examples.md#03--upload-streaming--client-results-03-upload-and-client-results).
