# 03 — Upload Streaming & Server-to-Client Results (`ClientStreamReceiver` & `invoke_core`)

A telemetry ingestion and worker-coordination server demonstrating client-to-server upload
streaming with race-free `dispatch_action_owned` registration and server-initiated RPC
(`SingleClientProxy::invoke_core`).

## What this example demonstrates

- Client-to-server upload streams (`ClientStreamReceiver`) with both pure stream methods
  (`IngestReadings`) and mixed positional arguments + stream (`UploadChunks`).
- Race-free upload stream registration via `HubDispatcher::dispatch_action_owned` so coalesced
  `StreamItem` frames never race ahead of the spawned hub task.
- Server-initiated client results via `SingleClientProxy::invoke_core` (`ConfirmBatch`) and
  out-of-band `HubContext::clients().client(id).invoke_core` (`HealthCheck`).
- Answering server RPC calls from `dxn-signalr-client` with `InvocationContext::complete`.

## Run with Aspire

```bash
cd examples/server/03-upload-and-client-results
aspire run
```
