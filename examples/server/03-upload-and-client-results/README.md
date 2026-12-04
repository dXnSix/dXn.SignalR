# 03 — Upload Streaming & Server-to-Client Results (`ClientStreamReceiver` & `invoke_core`)

A full-stack telemetry ingestion and worker-coordination console demonstrating client-to-server
upload streaming with race-free `dispatch_action_owned` registration and server-initiated RPC
(`SingleClientProxy::invoke_core`), cleanly separated into a **pure SignalR backend API**
(`upload-and-client-results-server`) and a **Rust `dxn-signalr-client` interactive console**
(`upload-and-client-results-client`).

## What this example demonstrates

- **Pure SignalR backend (`upload-and-client-results-server`):** Hosts `/hubs/telemetry`, returns
  JSON service metadata at `GET /`, and serves `GET /health`.
- Client-to-server upload streams (`ClientStreamReceiver`) with both pure stream methods
  (`IngestReadings`) and mixed positional arguments + stream (`UploadChunks`).
- Race-free upload stream registration via `HubDispatcher::dispatch_action_owned` so coalesced
  `StreamItem` frames never race ahead of the spawned hub task.
- Server-initiated client results via `SingleClientProxy::invoke_core` (`ConfirmBatch`) and
  out-of-band `HubContext::clients().client(id).invoke_core` (`HealthCheck`).
- **Client-hosted interactive UI (`upload-and-client-results-client`):** Runs both an interactive
  Rust worker (`console-worker-rust`, which forwards `ConfirmBatch` prompts to the browser UI for
  live Approve/Reject before calling `ctx.complete(WorkerAck)`) and autonomous Rust worker
  `edge-worker-01`, hosting the console on its own Aspire HTTP URL (`CLIENT_PORT`) (pass `--once`
  for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/03-upload-and-client-results
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the
`upload-and-client-results-client` HTTP URL** to open the Upload Stream & Worker Approval Console
powered by `dxn-signalr-client`.

## Interactive Client UI Workflows

- **Telemetry Upload Stream (`IngestReadings`)**: Adjust Sensor ID, sample count, and cadence, then
  click **Stream Telemetry** to run a real Rust `dxn-signalr-client` upload stream (`args.stream(...)`)
  with live SSE progress and the returned `IngestReport`.
- **Chunked File Upload (`UploadChunks`)**: Edit the file name and chunk lines and click **Stream
  Chunks** to stream chunks from Rust and inspect the aggregated `UploadSummary` (bytes + checksum).
- **Server-to-Client RPC Console (`ConfirmBatch` / `HealthCheck`)**:
  - Select **`console-worker-rust`** and click **Request Approval (ConfirmBatch)** to receive a
    live server RPC on the Rust client, click **Approve Batch / Reject Batch** in the browser UI,
    and complete `ctx.complete(WorkerAck)` on the server.
  - Select **`edge-worker-01`** to trigger a live server RPC against the autonomous Rust edge worker!
