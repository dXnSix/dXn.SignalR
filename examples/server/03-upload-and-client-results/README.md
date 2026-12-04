# 03 — Upload Streaming & Server-to-Client Results (`ClientStreamReceiver` & `invoke_core`)

A full-stack telemetry ingestion and worker-coordination console demonstrating client-to-server
upload streaming with race-free `dispatch_action_owned` registration and server-initiated RPC
(`SingleClientProxy::invoke_core`), serving an interactive browser console at `GET /`.

## What this example demonstrates

- Client-to-server upload streams (`ClientStreamReceiver`) with both pure stream methods
  (`IngestReadings`) and mixed positional arguments + stream (`UploadChunks`).
- Race-free upload stream registration via `HubDispatcher::dispatch_action_owned` so coalesced
  `StreamItem` frames never race ahead of the spawned hub task.
- Server-initiated client results via `SingleClientProxy::invoke_core` (`ConfirmBatch`) and
  out-of-band `HubContext::clients().client(id).invoke_core` (`HealthCheck`).
- Always-running Rust worker **`edge-worker-01`** that stays **`Running`** continuously under
  `aspire run` to answer browser-triggered `ConfirmBatch`/`HealthCheck` RPCs and stream periodic
  telemetry batches (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/03-upload-and-client-results
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the
`upload-and-client-results-server` HTTP URL** to open the Upload Stream & Worker Approval Console.

## Interactive Web UI Workflows

- **Telemetry Upload Stream (`IngestReadings`)**: Adjust Sensor ID, sample count, and cadence, then
  click **Stream Telemetry** to stream items via `signalR.Subject` with a live progress bar,
  samples/sec throughput readout, and returned `IngestReport`.
- **Chunked File Upload (`UploadChunks`)**: Edit the file name and chunk lines and click **Stream
  Chunks** to view chunk progress and the aggregated `UploadSummary` (bytes + checksum).
- **Server-to-Client RPC Console (`ConfirmBatch` / `HealthCheck`)**:
  - Select **Browser (This Tab)** and click **Request Approval (ConfirmBatch)** to open the live
    interactive **Approve Batch / Reject Batch** banner and return a `WorkerAck` to the server.
  - Select **`edge-worker-01 — Rust Companion Worker`** to trigger a live server RPC directly
    against the always-running Rust client and display its `WorkerAck` / `WorkerHealth` response!
