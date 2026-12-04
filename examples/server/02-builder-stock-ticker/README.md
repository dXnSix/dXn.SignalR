# 02 — Macro-Free Stock Ticker (`HubBuilder`, `ServerStream`, `HubContext`, MessagePack)

A full-stack live market-ticker application built **without procedural macros** using `HubBuilder`,
serving a real-time interactive stock terminal at `GET /` alongside continuously running JSON and
MessagePack Rust `dxn-signalr-client` subscribers.

## What this example demonstrates

- Macro-free hub registration (`dxn-signalr-server` with `default-features = false`).
- `HubBuilder::method` (`GetQuote`, `GetStats`, `TriggerMarketShock`) and `HubBuilder::stream_method`
  (`StreamQuotes`) returning `ServerStream`.
- Immediate server-side stream cancellation when a client sends `CancelInvocation`.
- `SerializedHubMessage` per-protocol serialization caching across simultaneous JSON and
  MessagePack clients.
- Out-of-band `HubContext` background Tokio task publishing `"MarketTick"` updates for `AAPL`,
  `MSFT`, `NVDA`, `BTC`, `DXN`, and `RUST`.
- Both `builder-stock-ticker-server` and `builder-stock-ticker-client` stay **`Running`**
  continuously under `aspire run` (pass `--once` to the client binary for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/02-builder-stock-ticker
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the `builder-stock-ticker-server`
HTTP URL** to launch the Live Market Stock Ticker UI.

## Interactive Web UI Workflows

- **Live Price Cards & SVG Sparklines**: Watch `AAPL`, `MSFT`, `NVDA`, and `BTC` update live with
  color flashes, delta %, range, and SVG sparklines from the `HubContext` background publisher.
- **JSON vs MessagePack Toggle**: Switch between **JSON** and **MessagePack** in the header bar
  (using locally served `/vendor/signalr-protocol-msgpack.min.js`) and inspect `GetStats` frame
  byte sizes (`JSON vs MsgPack`).
- **ServerStream Control**: Select a symbol, click **Start ServerStream** (`StreamQuotes`), and
  click **Cancel Stream** to transmit `CancelInvocation` and watch `Canceled Streams` increment.
- **Manual Market Shock**: Click **+5% Surge**, **-5% Flash Drop**, or **Apply Custom %**
  (`TriggerMarketShock`) to shock any symbol across both browser and Rust subscribers.
