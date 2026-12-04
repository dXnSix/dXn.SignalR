# 02 — Macro-Free Stock Ticker (`HubBuilder`, `ServerStream`, `HubContext`, MessagePack)

A full-stack live market-ticker application built **without procedural macros** using `HubBuilder`,
cleanly separated into a **pure SignalR backend API** (`builder-stock-ticker-server`) and a
**Rust `dxn-signalr-client` interactive terminal** (`builder-stock-ticker-client`).

## What this example demonstrates

- **Pure SignalR backend (`builder-stock-ticker-server`):** Macro-free hub registration
  (`dxn-signalr-server` with `default-features = false`) serving `/hubs/ticker` over JSON &
  MessagePack, JSON service metadata at `GET /`, and `GET /health`.
- `HubBuilder::method` (`GetQuote`, `GetStats`, `TriggerMarketShock`) and `HubBuilder::stream_method`
  (`StreamQuotes`) returning `ServerStream`.
- Immediate server-side stream cancellation when the Rust client drops its `ManualStream` and sends
  `CancelInvocation`.
- `SerializedHubMessage` per-protocol serialization caching across simultaneous JSON and
  MessagePack clients.
- Out-of-band `HubContext` background Tokio task publishing `"MarketTick"` updates for `AAPL`,
  `MSFT`, `NVDA`, `BTC`, `DXN`, and `RUST`.
- **Client-hosted interactive UI (`builder-stock-ticker-client`):** Hosts its own Aspire HTTP UI
  (`CLIENT_PORT`) powered directly by Rust `dxn-signalr-client` + SSE (`/events`), letting you toggle
  between JSON and MessagePack, start/cancel `StreamQuotes`, and trigger `TriggerMarketShock` live
  (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/02-builder-stock-ticker
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the `builder-stock-ticker-client`
HTTP URL** to launch the Live Market Stock Ticker UI powered by `dxn-signalr-client`.

## Interactive Client UI Workflows

- **Live Price Cards & SVG Sparklines**: Watch `AAPL`, `MSFT`, `NVDA`, and `BTC` stream live from
  the `HubContext` background publisher through the Rust client and SSE.
- **JSON vs MessagePack Toggle**: Switch the live Rust `dxn-signalr-client` connection between
  **JSON** and **MessagePack** (`with_messagepack_protocol()`) and compare `GetStats` frame byte
  sizes (`JSON vs MsgPack`).
- **ServerStream Control**: Select a symbol, click **Start ServerStream** (`StreamQuotes`), and
  click **Cancel Stream** to drop the Rust `ManualStream`, send `CancelInvocation`, and watch
  `Canceled Streams` increment on the server.
- **Manual Market Shock**: Click **+5% Surge**, **-5% Flash Drop**, or **Apply Custom %**
  (`TriggerMarketShock`) to push an immediate shock across all JSON & MessagePack subscribers.
