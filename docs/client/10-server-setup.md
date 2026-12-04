# Server setup

The client talks to standard ASP.NET Core SignalR, as well as the Rust servers in this workspace
(`dxn-signalr-server-tokio` and `dxn-signalr-cloudflare`). This chapter lists what an ASP.NET Core
server needs for each client feature (snippets are `Program.cs` fragments for ASP.NET Core 8 or
later), followed by notes for connecting to Rust Tokio and Cloudflare Durable Objects servers.

## Minimal hub

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();

var app = builder.Build();
app.MapHub<ChatHub>("/chat");
app.Run();

public sealed class ChatHub : Hub
{
    public Task Send(string user, string text) =>
        Clients.All.SendAsync("ReceiveMessage", user, text);
}
```

The client connects with `SignalRClient::connect_with("host", "chat", ...)`.

## Transports

The client implements all three transports: WebSockets, Server-Sent Events and Long Polling. ASP.NET
Core enables all of them by default, and the client tries those the server offers in the server's
order, falling back to the next when one fails to start (see
[Transports](02-connecting.md#transports)). If you restrict the server's transports, keep at least
one that the client's `with_transports` set allows and that carries the hub protocol: Server-Sent
Events carry JSON only. Stateful reconnect needs WebSockets. With `skip_negotiation()`, the hub must
accept WebSocket-only connections:

```csharp
app.MapHub<ChatHub>("/chat", options =>
    options.Transports = HttpTransportType.WebSockets);
```

Reverse proxies and load balancers in front of the server must forward WebSocket upgrades for the
WebSockets transport.

## MessagePack

Install `Microsoft.AspNetCore.SignalR.Protocols.MessagePack` and add the protocol:

```csharp
builder.Services.AddSignalR().AddMessagePackProtocol();
```

Annotate shared DTOs with `[MessagePackObject]` and string `[Key("...")]` names that match the Rust
Serde names (see [Hub protocols](05-hub-protocols.md#messagepack)).

## Stateful reconnect

Enable it per hub (ASP.NET Core 8+), and optionally size the server's buffer:

```csharp
app.MapHub<ChatHub>("/chat", options => options.AllowStatefulReconnects = true);

builder.Services.AddSignalR(options =>
    options.StatefulReconnectBufferSize = 100_000);
```

Without `AllowStatefulReconnects`, a client configured with `with_stateful_reconnect` falls back to
ordinary reconnect.

## Authentication

Native clients send `Authorization` on negotiate and on every transport request: the WebSocket
upgrade, Long Polling and Server-Sent Events. Browsers send it on negotiate and on the Long Polling
and Server-Sent Events `fetch` requests, and pass Bearer tokens as the `access_token` query
parameter on the WebSocket and event-stream URLs. For JWT Bearer, read the query parameter for hub
requests:

```csharp
builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
    {
        options.Events = new JwtBearerEvents
        {
            OnMessageReceived = context =>
            {
                var token = context.Request.Query["access_token"];
                if (!string.IsNullOrEmpty(token) && context.HttpContext.Request.Path.StartsWithSegments("/chat"))
                {
                    context.Token = token;
                }
                return Task.CompletedTask;
            }
        };
    });
```

Basic authentication works for native clients, and for browser clients over Long Polling. Browser
clients cannot authenticate a WebSocket with Basic credentials on a standard server; give them
Bearer tokens.

## CORS

Browser pages on another origin need CORS for the negotiate request and, over Long Polling, for
the `GET` polls, `POST` sends and the closing `DELETE` (over Server-Sent Events, for the event
stream's `GET` and the `POST` sends):

```csharp
builder.Services.AddCors(cors => cors.AddDefaultPolicy(policy =>
    policy.WithOrigins("https://app.example.com")
          .AllowAnyHeader()
          .WithMethods("GET", "POST", "DELETE")
          .AllowCredentials()));

app.UseCors();
```

Native clients are not subject to CORS.

## Keep-alive and timeouts

The client's defaults match ASP.NET Core's: the server pings every 15 s (`KeepAliveInterval`) and
drops clients silent for 30 s (`ClientTimeoutInterval`); the client pings after 15 s of outbound
silence and drops the server after 30 s of inbound silence. When you change one side, keep the
other side's timeout at least twice its partner's ping interval:

```csharp
builder.Services.AddSignalR(options =>
{
    options.KeepAliveInterval = TimeSpan.FromSeconds(10);    // client: with_server_timeout >= 20 s
    options.ClientTimeoutInterval = TimeSpan.FromSeconds(60); // client: with_keep_alive_interval <= 30 s
});
```

## Message size

`MaximumReceiveMessageSize` (32 KB by default) limits messages from the client. Raise it for large
arguments:

```csharp
builder.Services.AddSignalR(options => options.MaximumReceiveMessageSize = 4 * 1024 * 1024);
```

## Client results

Hub code can wait for a value from one client (ASP.NET Core 7+). The client answers with
`InvocationContext::complete` (see [Client results](04-server-callbacks.md#client-results)):

```csharp
public async Task<bool> Checkout(string connectionId, decimal amount)
{
    return await Clients.Client(connectionId)
        .InvokeAsync<bool>("ConfirmPurchase", amount, CancellationToken.None);
}
```

Awaiting `InvokeAsync` inside a hub method requires `MaximumParallelInvocationsPerClient` greater
than 1; otherwise the waiting hub call blocks the connection that has to deliver the result.

## Detailed errors

By default the server hides exception messages from clients, so `invoke` errors say only that an
error occurred. During development, enable details:

```csharp
builder.Services.AddSignalR(options => options.EnableDetailedErrors = true);
```

## Azure SignalR Service

The client follows negotiate redirects with access tokens, which is how Azure SignalR Service
hands clients to the service endpoint. Use the default negotiation (not `skip_negotiation()`).

## Connecting to a Rust Tokio server (`dxn-signalr-server-tokio`)

`dxn-signalr-server-tokio` implements the same ASP.NET Core SignalR wire protocol, `/negotiate`
v0/v1 contract, all three transports (WebSockets over HTTP/1.1 Upgrade and HTTP/2 Extended CONNECT
RFC 8441, Server-Sent Events, Long Polling), JSON and MessagePack, Stateful Reconnect, and
`POST /refresh` authentication refresh. No client-side changes are needed when switching between an
ASP.NET Core hub and a `dxn-signalr-server-tokio` hub:

- Enable MessagePack on the server with the `messagepack` feature on `dxn-signalr-server` and
  `dxn-signalr-server-tokio`.
- Enable Stateful Reconnect by setting `transport_options.allow_stateful_reconnects = true` in
  `HttpConnectionDispatcherOptions`.
- Enable TLS (`https`/`wss`) with the `tls` feature (`axum::tls::build_tls_acceptor` and
  `serve_tls_connection`).

See the [Rust SignalR server guide](../server/README.md).

## Connecting to a Cloudflare Durable Objects server (`dxn-signalr-cloudflare`)

`dxn-signalr-cloudflare` hosts hubs on Cloudflare Workers and SQLite-backed Durable Objects using
the WebSocket Hibernation API:

- **WebSockets only:** `/negotiate` advertises only WebSockets (`Text` and `Binary` transfer
  formats) so Durable Objects can hibernate between frames. Do not force `LONG_POLLING` or
  `SERVER_SENT_EVENTS` in `with_transports(...)`.
- **Direct WebSockets:** `skip_negotiation()` with `Transports::WEB_SOCKETS` is supported.
- **Authentication:** `EdgeWorkerRouter` accepts `Authorization: Bearer <token>` headers and
  `?access_token=<token>` query parameters at the edge before waking any Durable Object.
- **Keep-alive:** JSON pings (`{"type":6}\x1e`) are auto-answered at the edge with zero DO wakeups;
  MessagePack pings (`[0x02, 0x91, 0x06]`) use a zero-allocation fast path.

See the [Cloudflare Workers & Durable Objects guide](../cloudflare/README.md).
