using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using dXn.SignalR.E2E.Tests.Infrastructure;

namespace dXn.SignalR.E2E.Tests.Scenarios;

/// <summary>
/// Bidirectional server-interoperability E2E tests exercising the official .NET
/// <c>Microsoft.AspNetCore.SignalR.Client</c> and official <c>@microsoft/signalr</c> JS client
/// against the Rust Tokio server (<c>rust-signalr-test-service</c>) and Cloudflare Workers &amp;
/// Durable Objects fixture (<c>cf-signalr-test-service</c>).
/// </summary>
[Collection(AspireTestGroup.Name)]
public sealed class ServerInteropTests(AspireEnvironment environment)
{
  public static TheoryData<string, string> DotNetInteropCases()
  {
    TheoryData<string, string> rows = [];
    E2ESelection selection = E2ESelection.FromEnvironment();
    foreach(string server in selection.SelectedServers)
    {
      if(server is ScenarioCatalog.RustServer or ScenarioCatalog.CloudflareServer)
      {
        foreach(string protocol in selection.Protocols)
        {
          rows.Add(server, protocol);
        }
      }
    }

    if(rows.Count == 0)
    {
      // xUnit requires at least one theory row; default `dotnet`-only runs no-op immediately.
      rows.Add(ScenarioCatalog.DotnetServer, "skip");
    }

    return rows;
  }

  public static TheoryData<string> SelectedInteropServers()
  {
    TheoryData<string> rows = [];
    foreach(string server in E2ESelection.FromEnvironment().SelectedServers)
    {
      if(server is ScenarioCatalog.RustServer or ScenarioCatalog.CloudflareServer)
      {
        rows.Add(server);
      }
    }

    if(rows.Count == 0)
    {
      rows.Add(ScenarioCatalog.DotnetServer);
    }

    return rows;
  }

  static HubConnection BuildClient(
    Uri baseUrl,
    string hubPath,
    string protocol,
    HttpTransportType transports = HttpTransportType.WebSockets,
    bool skipNegotiation = false,
    bool statefulReconnect = false,
    Action<Microsoft.AspNetCore.Http.Connections.Client.HttpConnectionOptions>? configureHttp = null)
  {
    IHubConnectionBuilder builder = new HubConnectionBuilder()
      .WithUrl(new Uri(baseUrl, hubPath), options =>
      {
        options.Transports = transports;
        options.SkipNegotiation = skipNegotiation;
        configureHttp?.Invoke(options);
      });
    if(protocol == "messagepack")
    {
      builder.AddMessagePackProtocol();
    }

    if(statefulReconnect)
    {
      builder.WithStatefulReconnect();
    }

    return builder.Build();
  }

  [Theory]
  [Trait("Category", "E2E")]
  [Trait("Category", "ServerInterop")]
  [MemberData(nameof(DotNetInteropCases))]
  public async Task OfficialDotNetClientInteropAgainstServer(string server, string protocol)
  {
    if(server == ScenarioCatalog.DotnetServer)
    {
      return;
    }

    if(server == ScenarioCatalog.RustServer)
    {
      await RunDotNetClientAgainstRustTokioAsync(server, protocol);
    }
    else if(server == ScenarioCatalog.CloudflareServer)
    {
      await RunDotNetClientAgainstCloudflareAsync(server, protocol);
    }
  }

  async Task RunDotNetClientAgainstRustTokioAsync(string server, string protocol)
  {
    await environment.EnsureStartedAsync(requireFixture: false, requireRustServer: true);
    await environment.ResetServiceAsync(server);
    Uri baseUrl = environment.ServiceUrlFor(server);

    // 1. WebSockets: invoke, errors, groups, broadcast, streaming, client upload, client results.
    await using HubConnection primary = BuildClient(baseUrl, "/test", protocol, HttpTransportType.WebSockets);
    await using HubConnection peer = BuildClient(baseUrl, "/test", protocol, HttpTransportType.WebSockets);

    TaskCompletionSource<string> broadcastReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    TaskCompletionSource<(string Group, string Message)> groupReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    peer.On<string>("ReceiveBroadcast", message => broadcastReceived.TrySetResult(message));
    peer.On<string, string>("ReceiveGroupMessage", (group, message) => groupReceived.TrySetResult((group, message)));
    primary.On<int, int>("DoubleClientResult", value => value * 2);

    await primary.StartAsync();
    await peer.StartAsync();

    Assert.Equal("hello-dotnet", await primary.InvokeAsync<string>("Echo", "hello-dotnet"));
    Assert.Equal(42, await primary.InvokeAsync<int>("Add", 19, 23));

    HubException hubEx = await Assert.ThrowsAsync<HubException>(() => primary.InvokeAsync<int>("ThrowHubException", "custom-hub-error"));
    Assert.Contains("custom-hub-error", hubEx.Message, StringComparison.Ordinal);

    // Groups & BroadcastAll (typed #[hub_client] proxy on server).
    await peer.InvokeAsync("JoinGroup", "room-alpha");
    await primary.InvokeAsync("SendToGroup", "room-alpha", "hi-group");
    (string grp, string grpMsg) = await groupReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));
    Assert.Equal(("room-alpha", "hi-group"), (grp, grpMsg));

    await primary.InvokeAsync("BroadcastAll", "hi-everyone");
    Assert.Equal("hi-everyone", await broadcastReceived.Task.WaitAsync(TimeSpan.FromSeconds(10)));

    // Server-to-client streaming.
    List<int> streamed = [];
    await foreach(int item in primary.StreamAsync<int>("CounterStream", 5, 1))
    {
      streamed.Add(item);
    }

    Assert.Equal([1, 2, 3, 4, 5], streamed);

    // Client-to-server upload streaming.
    Channel<int> upload = Channel.CreateUnbounded<int>();
    Task<int> sumTask = primary.InvokeAsync<int>("SumStream", upload.Reader);
    await upload.Writer.WriteAsync(10);
    await upload.Writer.WriteAsync(20);
    await upload.Writer.WriteAsync(12);
    upload.Writer.Complete();
    Assert.Equal(42, await sumTask.WaitAsync(TimeSpan.FromSeconds(10)));

    // Server-to-client InvokeAsync (client result).
    await primary.SendAsync("RequestClientResult", "DoubleClientResult", 21);
    int? clientResult = null;
    DateTime deadline = DateTime.UtcNow.AddSeconds(10);
    while(DateTime.UtcNow < deadline && clientResult is null)
    {
      clientResult = await primary.InvokeAsync<int?>("ClientResult");
      if(clientResult is null)
      {
        await Task.Delay(50);
      }
    }

    Assert.Equal(42, clientResult);

    // 2. SkipNegotiation direct WebSocket.
    await using HubConnection direct = BuildClient(baseUrl, "/test-direct", protocol, HttpTransportType.WebSockets, skipNegotiation: true);
    await direct.StartAsync();
    Assert.Equal(99, await direct.InvokeAsync<int>("Add", 40, 59));

    // 3. Long Polling transport (JSON & MessagePack).
    await using HubConnection lp = BuildClient(baseUrl, "/test-longpolling", protocol, HttpTransportType.LongPolling);
    await lp.StartAsync();
    Assert.Equal(11, await lp.InvokeAsync<int>("Add", 5, 6));

    // 4. Server-Sent Events transport (JSON only).
    if(protocol == "json")
    {
      await using HubConnection sse = BuildClient(baseUrl, "/test-no-websockets", protocol, HttpTransportType.ServerSentEvents);
      await sse.StartAsync();
      Assert.Equal("sse-ok", await sse.InvokeAsync<string>("Echo", "sse-ok"));
    }

    // 5. Stateful Reconnect hub (`/test-stateful`).
    await using HubConnection stateful = BuildClient(baseUrl, "/test-stateful", protocol, HttpTransportType.WebSockets, statefulReconnect: true);
    await stateful.StartAsync();
    Assert.Equal("stateful-ok", await stateful.InvokeAsync<string>("Echo", "stateful-ok"));

    // 6. Auth (`/test-auth`) & `/refresh` endpoint.
    await using HubConnection auth = BuildClient(
      baseUrl,
      "/test-auth",
      protocol,
      HttpTransportType.WebSockets,
      configureHttp: opts => opts.AccessTokenProvider = () => Task.FromResult<string?>("e2e-token"));
    await auth.StartAsync();
    Assert.Equal("Bearer:e2e-bearer", await auth.InvokeAsync<string>("AuthenticatedIdentity"));

    // Verify `/test-auth/refresh` requires X-SignalR-Connection-Token header (not query).
    using HttpClient http = new() { Timeout = TimeSpan.FromSeconds(15) };
    http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "e2e-token");
    using HttpResponseMessage negResp = await http.PostAsync(new Uri(baseUrl, "/test-auth/negotiate?negotiateVersion=1"), null);
    negResp.EnsureSuccessStatusCode();
    using JsonDocument negJson = JsonDocument.Parse(await negResp.Content.ReadAsStringAsync());
    string token = negJson.RootElement.GetProperty("connectionToken").GetString()!;

    using HttpRequestMessage refreshReq = new(HttpMethod.Post, new Uri(baseUrl, "/test-auth/refresh"));
    refreshReq.Headers.Add("X-SignalR-Connection-Token", token);
    using HttpResponseMessage refreshResp = await http.SendAsync(refreshReq);
    Assert.Equal(HttpStatusCode.OK, refreshResp.StatusCode);
  }

  async Task RunDotNetClientAgainstCloudflareAsync(string server, string protocol)
  {
    await environment.EnsureStartedAsync(requireFixture: false, requireCloudflareServer: true);
    await environment.ResetServiceAsync(server);
    Uri baseUrl = environment.ServiceUrlFor(server);

    // 1. Verify internal DO dispatch route is blocked publicly (context.md §3.4).
    using HttpClient http = new() { Timeout = TimeSpan.FromSeconds(15) };
    using HttpResponseMessage internalResp = await http.PostAsync(new Uri(baseUrl, "/__dispatch"), null);
    Assert.True(
      internalResp.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.Forbidden,
      $"Expected 404 or 403 on public /__dispatch, got {internalResp.StatusCode}");

    // 2. WebSockets (negotiated + skipNegotiation): Echo, Add, ThrowHubException, Groups,
    // BroadcastAll, CounterStream, SumStream, Client Results.
    await using HubConnection primary = BuildClient(baseUrl, "/test", protocol, HttpTransportType.WebSockets);
    await using HubConnection peer = BuildClient(baseUrl, "/test", protocol, HttpTransportType.WebSockets);

    TaskCompletionSource<string> broadcastReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    TaskCompletionSource<(string Group, string Message)> groupReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    peer.On<string>("ReceiveBroadcast", message => broadcastReceived.TrySetResult(message));
    peer.On<string, string>("ReceiveGroupMessage", (group, message) => groupReceived.TrySetResult((group, message)));
    primary.On<int, int>("DoubleClientResult", value => value * 2);

    await primary.StartAsync();
    await peer.StartAsync();

    Assert.Equal("hello-cf", await primary.InvokeAsync<string>("Echo", "hello-cf"));
    Assert.Equal(30, await primary.InvokeAsync<int>("Add", 13, 17));

    HubException hubEx = await Assert.ThrowsAsync<HubException>(() => primary.InvokeAsync<int>("ThrowHubException", "cf-hub-error"));
    Assert.Contains("cf-hub-error", hubEx.Message, StringComparison.Ordinal);

    await peer.InvokeAsync("JoinGroup", "cf-room");
    await primary.InvokeAsync("SendToGroup", "cf-room", "hello-room");
    (string grp, string grpMsg) = await groupReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));
    Assert.Equal(("cf-room", "hello-room"), (grp, grpMsg));

    await primary.InvokeAsync("BroadcastAll", "hello-all-cf");
    Assert.Equal("hello-all-cf", await broadcastReceived.Task.WaitAsync(TimeSpan.FromSeconds(10)));

    List<int> streamed = [];
    await foreach(int item in primary.StreamAsync<int>("CounterStream", 4, 1))
    {
      streamed.Add(item);
    }

    Assert.Equal([1, 2, 3, 4], streamed);

    Channel<int> upload = Channel.CreateUnbounded<int>();
    Task<int> sumTask = primary.InvokeAsync<int>("SumStream", upload.Reader);
    await upload.Writer.WriteAsync(7);
    await upload.Writer.WriteAsync(8);
    await upload.Writer.WriteAsync(9);
    upload.Writer.Complete();
    Assert.Equal(24, await sumTask.WaitAsync(TimeSpan.FromSeconds(10)));

    // Direct WebSocket (skipNegotiation).
    await using HubConnection direct = BuildClient(baseUrl, "/test", protocol, HttpTransportType.WebSockets, skipNegotiation: true);
    await direct.StartAsync();
    Assert.Equal("direct-cf", await direct.InvokeAsync<string>("Echo", "direct-cf"));

    // 3. `/test-connected` OnConnected greeting.
    await using HubConnection connected = BuildClient(baseUrl, "/test-connected", protocol, HttpTransportType.WebSockets);
    TaskCompletionSource<string> greeting = new(TaskCreationOptions.RunContinuationsAsynchronously);
    connected.On<string>("connected", id => greeting.TrySetResult(id));
    await connected.StartAsync();
    Assert.False(string.IsNullOrWhiteSpace(await greeting.Task.WaitAsync(TimeSpan.FromSeconds(10))));

    // 4. `/test-auth` Bearer authentication.
    await using HubConnection auth = BuildClient(
      baseUrl,
      "/test-auth",
      protocol,
      HttpTransportType.WebSockets,
      configureHttp: opts => opts.AccessTokenProvider = () => Task.FromResult<string?>("e2e-token"));
    await auth.StartAsync();
    Assert.Equal("auth-ok", await auth.InvokeAsync<string>("Echo", "auth-ok"));

    // 5. Sharded Durable Object hubs + external CloudflareHubContext single-shard & multi-shard fan-out.
    await using HubConnection shardA = BuildClient(baseUrl, "/hubs/sharded/alpha", protocol, HttpTransportType.WebSockets);
    await using HubConnection shardB = BuildClient(baseUrl, "/hubs/sharded/beta", protocol, HttpTransportType.WebSockets);
    TaskCompletionSource<string> shardAMsg = new(TaskCreationOptions.RunContinuationsAsynchronously);
    TaskCompletionSource<string> shardBMsg = new(TaskCreationOptions.RunContinuationsAsynchronously);
    shardA.On<string>("ReceiveBroadcast", msg => shardAMsg.TrySetResult(msg));
    shardB.On<string>("ReceiveBroadcast", msg => shardBMsg.TrySetResult(msg));
    await shardA.StartAsync();
    await shardB.StartAsync();

    using HttpResponseMessage globalBroadcast = await http.PostAsJsonAsync(
      new Uri(baseUrl, "/e2e/hub-context/broadcast"),
      new
      {
        method = "ReceiveBroadcast",
        args = new object?[] { "global-fanout" },
        message = "global-fanout",
        shard = (string?)null
      });
    globalBroadcast.EnsureSuccessStatusCode();
    Assert.Equal("global-fanout", await shardAMsg.Task.WaitAsync(TimeSpan.FromSeconds(10)));
    Assert.Equal("global-fanout", await shardBMsg.Task.WaitAsync(TimeSpan.FromSeconds(10)));
  }

  [Theory]
  [Trait("Category", "E2E")]
  [Trait("Category", "ServerInterop")]
  [MemberData(nameof(SelectedInteropServers))]
  public async Task OfficialJavaScriptClientInteropAgainstServer(string server)
  {
    if(server == ScenarioCatalog.DotnetServer)
    {
      return;
    }

    await environment.EnsureStartedAsync(
      requireFixture: false,
      requireRustServer: server == ScenarioCatalog.RustServer,
      requireCloudflareServer: server == ScenarioCatalog.CloudflareServer);
    await environment.ResetServiceAsync(server);

    string toolsNode = Path.Combine(environment.RepositoryRoot, "tools-node");
    string vitestBin = Path.Combine(toolsNode, "node_modules", "vitest", "vitest.mjs");
    Assert.True(
      File.Exists(vitestBin),
      $"tools-node dependencies are not installed ({vitestBin} missing); run `pnpm --dir tools-node install --frozen-lockfile`.");

    ProcessCommand command = new(
      "node",
      [vitestBin, "run", "--config", Path.Combine(toolsNode, "vitest.interop.config.ts")],
      toolsNode)
    {
      Environment = new Dictionary<string, string>(StringComparer.Ordinal)
      {
        ["DXN_SIGNALR_E2E_SERVER"] = server,
        ["DXN_SIGNALR_E2E_SERVICE_URL"] = environment.ServiceUrlFor(server).GetLeftPart(UriPartial.Authority)
      }
    };

    ProcessResult result = await ProcessRunner.RunAsync(command, TimeSpan.FromSeconds(90));
    Assert.True(
      result.Succeeded,
      $"@microsoft/signalr JS interop failed against {server} (exit {result.ExitCode}):\n{Redaction.SafeTail(result.CombinedOutput)}");
  }
}
