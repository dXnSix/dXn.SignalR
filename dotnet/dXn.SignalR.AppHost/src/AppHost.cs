using Aspire.Hosting.Dotnet;
using Microsoft.Extensions.Configuration;
using dXn.SignalR.AppHost;

// Compose the test-only graph used by every service-dependent dXn.SignalR test. Every endpoint is
// allocated dynamically by Aspire and handed to scenarios explicitly; nothing binds a fixed port.
IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);
string repositoryRoot = RepositoryLayout.FindRoot(builder.AppHostDirectory);

// An ephemeral CA and server certificate for the service's HTTPS endpoint, regenerated per run.
TestCertificateFiles certificates = TestCertificates.Generate(
  builder.Configuration["Tls:Directory"]
  ?? Path.Combine(repositoryRoot, "artifacts-temp", "tls", $"{DateTime.UtcNow:yyyyMMdd-HHmmss}-{Environment.ProcessId}"));

// The ASP.NET Core SignalR test service. Its launch profile is excluded so Aspire owns the ports.
IResourceBuilder<DotnetProjectResource> service = builder
  .AddDotnetProject(
    "signalr-test-service",
    Path.Combine(repositoryRoot, "dotnet", "dXn.SignalR.TestService", "dXn.SignalR.TestService.csproj"),
    options => options.ExcludeLaunchProfile = true)
  .WithHttpEndpoint(name: "http")
  .WithHttpsEndpoint(name: "https")
  // HTTP/2 only over plaintext (h2c with prior knowledge) and HTTP/1.1 only over TLS, for the
  // `http2` scenario; the service pins each one's protocols by its target port.
  .WithHttpEndpoint(name: "h2c")
  .WithHttpsEndpoint(name: "https-http1")
  .WithEnvironment("TestTls__CertificatePath", certificates.ServerCertificate)
  .WithEnvironment("TestTls__KeyPath", certificates.ServerKey)
  .WithEnvironment("TestTls__CaPath", certificates.CaCertificate)
  .WithEnvironment("TestTls__UntrustedCertificatePath", certificates.UntrustedServerCertificate)
  .WithEnvironment("TestTls__UntrustedKeyPath", certificates.UntrustedServerKey)
  .WithHttpHealthCheck("/health", endpointName: "http");
service
  .WithEnvironment("TestService__Http2OnlyPort", service.GetEndpoint("h2c").Property(EndpointProperty.TargetPort))
  .WithEnvironment("TestService__Http1OnlyPort", service.GetEndpoint("https-http1").Property(EndpointProperty.TargetPort));
// HTTP/3 (QUIC over UDP) for the `http3` scenario where the host has msquic. Aspire's endpoint
// proxy forwards TCP only, so Kestrel binds this endpoint's (dynamically allocated) port itself.
if(QuicSupport.IsSupported)
{
  service
    .WithHttpsEndpoint(name: "http3", isProxied: false)
    .WithEnvironment("TestService__Http3Port", service.GetEndpoint("http3").Property(EndpointProperty.TargetPort));
}

// The test-only HTTP CONNECT proxy of the `proxy` scenario: tunnels need the run's credentials
// (the test runner passes the password as a secret parameter), and `denied.invalid:80` is on its
// deny list.
IResourceBuilder<ParameterResource> proxyPassword = builder.AddParameter("test-proxy-password", secret: true);
  builder
    .AddDotnetProject(
      "test-proxy",
      Path.Combine(repositoryRoot, "dotnet", "dXn.SignalR.TestProxy", "dXn.SignalR.TestProxy.csproj"),
      options => options.ExcludeLaunchProfile = true)
    .WithHttpEndpoint(name: "http")
    .WithEnvironment("TestProxy__User", "dxn")
    .WithEnvironment("TestProxy__Password", proxyPassword)
    .WithEnvironment("TestProxy__Deny", "denied.invalid:80")
    // The run's test certificate for the TLS listener of `https://` proxies (proxy-https).
    .WithEnvironment("TestProxy__CertificatePath", certificates.ServerCertificate)
    .WithEnvironment("TestProxy__KeyPath", certificates.ServerKey)
    // Tunnels to the service's allocated ports go straight to the ports it listens on (which it
    // reports at /e2e/listening), past Aspire's own endpoint proxy, so the service sees this proxy's
    // tunnels as its peers.
    .WithEnvironment("TestProxy__Service", service.GetEndpoint("http"))
    .WithEnvironment("TestProxy__ServicePorts__http", service.GetEndpoint("http").Property(EndpointProperty.Port))
    .WithEnvironment("TestProxy__ServicePorts__https", service.GetEndpoint("https").Property(EndpointProperty.Port))
    .WithHttpHealthCheck("/health", endpointName: "http");

bool IsServerEnabled(string serverName, bool defaultValue)
{
  bool? configured = builder.Configuration.GetValue<bool?>($"Servers:{serverName}");
  if(configured is { } explicitValue)
  {
    return explicitValue;
  }

  string? env = Environment.GetEnvironmentVariable("DXN_SIGNALR_E2E_SERVERS");
  if(string.IsNullOrWhiteSpace(env))
  {
    return defaultValue;
  }

  string[] tokens = env.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
  return tokens.Any(token =>
    token.Equals("all", StringComparison.OrdinalIgnoreCase)
    || token.Equals(serverName, StringComparison.OrdinalIgnoreCase));
}

// Standalone Rust Tokio SignalR test server (`tests/rust-test-server`), activated when
// `Servers:Rust=true` or `DXN_SIGNALR_E2E_SERVERS` includes `rust`.
if(IsServerEnabled("rust", defaultValue: false))
{
  string rustServerTarget = Path.Combine(repositoryRoot, "artifacts-temp", "rust-test-server-target");
  string rustServerExecutable = Path.Combine(
    rustServerTarget,
    "debug",
    OperatingSystem.IsWindows() ? "dxn-signalr-rust-test-server.exe" : "dxn-signalr-rust-test-server");

  IResourceBuilder<ExecutableResource> rustServerBuild = builder.AddExecutable(
    "rust-signalr-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    "tests/rust-test-server/Cargo.toml",
    "--target-dir",
    rustServerTarget);

  builder
    .AddExecutable("rust-signalr-test-service", rustServerExecutable, repositoryRoot)
    .WithHttpEndpoint(name: "http", env: "PORT")
    .WithHttpsEndpoint(name: "https", env: "HTTPS_PORT")
    .WithEnvironment("TestTls__CertificatePath", certificates.ServerCertificate)
    .WithEnvironment("TestTls__KeyPath", certificates.ServerKey)
    .WithEnvironment("TestTls__CaPath", certificates.CaCertificate)
    .WithEnvironment("TestTls__UntrustedCertificatePath", certificates.UntrustedServerCertificate)
    .WithEnvironment("TestTls__UntrustedKeyPath", certificates.UntrustedServerKey)
    .WithHttpHealthCheck("/health", endpointName: "http")
    .WaitForCompletion(rustServerBuild);
}

// Cloudflare Workers & Durable Objects test fixture (`tests/cloudflare-fixture`) served locally by
// `wrangler dev`, activated when `Servers:Cloudflare=true` or `DXN_SIGNALR_E2E_SERVERS` includes
// `cloudflare`.
if(IsServerEnabled("cloudflare", defaultValue: false))
{
  string workerBuildVersion = WorkerBuildToolchain.ResolveVersion(repositoryRoot);
  string workerBuildRoot = WorkerBuildToolchain.ToolRoot(repositoryRoot, workerBuildVersion);
  string workerBuildExecutable = WorkerBuildToolchain.ExecutablePath(workerBuildRoot);
  IResourceBuilder<ExecutableResource> workerBuildCli = File.Exists(workerBuildExecutable)
    ? builder.AddExecutable("worker-build-cli", workerBuildExecutable, repositoryRoot, "--version")
    : builder.AddExecutable(
      "worker-build-cli",
      "cargo",
      repositoryRoot,
      WorkerBuildToolchain.InstallArguments(workerBuildVersion, workerBuildRoot));
  workerBuildCli.WithEnvironment("DXN_SIGNALR_WORKER_BUILD_VERSION", workerBuildVersion);

  string cfFixtureDir = Path.Combine(repositoryRoot, WorkerBuildToolchain.FixtureDirectory);
  string workerBuildBinDir = Path.Combine(workerBuildRoot, "bin");
  string existingPath = Environment.GetEnvironmentVariable("PATH") ?? string.Empty;
  string cfPath = string.IsNullOrEmpty(existingPath)
    ? workerBuildBinDir
    : $"{workerBuildBinDir}{Path.PathSeparator}{existingPath}";

  IResourceBuilder<ExecutableResource> cfFixtureBuild = builder
    .AddExecutable(
      "cf-fixture-build",
      workerBuildExecutable,
      cfFixtureDir,
      "--release")
    .WaitForCompletion(workerBuildCli);

  string wranglerPersistDir = Path.Combine(repositoryRoot, "artifacts-temp", "wrangler-state");
  IResourceBuilder<ExecutableResource> cfService = builder
    .AddExecutable(
      "cf-signalr-test-service",
      "node",
      cfFixtureDir)
    .WithEnvironment("PATH", cfPath)
    .WithHttpEndpoint(name: "http")
    .WithHttpHealthCheck("/health", endpointName: "http")
    .WaitForCompletion(cfFixtureBuild);

  EndpointReference cfHttpEndpoint = cfService.GetEndpoint("http");
  cfService.WithArgs(context =>
  {
    context.Args.Add(WorkerBuildToolchain.WranglerEntryPoint(repositoryRoot));
    context.Args.Add("dev");
    context.Args.Add("--config");
    context.Args.Add(Path.Combine(cfFixtureDir, "wrangler.toml"));
    context.Args.Add("--port");
    context.Args.Add(cfHttpEndpoint.Property(EndpointProperty.TargetPort));
    context.Args.Add("--ip");
    context.Args.Add("127.0.0.1");
    context.Args.Add("--local");
    context.Args.Add("--persist-to");
    context.Args.Add(wranglerPersistDir);
  });
}

// Native-only runs disable the browser fixture to skip the WASM build.
if(builder.Configuration.GetValue("Fixture:Enabled", true))
{
  // Provision the fixture's exact wasm-bindgen CLI under artifacts-temp/tools, reusing an existing
  // installation and never touching the machine-wide CLI.
  string bindgenVersion = WasmBindgenToolchain.ResolveFixtureVersion(repositoryRoot);
  string bindgenRoot = WasmBindgenToolchain.ToolRoot(repositoryRoot, bindgenVersion);
  string bindgenExecutable = WasmBindgenToolchain.ExecutablePath(bindgenRoot);
  IResourceBuilder<ExecutableResource> bindgenCli = File.Exists(bindgenExecutable)
    ? builder.AddExecutable("wasm-bindgen-cli", bindgenExecutable, repositoryRoot, "--version")
    : builder.AddExecutable(
      "wasm-bindgen-cli",
      "cargo",
      repositoryRoot,
      WasmBindgenToolchain.InstallArguments(bindgenVersion, bindgenRoot));
  bindgenCli.WithEnvironment("DXN_SIGNALR_WASM_BINDGEN_VERSION", bindgenVersion);

  string fixtureTarget = Path.Combine(repositoryRoot, "artifacts-temp", "wasm-fixture-target");
  string fixtureOutput = Path.Combine(repositoryRoot, "artifacts-temp", "wasm-fixture");
  IResourceBuilder<ExecutableResource> fixtureBuild = builder
    .AddExecutable(
      "wasm-fixture-build",
      "cargo",
      repositoryRoot,
      "build",
      "--manifest-path",
      WasmBindgenToolchain.FixtureManifest,
      "--target",
      "wasm32-unknown-unknown",
      "--target-dir",
      fixtureTarget)
    .WaitForCompletion(bindgenCli);

  IResourceBuilder<ExecutableResource> fixtureBindgen = builder
    .AddExecutable(
      "wasm-fixture-bindgen",
      bindgenExecutable,
      repositoryRoot,
      Path.Combine(fixtureTarget, "wasm32-unknown-unknown", "debug", "dxn_signalr_wasm_fixture.wasm"),
      "--target",
      "web",
      "--out-dir",
      fixtureOutput,
      "--out-name",
      "dxn_signalr_fixture")
    .WaitForCompletion(fixtureBuild);

  // Serve the generated fixture and the host pages from their own origin, distinct from the hub's.
  IResourceBuilder<DotnetProjectResource> fixtureHost = builder
    .AddDotnetProject(
      "fixture-host",
      Path.Combine(repositoryRoot, "dotnet", "dXn.SignalR.FixtureHost", "dXn.SignalR.FixtureHost.csproj"),
      options => options.ExcludeLaunchProfile = true)
    .WithHttpEndpoint(name: "http")
    .WithHttpHealthCheck("/health", endpointName: "http")
    .WithEnvironment("FixtureHost__FixtureDirectory", fixtureOutput)
    .WithEnvironment(
      "FixtureHost__HostPagesDirectory",
      Path.Combine(repositoryRoot, "tools-node", "wasm-host"))
    .WaitForCompletion(fixtureBindgen);

  // Opt-in threaded (atomics) fixture, served cross-origin isolated (COOP/COEP)
  // on the fixture host's `isolated` endpoint.
  if(builder.Configuration.GetValue("Fixture:Threads", false))
  {
    string threadsTarget = Path.Combine(repositoryRoot, "artifacts-temp", "wasm-fixture-threads-target");
    string threadsOutput = Path.Combine(repositoryRoot, "artifacts-temp", "wasm-fixture-threads");
    IResourceBuilder<ExecutableResource> threadsBuild = builder
      .AddExecutable(
        "wasm-fixture-threads-build",
        "cargo",
        repositoryRoot,
        ThreadedWasm.BuildArguments(WasmBindgenToolchain.FixtureManifest, threadsTarget))
      .WithEnvironment("RUSTFLAGS", ThreadedWasm.RustFlags)
      .WaitForCompletion(bindgenCli);
    IResourceBuilder<ExecutableResource> threadsBindgen = builder
      .AddExecutable(
        "wasm-fixture-threads-bindgen",
        bindgenExecutable,
        repositoryRoot,
        Path.Combine(threadsTarget, "wasm32-unknown-unknown", "debug", "dxn_signalr_wasm_fixture.wasm"),
        "--target",
        "web",
        "--out-dir",
        threadsOutput,
        "--out-name",
        "dxn_signalr_fixture")
      .WaitForCompletion(threadsBuild);
    fixtureHost
      .WithHttpEndpoint(name: "isolated")
      .WithEnvironment("FixtureHost__ThreadedDirectory", threadsOutput)
      .WithEnvironment(
        "FixtureHost__IsolatedPort",
        fixtureHost.GetEndpoint("isolated").Property(EndpointProperty.TargetPort))
      .WaitForCompletion(threadsBindgen);
  }
}

builder.Build().Run();
