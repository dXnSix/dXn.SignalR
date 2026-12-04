// Aspire AppHost for Example 06: SignalR Client Inside a Cloudflare Durable Object Bridge.
// Orchestrates:
// 1. Upstream native Rust Tokio SignalR server (`upstream-server/`) on a dynamic HTTP port.
// 2. Cloudflare Worker + SQLite Durable Object (`worker/`) with interactive frontend staged
//    into artifacts-temp/wrangler-assets/ connecting outbound as a SignalR client to upstream.
// 3. Always-running Rust client driver (`client/`) streaming live upstream quotes & monitoring
//    downstream bridged EdgeQuote fan-out.

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string exampleDir = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, ".."));
string repoRoot = FindRepositoryRoot(exampleDir);
string upstreamManifest = Path.Combine(exampleDir, "upstream-server", "Cargo.toml");
string workerDir = Path.Combine(exampleDir, "worker");
string webDir = Path.Combine(exampleDir, "web");
string clientManifest = Path.Combine(exampleDir, "client", "Cargo.toml");

// 1. Upstream Rust Tokio SignalR Server (`upstream-server/`).
string nativeTargetDir = Path.Combine(repoRoot, "artifacts-temp", "examples-target");
string upstreamBinary = Path.Combine(
  nativeTargetDir,
  "debug",
  OperatingSystem.IsWindows() ? "cf-do-06-upstream-server.exe" : "cf-do-06-upstream-server");

IResourceBuilder<ExecutableResource> upstreamBuild = builder.AddExecutable(
  "upstream-server-build",
  "cargo",
  repoRoot,
  "build",
  "--manifest-path",
  upstreamManifest,
  "--target-dir",
  nativeTargetDir);

IResourceBuilder<ExecutableResource> upstreamServer = builder
  .AddExecutable("upstream-signalr-server", upstreamBinary, exampleDir)
  .WithHttpEndpoint(name: "http", env: "PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(upstreamBuild);

EndpointReference upstreamHttp = upstreamServer.GetEndpoint("http");

// 2. Cloudflare Worker + Durable Object Bridge (`worker/`).
const string WorkerBuildVersion = "0.9.0";
string workerBuildRoot = Path.Combine(repoRoot, "artifacts-temp", "tools", "worker-build", WorkerBuildVersion);
string workerBuildBinDir = Path.Combine(workerBuildRoot, "bin");
string workerBuildExecutable = Path.Combine(
  workerBuildBinDir,
  OperatingSystem.IsWindows() ? "worker-build.exe" : "worker-build");

IResourceBuilder<ExecutableResource> workerBuildCli = File.Exists(workerBuildExecutable)
  ? builder.AddExecutable("worker-build-cli", workerBuildExecutable, repoRoot, "--version")
  : builder.AddExecutable(
    "worker-build-cli",
    "cargo",
    repoRoot,
    "install",
    "worker-build",
    "--version",
    WorkerBuildVersion,
    "--locked",
    "--root",
    workerBuildRoot);

string toolsNodeDir = Path.Combine(repoRoot, "tools-node");
string wranglerEntryPoint = Path.Combine(toolsNodeDir, "node_modules", "wrangler", "bin", "wrangler.js");
IResourceBuilder<ExecutableResource>? toolsNodeInstall = File.Exists(wranglerEntryPoint)
  ? null
  : builder.AddExecutable(
    "tools-node-install",
    OperatingSystem.IsWindows() ? "pnpm.cmd" : "pnpm",
    repoRoot,
    "--dir",
    toolsNodeDir,
    "install",
    "--frozen-lockfile");

string cfTargetDir = Path.Combine(repoRoot, "artifacts-temp", "examples-cf-target");
IResourceBuilder<ExecutableResource> workerBuild = builder
  .AddExecutable("worker-build", workerBuildExecutable, workerDir, "--release")
  .WithEnvironment("CARGO_TARGET_DIR", cfTargetDir)
  .WaitForCompletion(workerBuildCli);

string existingPath = Environment.GetEnvironmentVariable("PATH") ?? string.Empty;
string workerPath = string.IsNullOrEmpty(existingPath)
  ? workerBuildBinDir
  : $"{workerBuildBinDir}{Path.PathSeparator}{existingPath}";

string persistDir = Path.Combine(repoRoot, "artifacts-temp", "wr", "06");
string assetsStageDir = Path.Combine(repoRoot, "artifacts-temp", "wa", "06");
Directory.CreateDirectory(assetsStageDir);

IResourceBuilder<ExecutableResource> worker = builder
  .AddExecutable("cf-do-signalr-bridge", "node", workerDir)
  .WithEnvironment("PATH", workerPath)
  .WithEnvironment("CARGO_TARGET_DIR", cfTargetDir)
  .WithHttpEndpoint(name: "http")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(workerBuild)
  .WaitFor(upstreamServer);

if(toolsNodeInstall is not null)
{
  worker.WaitForCompletion(toolsNodeInstall);
}

builder.Eventing.Subscribe<BeforeResourceStartedEvent>(worker.Resource, (_, _) =>
{
  StageWebAssets(webDir, toolsNodeDir, assetsStageDir);
  return Task.CompletedTask;
});

EndpointReference workerHttp = worker.GetEndpoint("http");
worker.WithArgs(context =>
{
  context.Args.Add(wranglerEntryPoint);
  context.Args.Add("dev");
  context.Args.Add("--config");
  context.Args.Add(Path.Combine(workerDir, "wrangler.toml"));
  context.Args.Add("--assets");
  context.Args.Add(assetsStageDir);
  context.Args.Add("--local");
  context.Args.Add("--ip");
  context.Args.Add("127.0.0.1");
  context.Args.Add("--port");
  context.Args.Add(workerHttp.Property(EndpointProperty.TargetPort));
  context.Args.Add("--persist-to");
  context.Args.Add(persistDir);
  context.Args.Add("--var");
  context.Args.Add(ReferenceExpression.Create($"UPSTREAM_SIGNALR_URL:{upstreamHttp}"));
});

// 3. Companion Live Driver (`client/`).
string clientBinary = Path.Combine(
  nativeTargetDir,
  "debug",
  OperatingSystem.IsWindows() ? "cf-do-06-bridge-client.exe" : "cf-do-06-bridge-client");

IResourceBuilder<ExecutableResource> clientBuild = builder
  .AddExecutable(
    "client-build",
    "cargo",
    repoRoot,
    "build",
    "--manifest-path",
    clientManifest,
    "--target-dir",
    nativeTargetDir)
  .WaitForCompletion(upstreamBuild);

builder
  .AddExecutable("signalr-client-demo", clientBinary, exampleDir)
  .WithEnvironment("SIGNALR_URL", workerHttp)
  .WithEnvironment("UPSTREAM_SIGNALR_URL", upstreamHttp)
  .WaitForCompletion(clientBuild)
  .WaitFor(upstreamServer)
  .WaitFor(worker);

await builder.Build().RunAsync().ConfigureAwait(false);

static void StageWebAssets(string sourceWebDir, string toolsNodeDir, string destinationDir)
{
  Directory.CreateDirectory(destinationDir);
  foreach(string file in Directory.GetFiles(sourceWebDir))
  {
    File.Copy(file, Path.Combine(destinationDir, Path.GetFileName(file)), overwrite: true);
  }

  string vendorDir = Path.Combine(destinationDir, "vendor");
  Directory.CreateDirectory(vendorDir);

  string signalrJs = Path.Combine(toolsNodeDir, "node_modules", "@microsoft", "signalr", "dist", "browser", "signalr.min.js");
  string msgpackJs = Path.Combine(toolsNodeDir, "node_modules", "@microsoft", "signalr-protocol-msgpack", "dist", "browser", "signalr-protocol-msgpack.min.js");

  File.Copy(signalrJs, Path.Combine(vendorDir, "signalr.min.js"), overwrite: true);
  File.Copy(msgpackJs, Path.Combine(vendorDir, "signalr-protocol-msgpack.min.js"), overwrite: true);
}

static string FindRepositoryRoot(string startDirectory)
{
  DirectoryInfo? dir = new(startDirectory);
  while(dir is not null)
  {
    if(File.Exists(Path.Combine(dir.FullName, "Cargo.toml"))
       && Directory.Exists(Path.Combine(dir.FullName, "crates"))
       && Directory.Exists(Path.Combine(dir.FullName, "tools-node")))
    {
      return dir.FullName;
    }

    dir = dir.Parent;
  }

  throw new InvalidOperationException($"Could not locate dXn.SignalR repository root from '{startDirectory}'.");
}
