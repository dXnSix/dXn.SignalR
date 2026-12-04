IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string exampleDirectory = Directory.GetParent(builder.AppHostDirectory)?.FullName
  ?? throw new DirectoryNotFoundException($"Could not resolve parent of {builder.AppHostDirectory}.");
string repositoryRoot = FindRepositoryRoot(builder.AppHostDirectory);
string sharedTargetDir = Path.Combine(repositoryRoot, "artifacts-temp", "examples-target");
string toolsNodeDir = Path.Combine(repositoryRoot, "tools-node");
string vendorDir = Path.Combine(toolsNodeDir, "node_modules");
string signalrVendorFile = Path.Combine(vendorDir, "@microsoft", "signalr", "dist", "browser", "signalr.min.js");
string msgpackVendorFile = Path.Combine(vendorDir, "@microsoft", "signalr-protocol-msgpack", "dist", "browser", "signalr-protocol-msgpack.min.js");
string webRoot = Path.Combine(exampleDirectory, "web");
string exeSuffix = OperatingSystem.IsWindows() ? ".exe" : string.Empty;

string serverManifest = Path.Combine(exampleDirectory, "server", "Cargo.toml");
string clientManifest = Path.Combine(exampleDirectory, "client", "Cargo.toml");
string serverExecutable = Path.Combine(sharedTargetDir, "debug", $"ex-client-02-server{exeSuffix}");
string clientExecutable = Path.Combine(sharedTargetDir, "debug", $"ex-client-02-client{exeSuffix}");

IResourceBuilder<ExecutableResource>? toolsNodeInstall = null;
if(!File.Exists(signalrVendorFile) || !File.Exists(msgpackVendorFile))
{
  string pnpmCommand = OperatingSystem.IsWindows() ? "pnpm.cmd" : "pnpm";
  toolsNodeInstall = builder.AddExecutable(
    "tools-node-install",
    pnpmCommand,
    toolsNodeDir,
    "install",
    "--frozen-lockfile");
}

IResourceBuilder<ExecutableResource> serverBuild = builder.AddExecutable(
  "telemetry-server-build",
  "cargo",
  repositoryRoot,
  "build",
  "--manifest-path",
  serverManifest,
  "--target-dir",
  sharedTargetDir);

IResourceBuilder<ExecutableResource> clientBuild = builder
  .AddExecutable(
    "telemetry-client-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    clientManifest,
    "--target-dir",
    sharedTargetDir)
  .WaitForCompletion(serverBuild);

IResourceBuilder<ExecutableResource> server = builder
  .AddExecutable("telemetry-server", serverExecutable, exampleDirectory)
  .WithHttpEndpoint(name: "http", env: "PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WithEnvironment("WEB_ROOT", webRoot)
  .WithEnvironment("SIGNALR_VENDOR_DIR", vendorDir)
  .WaitForCompletion(serverBuild);

if(toolsNodeInstall is not null)
{
  server.WaitForCompletion(toolsNodeInstall);
}

builder
  .AddExecutable("telemetry-client", clientExecutable, exampleDirectory)
  .WithEnvironment("SIGNALR_URL", server.GetEndpoint("http"))
  .WaitForCompletion(clientBuild)
  .WaitFor(server);

builder.Build().Run();

static string FindRepositoryRoot(string startDirectory)
{
  DirectoryInfo? current = new(startDirectory);
  while(current is not null)
  {
    if(File.Exists(Path.Combine(current.FullName, "dXn.SignalR.slnx")))
    {
      return current.FullName;
    }

    current = current.Parent;
  }

  throw new DirectoryNotFoundException($"Could not locate dXn.SignalR.slnx above {startDirectory}.");
}
