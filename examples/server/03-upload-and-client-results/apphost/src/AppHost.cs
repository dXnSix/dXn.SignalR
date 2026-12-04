IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string repositoryRoot = FindRepositoryRoot(builder.AppHostDirectory);
string exampleRoot = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, ".."));
string targetDir = Path.Combine(repositoryRoot, "artifacts-temp", "examples-target");
string exeSuffix = OperatingSystem.IsWindows() ? ".exe" : string.Empty;

string serverManifest = Path.Combine(exampleRoot, "server", "Cargo.toml");
string clientManifest = Path.Combine(exampleRoot, "client", "Cargo.toml");
string serverExecutable = Path.Combine(targetDir, "debug", $"upload-and-client-results-server{exeSuffix}");
string clientExecutable = Path.Combine(targetDir, "debug", $"upload-and-client-results-client{exeSuffix}");
string webRoot = Path.Combine(exampleRoot, "web");
string toolsNodeDir = Path.Combine(repositoryRoot, "tools-node");
string signalrVendorDir = Path.Combine(toolsNodeDir, "node_modules");
string signalrBrowserJs = Path.Combine(
  signalrVendorDir,
  "@microsoft",
  "signalr",
  "dist",
  "browser",
  "signalr.min.js");

IResourceBuilder<ExecutableResource>? toolsNodeInstall = File.Exists(signalrBrowserJs)
  ? null
  : builder.AddExecutable(
    "tools-node-install",
    OperatingSystem.IsWindows() ? "pnpm.cmd" : "pnpm",
    repositoryRoot,
    "--dir",
    toolsNodeDir,
    "install",
    "--frozen-lockfile");

IResourceBuilder<ExecutableResource> serverBuild = builder.AddExecutable(
  "telemetry-server-build",
  "cargo",
  repositoryRoot,
  "build",
  "--manifest-path",
  serverManifest,
  "--target-dir",
  targetDir);

IResourceBuilder<ExecutableResource> clientBuild = builder
  .AddExecutable(
    "telemetry-client-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    clientManifest,
    "--target-dir",
    targetDir)
  .WaitForCompletion(serverBuild);

IResourceBuilder<ExecutableResource> server = builder
  .AddExecutable("upload-and-client-results-server", serverExecutable, exampleRoot)
  .WithEnvironment("WEB_ROOT", webRoot)
  .WithEnvironment("SIGNALR_VENDOR_DIR", signalrVendorDir)
  .WithHttpEndpoint(name: "http", env: "PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(serverBuild);

if(toolsNodeInstall is not null)
{
  server.WaitForCompletion(toolsNodeInstall);
}

builder
  .AddExecutable("upload-and-client-results-client", clientExecutable, exampleRoot)
  .WithEnvironment("SIGNALR_URL", server.GetEndpoint("http"))
  .WaitForCompletion(clientBuild)
  .WaitFor(server);

builder.Build().Run();

static string FindRepositoryRoot(string start)
{
  DirectoryInfo? directory = new(start);
  while(directory is not null)
  {
    if(File.Exists(Path.Combine(directory.FullName, "dXn.SignalR.slnx")))
    {
      return directory.FullName;
    }

    directory = directory.Parent;
  }

  throw new DirectoryNotFoundException($"Could not locate dXn.SignalR.slnx above {start}.");
}
