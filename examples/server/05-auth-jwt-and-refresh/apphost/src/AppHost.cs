IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string repositoryRoot = FindRepositoryRoot(builder.AppHostDirectory);
string exampleRoot = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, ".."));
string targetDir = Path.Combine(repositoryRoot, "artifacts-temp", "examples-target");
string exeSuffix = OperatingSystem.IsWindows() ? ".exe" : string.Empty;

string serverManifest = Path.Combine(exampleRoot, "server", "Cargo.toml");
string clientManifest = Path.Combine(exampleRoot, "client", "Cargo.toml");
string serverExecutable = Path.Combine(targetDir, "debug", $"auth-jwt-refresh-server{exeSuffix}");
string clientExecutable = Path.Combine(targetDir, "debug", $"auth-jwt-refresh-client{exeSuffix}");

IResourceBuilder<ExecutableResource> serverBuild = builder.AddExecutable(
  "auth-server-build",
  "cargo",
  repositoryRoot,
  "build",
  "--manifest-path",
  serverManifest,
  "--target-dir",
  targetDir);

IResourceBuilder<ExecutableResource> clientBuild = builder
  .AddExecutable(
    "auth-client-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    clientManifest,
    "--target-dir",
    targetDir)
  .WaitForCompletion(serverBuild);

IResourceBuilder<ExecutableResource> server = builder
  .AddExecutable("auth-jwt-refresh-server", serverExecutable, exampleRoot)
  .WithHttpEndpoint(name: "http", env: "PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(serverBuild);

builder
  .AddExecutable("auth-jwt-refresh-client", clientExecutable, exampleRoot)
  .WithHttpEndpoint(name: "http", env: "CLIENT_PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WithEnvironment("WEB_ROOT", Path.Combine(exampleRoot, "web"))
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
