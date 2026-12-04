IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string exampleDir = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, ".."));
string repoRoot = FindRepositoryRoot(exampleDir);
string actorDir = Path.Combine(exampleDir, "actor");
string clientManifest = Path.Combine(exampleDir, "client", "Cargo.toml");
string examplesTargetDir = Path.Combine(repoRoot, "artifacts-temp", "examples-target");
string wranglerPersistDir = Path.Combine(repoRoot, "artifacts-temp", "wr", "a03");

string pnpmCommand = OperatingSystem.IsWindows() ? "pnpm.cmd" : "pnpm";
IResourceBuilder<ExecutableResource> actorInstall = builder.AddExecutable(
  "actor-pnpm-install",
  pnpmCommand,
  actorDir,
  "install",
  "--prefer-offline",
  "--no-lockfile");

IResourceBuilder<ExecutableResource> actorWorker = builder
  .AddExecutable("actor-multi-room-rpc", "node", actorDir)
  .WithHttpEndpoint(name: "http")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(actorInstall);

EndpointReference actorEndpoint = actorWorker.GetEndpoint("http");
actorWorker.WithArgs(context =>
{
  context.Args.Add(Path.Combine(actorDir, "node_modules", "wrangler", "bin", "wrangler.js"));
  context.Args.Add("dev");
  context.Args.Add("--config");
  context.Args.Add(Path.Combine(actorDir, "wrangler.toml"));
  context.Args.Add("--local");
  context.Args.Add("--ip");
  context.Args.Add("127.0.0.1");
  context.Args.Add("--port");
  context.Args.Add(actorEndpoint.Property(EndpointProperty.TargetPort));
  context.Args.Add("--persist-to");
  context.Args.Add(wranglerPersistDir);
});

IResourceBuilder<ExecutableResource> clientBuild = builder.AddExecutable(
  "client-build",
  "cargo",
  repoRoot,
  "build",
  "--manifest-path",
  clientManifest,
  "--target-dir",
  examplesTargetDir);

string clientBinary = Path.Combine(
  examplesTargetDir,
  "debug",
  OperatingSystem.IsWindows() ? "cf-actor-multi-room-client.exe" : "cf-actor-multi-room-client");

builder
  .AddExecutable("client-driver", clientBinary, exampleDir)
  .WithHttpEndpoint(name: "http", env: "CLIENT_PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WithEnvironment("WEB_ROOT", Path.Combine(exampleDir, "web"))
  .WithEnvironment("SIGNALR_URL", actorEndpoint)
  .WaitForCompletion(clientBuild)
  .WaitFor(actorWorker);

builder.Build().Run();

static string FindRepositoryRoot(string startDirectory)
{
  DirectoryInfo? current = new(startDirectory);
  while(current is not null)
  {
    if(File.Exists(Path.Combine(current.FullName, "Cargo.toml"))
       && Directory.Exists(Path.Combine(current.FullName, "crates")))
    {
      return current.FullName;
    }

    current = current.Parent;
  }

  throw new InvalidOperationException($"Unable to locate repository root from '{startDirectory}'.");
}
