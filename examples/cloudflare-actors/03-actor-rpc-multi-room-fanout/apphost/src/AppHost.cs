using System.Diagnostics;

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string exampleDir = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, ".."));
string repoRoot = FindRepositoryRoot(exampleDir);
string actorDir = Path.Combine(exampleDir, "actor");
string clientManifest = Path.Combine(exampleDir, "client", "Cargo.toml");
string examplesTargetDir = Path.Combine(repoRoot, "artifacts-temp", "examples-target");
string wranglerPersistDir = Path.Combine(repoRoot, "artifacts-temp", "wrangler-examples", "03-actor-rpc-multi-room-fanout");
string stagedWebDir = StageWebAssets(exampleDir, repoRoot, "03-actor-rpc-multi-room-fanout", includeMessagePack: false);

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
  context.Args.Add("--assets");
  context.Args.Add(stagedWebDir);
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
  .WithEnvironment("SIGNALR_URL", actorEndpoint)
  .WaitForCompletion(clientBuild)
  .WaitFor(actorWorker);

builder.Build().Run();

static string StageWebAssets(string exampleDir, string repoRoot, string exampleName, bool includeMessagePack)
{
  string webSourceDir = Path.Combine(exampleDir, "web");
  if(!Directory.Exists(webSourceDir))
  {
    throw new DirectoryNotFoundException($"Web assets directory not found at '{webSourceDir}'.");
  }

  string toolsNodeDir = Path.Combine(repoRoot, "tools-node");
  string signalrJs = Path.Combine(
    toolsNodeDir,
    "node_modules",
    "@microsoft",
    "signalr",
    "dist",
    "browser",
    "signalr.min.js");
  string msgpackJs = Path.Combine(
    toolsNodeDir,
    "node_modules",
    "@microsoft",
    "signalr-protocol-msgpack",
    "dist",
    "browser",
    "signalr-protocol-msgpack.min.js");

  if(!File.Exists(signalrJs) || (includeMessagePack && !File.Exists(msgpackJs)))
  {
    EnsureToolsNodeInstalled(toolsNodeDir);
  }

  string stagedDir = Path.Combine(repoRoot, "artifacts-temp", "web-assets", exampleName);
  if(Directory.Exists(stagedDir))
  {
    Directory.Delete(stagedDir, recursive: true);
  }

  CopyDirectory(webSourceDir, stagedDir);

  string vendorDir = Path.Combine(stagedDir, "vendor");
  Directory.CreateDirectory(vendorDir);
  File.Copy(signalrJs, Path.Combine(vendorDir, "signalr.min.js"), overwrite: true);
  if(includeMessagePack)
  {
    File.Copy(msgpackJs, Path.Combine(vendorDir, "signalr-protocol-msgpack.min.js"), overwrite: true);
  }

  return stagedDir;
}

static void EnsureToolsNodeInstalled(string toolsNodeDir)
{
  ProcessStartInfo startInfo = OperatingSystem.IsWindows()
    ? new("cmd.exe")
    {
      WorkingDirectory = toolsNodeDir,
      UseShellExecute = false,
    }
    : new("pnpm")
    {
      WorkingDirectory = toolsNodeDir,
      UseShellExecute = false,
    };

  if(OperatingSystem.IsWindows())
  {
    startInfo.ArgumentList.Add("/c");
    startInfo.ArgumentList.Add("pnpm");
  }

  startInfo.ArgumentList.Add("install");
  startInfo.ArgumentList.Add("--prefer-offline");
  startInfo.ArgumentList.Add("--frozen-lockfile");

  using Process process = Process.Start(startInfo)
    ?? throw new InvalidOperationException($"Failed to launch pnpm in '{toolsNodeDir}'.");
  process.WaitForExit();
  if(process.ExitCode != 0)
  {
    throw new InvalidOperationException(
      $"'pnpm install' in '{toolsNodeDir}' failed with exit code {process.ExitCode}.");
  }
}

static void CopyDirectory(string sourceDir, string destDir)
{
  Directory.CreateDirectory(destDir);
  foreach(string file in Directory.EnumerateFiles(sourceDir))
  {
    File.Copy(file, Path.Combine(destDir, Path.GetFileName(file)), overwrite: true);
  }

  foreach(string subDir in Directory.EnumerateDirectories(sourceDir))
  {
    CopyDirectory(subDir, Path.Combine(destDir, Path.GetFileName(subDir)));
  }
}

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
