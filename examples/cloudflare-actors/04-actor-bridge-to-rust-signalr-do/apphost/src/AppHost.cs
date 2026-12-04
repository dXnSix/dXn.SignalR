using System.Diagnostics;

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string exampleDir = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, ".."));
string repoRoot = FindRepositoryRoot(exampleDir);
string actorDir = Path.Combine(exampleDir, "actor");
string rustDoDir = Path.Combine(exampleDir, "rust-do");
string clientManifest = Path.Combine(exampleDir, "client", "Cargo.toml");
string examplesTargetDir = Path.Combine(repoRoot, "artifacts-temp", "examples-target");
string persistRoot = Path.Combine(repoRoot, "artifacts-temp", "wrangler-examples", "04-actor-bridge-to-rust-signalr-do");
string stagedWebDir = StageWebAssets(exampleDir, repoRoot, "04-actor-bridge-to-rust-signalr-do", includeMessagePack: true);

string bridgeToken = $"bridge-{Guid.NewGuid():N}";
string workerBuildVersion = Environment.GetEnvironmentVariable("DXN_SIGNALR_WORKER_BUILD_VERSION") ?? "0.9.0";
string workerBuildRoot = Path.Combine(repoRoot, "artifacts-temp", "tools", "worker-build", workerBuildVersion);
string workerBuildBinDir = Path.Combine(workerBuildRoot, "bin");
string workerBuildExe = Path.Combine(
  workerBuildBinDir,
  OperatingSystem.IsWindows() ? "worker-build.exe" : "worker-build");

IResourceBuilder<ExecutableResource> workerBuildCli = File.Exists(workerBuildExe)
  ? builder.AddExecutable("worker-build-cli", workerBuildExe, repoRoot, "--version")
  : builder.AddExecutable(
    "worker-build-cli",
    "cargo",
    repoRoot,
    "install",
    "worker-build",
    "--version",
    workerBuildVersion,
    "--locked",
    "--root",
    workerBuildRoot);

string cfTargetDir = Path.Combine(repoRoot, "artifacts-temp", "examples-cf-target");
IResourceBuilder<ExecutableResource> rustDoBuild = builder
  .AddExecutable("rust-do-build", workerBuildExe, rustDoDir, "--release")
  .WithEnvironment("CARGO_TARGET_DIR", cfTargetDir)
  .WaitForCompletion(workerBuildCli);

string pnpmCommand = OperatingSystem.IsWindows() ? "pnpm.cmd" : "pnpm";
IResourceBuilder<ExecutableResource> actorInstall = builder.AddExecutable(
  "actor-pnpm-install",
  pnpmCommand,
  actorDir,
  "install",
  "--prefer-offline",
  "--no-lockfile");

string existingPath = Environment.GetEnvironmentVariable("PATH") ?? string.Empty;
string rustDoPath = string.IsNullOrEmpty(existingPath)
  ? workerBuildBinDir
  : $"{workerBuildBinDir}{Path.PathSeparator}{existingPath}";

IResourceBuilder<ExecutableResource> rustSignalrDo = builder
  .AddExecutable("rust-signalr-do", "node", rustDoDir)
  .WithEnvironment("PATH", rustDoPath)
  .WithEnvironment("CARGO_TARGET_DIR", cfTargetDir)
  .WithHttpEndpoint(name: "http")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(rustDoBuild)
  .WaitForCompletion(actorInstall);

EndpointReference rustDoEndpoint = rustSignalrDo.GetEndpoint("http");
rustSignalrDo.WithArgs(context =>
{
  context.Args.Add(Path.Combine(actorDir, "node_modules", "wrangler", "bin", "wrangler.js"));
  context.Args.Add("dev");
  context.Args.Add("--config");
  context.Args.Add(Path.Combine(rustDoDir, "wrangler.toml"));
  context.Args.Add("--local");
  context.Args.Add("--ip");
  context.Args.Add("127.0.0.1");
  context.Args.Add("--port");
  context.Args.Add(rustDoEndpoint.Property(EndpointProperty.TargetPort));
  context.Args.Add("--var");
  context.Args.Add($"BRIDGE_TOKEN:{bridgeToken}");
  context.Args.Add("--persist-to");
  context.Args.Add(Path.Combine(persistRoot, "rust-do"));
});

IResourceBuilder<ExecutableResource> actorWorker = builder
  .AddExecutable("actor-order-workflow", "node", actorDir)
  .WithHttpEndpoint(name: "http")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(actorInstall)
  .WaitFor(rustSignalrDo);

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
  context.Args.Add("--var");
  context.Args.Add(ReferenceExpression.Create($"RUST_SIGNALR_URL:{rustDoEndpoint}"));
  context.Args.Add("--var");
  context.Args.Add($"BRIDGE_TOKEN:{bridgeToken}");
  context.Args.Add("--persist-to");
  context.Args.Add(Path.Combine(persistRoot, "actor"));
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
  OperatingSystem.IsWindows() ? "cf-actor-bridge-client.exe" : "cf-actor-bridge-client");

builder
  .AddExecutable("client-driver", clientBinary, exampleDir)
  .WithEnvironment("RUST_SIGNALR_URL", rustDoEndpoint)
  .WithEnvironment("ACTOR_URL", actorEndpoint)
  .WaitForCompletion(clientBuild)
  .WaitFor(rustSignalrDo)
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
