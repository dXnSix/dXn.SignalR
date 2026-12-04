using System.Diagnostics;
using System.Text.Json;

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

string exampleDirectory = Directory.GetParent(builder.AppHostDirectory)?.FullName
  ?? throw new DirectoryNotFoundException($"Could not resolve parent of {builder.AppHostDirectory}.");
string repositoryRoot = FindRepositoryRoot(builder.AppHostDirectory);
string sharedTargetDir = Path.Combine(repositoryRoot, "artifacts-temp", "examples-target");
string wasmTargetDir = Path.Combine(repositoryRoot, "artifacts-temp", "examples-wasm-target");
string wasmOutDir = Path.Combine(repositoryRoot, "artifacts-temp", "examples-wasm", "06-browser-wasm-dashboard");
string wwwDir = Path.Combine(exampleDirectory, "www");
string exeSuffix = OperatingSystem.IsWindows() ? ".exe" : string.Empty;

string serverManifest = Path.Combine(exampleDirectory, "server", "Cargo.toml");
string webHostManifest = Path.Combine(exampleDirectory, "web-host", "Cargo.toml");
string clientManifest = Path.Combine(exampleDirectory, "client", "Cargo.toml");
string serverExecutable = Path.Combine(sharedTargetDir, "debug", $"ex-client-06-server{exeSuffix}");
string webHostExecutable = Path.Combine(sharedTargetDir, "debug", $"ex-client-06-web-host{exeSuffix}");

// Provision or reuse the exact wasm-bindgen CLI matching client/Cargo.toml under artifacts-temp/tools.
string bindgenVersion = ResolveWasmBindgenVersion(repositoryRoot, clientManifest);
string bindgenRoot = Path.Combine(repositoryRoot, "artifacts-temp", "tools", "wasm-bindgen", bindgenVersion);
string bindgenExecutable = Path.Combine(
  bindgenRoot,
  "bin",
  OperatingSystem.IsWindows() ? "wasm-bindgen.exe" : "wasm-bindgen");

IResourceBuilder<ExecutableResource> bindgenCli = File.Exists(bindgenExecutable)
  ? builder.AddExecutable("wasm-bindgen-cli", bindgenExecutable, repositoryRoot, "--version")
  : builder.AddExecutable(
    "wasm-bindgen-cli",
    "cargo",
    repositoryRoot,
    "install",
    "wasm-bindgen-cli",
    "--version",
    bindgenVersion,
    "--locked",
    "--root",
    bindgenRoot);

IResourceBuilder<ExecutableResource> serverBuild = builder.AddExecutable(
  "dashboard-server-build",
  "cargo",
  repositoryRoot,
  "build",
  "--manifest-path",
  serverManifest,
  "--target-dir",
  sharedTargetDir);

IResourceBuilder<ExecutableResource> webHostBuild = builder
  .AddExecutable(
    "wasm-web-client-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    webHostManifest,
    "--target-dir",
    sharedTargetDir)
  .WaitForCompletion(serverBuild);

IResourceBuilder<ExecutableResource> wasmBuild = builder
  .AddExecutable(
    "dashboard-wasm-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    clientManifest,
    "--target",
    "wasm32-unknown-unknown",
    "--target-dir",
    wasmTargetDir)
  .WaitForCompletion(bindgenCli);

string compiledWasm = Path.Combine(
  wasmTargetDir,
  "wasm32-unknown-unknown",
  "debug",
  "ex_client_06_wasm.wasm");

IResourceBuilder<ExecutableResource> wasmBindgen = builder
  .AddExecutable(
    "dashboard-wasm-bindgen",
    bindgenExecutable,
    repositoryRoot,
    compiledWasm,
    "--target",
    "web",
    "--out-dir",
    wasmOutDir,
    "--out-name",
    "dashboard_client")
  .WaitForCompletion(wasmBuild);

// 1. Pure SignalR backend API (JSON + MessagePack hub at /dashboard with CORS).
IResourceBuilder<ExecutableResource> server = builder
  .AddExecutable("dashboard-server", serverExecutable, exampleDirectory)
  .WithHttpEndpoint(name: "http", env: "PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(serverBuild);

// 2. Clickable browser WASM client host serving www/*, /pkg/*, and /config.json pointing at dashboard-server.
builder
  .AddExecutable("wasm-web-client", webHostExecutable, exampleDirectory)
  .WithHttpEndpoint(name: "http", env: "CLIENT_PORT")
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WithEnvironment("WWW_DIR", wwwDir)
  .WithEnvironment("WASM_PKG_DIR", wasmOutDir)
  .WithEnvironment("SIGNALR_URL", server.GetEndpoint("http"))
  .WaitForCompletion(webHostBuild)
  .WaitForCompletion(wasmBindgen)
  .WaitFor(server);

builder.Build().Run();

static string ResolveWasmBindgenVersion(string repositoryRoot, string manifestPath)
{
  ProcessStartInfo startInfo = new("cargo")
  {
    WorkingDirectory = repositoryRoot,
    RedirectStandardOutput = true,
    RedirectStandardError = true,
    UseShellExecute = false,
    CreateNoWindow = true
  };
  startInfo.ArgumentList.Add("metadata");
  startInfo.ArgumentList.Add("--format-version");
  startInfo.ArgumentList.Add("1");
  startInfo.ArgumentList.Add("--manifest-path");
  startInfo.ArgumentList.Add(manifestPath);

  using Process process = Process.Start(startInfo)
    ?? throw new InvalidOperationException("Failed to start cargo metadata.");
  Task<string> stderrTask = process.StandardError.ReadToEndAsync();
  string stdout = process.StandardOutput.ReadToEnd();
  process.WaitForExit();
  if(process.ExitCode != 0)
  {
    throw new InvalidOperationException(
      $"cargo metadata for {manifestPath} failed with exit code {process.ExitCode}: {stderrTask.Result}");
  }

  using JsonDocument doc = JsonDocument.Parse(stdout);
  string[] versions = doc.RootElement
    .GetProperty("packages")
    .EnumerateArray()
    .Where(pkg => pkg.GetProperty("name").GetString() == "wasm-bindgen")
    .Select(pkg => pkg.GetProperty("version").GetString() ?? string.Empty)
    .Distinct(StringComparer.Ordinal)
    .ToArray();

  return versions.Length == 1 && versions[0].Length > 0
    ? versions[0]
    : throw new InvalidOperationException(
      $"Expected exactly one wasm-bindgen version in {manifestPath}, found: {string.Join(", ", versions)}");
}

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
