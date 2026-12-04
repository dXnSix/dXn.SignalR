using System.Text.RegularExpressions;

namespace dXn.SignalR.AppHost;

/// <summary>
/// Resolves and locates the <c>worker-build</c> CLI required by the Cloudflare Workers &amp; Durable
/// Objects fixture under <c>artifacts-temp/tools</c>, mirroring <see cref="WasmBindgenToolchain"/>.
/// </summary>
public static partial class WorkerBuildToolchain
{
  /// <summary>The Cloudflare fixture directory relative to the repository root.</summary>
  public const string FixtureDirectory = "tests/cloudflare-fixture";

  /// <summary>The Cloudflare fixture manifest relative to the repository root.</summary>
  public const string FixtureManifest = "tests/cloudflare-fixture/Cargo.toml";

  /// <summary>The Cloudflare fixture Wrangler configuration relative to <c>tools-node</c>.</summary>
  public const string WranglerConfigFromToolsNode = "../tests/cloudflare-fixture/wrangler.toml";

  /// <summary>The default pinned <c>worker-build</c> CLI version matching <c>worker 0.9</c>.</summary>
  public const string DefaultVersion = "0.9.0";

  /// <summary>
  /// Resolves the <c>worker-build</c> version from <c>DXN_SIGNALR_WORKER_BUILD_VERSION</c>, an
  /// optional <c>[package.metadata.worker-build] version = "..."</c> entry in the fixture manifest,
  /// or <see cref="DefaultVersion"/>.
  /// </summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <returns>The resolved version.</returns>
  public static string ResolveVersion(string repositoryRoot)
  {
    string? overrideVersion = Environment.GetEnvironmentVariable("DXN_SIGNALR_WORKER_BUILD_VERSION");
    if(!string.IsNullOrWhiteSpace(overrideVersion))
    {
      return overrideVersion.Trim();
    }

    string manifestPath = Path.Combine(repositoryRoot, FixtureManifest);
    if(File.Exists(manifestPath))
    {
      string manifest = File.ReadAllText(manifestPath);
      Match match = WorkerBuildPin().Match(manifest);
      if(match.Success)
      {
        return match.Groups["version"].Value;
      }
    }

    return DefaultVersion;
  }

  /// <summary>Gets the per-version installation root for the <c>worker-build</c> CLI.</summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <param name="version">The CLI version.</param>
  /// <returns>The directory passed to <c>cargo install --root</c>.</returns>
  public static string ToolRoot(string repositoryRoot, string version) =>
    Path.Combine(repositoryRoot, "artifacts-temp", "tools", "worker-build", version);

  /// <summary>Gets the <c>worker-build</c> executable inside a per-version installation root.</summary>
  /// <param name="toolRoot">The installation root.</param>
  /// <returns>The executable path.</returns>
  public static string ExecutablePath(string toolRoot) =>
    Path.Combine(toolRoot, "bin", OperatingSystem.IsWindows() ? "worker-build.exe" : "worker-build");

  /// <summary>Builds the <c>cargo install</c> arguments that provision <c>worker-build</c>.</summary>
  /// <param name="version">The CLI version.</param>
  /// <param name="toolRoot">The installation root.</param>
  /// <returns>The arguments after <c>cargo</c>.</returns>
  public static string[] InstallArguments(string version, string toolRoot) =>
  [
    "install", "worker-build", "--version", version, "--locked", "--root", toolRoot
  ];

  /// <summary>Gets the repository-local Wrangler CLI JavaScript entry point invoked via <c>node</c>.</summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <returns>The Wrangler entry-point path.</returns>
  public static string WranglerEntryPoint(string repositoryRoot) =>
    Path.Combine(repositoryRoot, "tools-node", "node_modules", "wrangler", "bin", "wrangler.js");

  [GeneratedRegex("""worker-build\s*=\s*"=?(?<version>\d+\.\d+\.\d+)"(?m)""")]
  private static partial Regex WorkerBuildPin();
}
