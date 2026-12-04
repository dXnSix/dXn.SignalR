using System.Text.Json;
using System.Text.RegularExpressions;
using dXn.SignalR.E2E.Tests.Infrastructure;

namespace dXn.SignalR.E2E.Tests.Scenarios;

/// <summary>The result of running one cell.</summary>
/// <param name="Command">The executed command.</param>
/// <param name="Result">The process result.</param>
/// <param name="Passed">Whether exactly one scenario executed and passed within the bound.</param>
/// <param name="Failure">A failure description when <paramref name="Passed"/> is false.</param>
public sealed record CellOutcome(ProcessCommand Command, ProcessResult Result, bool Passed, string Failure);

/// <summary>Executes cells of one target kind.</summary>
public interface ICellRunner
{
  /// <summary>Runs one cell.</summary>
  /// <param name="cell">The cell.</param>
  /// <param name="environment">The running AppHost.</param>
  /// <param name="cancellationToken">Cancels the run.</param>
  /// <returns>The outcome.</returns>
  Task<CellOutcome> RunAsync(E2ECell cell, AspireEnvironment environment, CancellationToken cancellationToken);
}

/// <summary>Shared cell bounds, environment and verdicts.</summary>
public static partial class CellExecution
{
  /// <summary>
  /// The cargo features of the host and iOS <c>e2e</c> binaries: the default TLS stack
  /// (platform verifier with the <c>ring</c> provider, as consumers get it) plus MessagePack.
  /// <c>--all-features</c> would select <c>aws-lc-rs</c> and leave the default provider without
  /// a real handshake.
  /// </summary>
  public static readonly string[] E2EFeatures = ["--features", "messagepack,proxy-pac,http3"];

  /// <summary>The hard bound for one cell's process (soak scenarios: see <see cref="Scenario.Bound"/>).</summary>
  public static readonly TimeSpan CellTimeout = TimeSpan.FromSeconds(60);

  /// <summary>The transport a cell's scenario must use (<c>websockets</c>, <c>long-polling</c>, <c>server-sent-events</c>).</summary>
  public const string TransportVariable = "DXN_SIGNALR_TRANSPORT";

  /// <summary>The variable that sets how long soak scenarios run, in seconds.</summary>
  public const string SoakSecondsVariable = "DXN_SIGNALR_SOAK_SECONDS";

  /// <summary>How long soak scenarios run: <c>DXN_SIGNALR_SOAK_SECONDS</c>, 120 seconds by default.</summary>
  public static TimeSpan SoakDuration =>
    int.TryParse(Environment.GetEnvironmentVariable(SoakSecondsVariable), out int seconds) && seconds > 0
      ? TimeSpan.FromSeconds(seconds)
      : TimeSpan.FromSeconds(120);

  /// <summary>
  /// The libtest arguments of a Rust cell: one exact test, uncaptured output, so a cell killed at
  /// its bound still leaves its client log in the diagnostics.
  /// </summary>
  /// <param name="test">The exact <c>module::protocol</c> test name.</param>
  /// <returns>The arguments.</returns>
  public static string[] LibtestArguments(string test) => [test, "--exact", "--test-threads=1", "--nocapture"];

  /// <summary>Builds the <c>DXN_SIGNALR_E2E_*</c> variables every scenario reads.</summary>
  /// <param name="environment">The running AppHost.</param>
  /// <param name="cell">The cell.</param>
  /// <returns>The variables.</returns>
  public static Dictionary<string, string> ScenarioVariables(AspireEnvironment environment, E2ECell cell)
  {
    Dictionary<string, string> variables = CellVariables(cell);
    variables["DXN_SIGNALR_E2E_SERVER"] = cell.Server;
    variables["DXN_SIGNALR_E2E_SERVICE_URL"] = Origin(environment.ServiceUrlFor(cell.Server));
    variables["DXN_SIGNALR_E2E_TLS_URL"] = Origin(environment.TlsServiceUrlFor(cell.Server));
    variables["DXN_SIGNALR_E2E_H2C_URL"] = Origin(environment.H2cServiceUrl);
    variables["DXN_SIGNALR_E2E_HTTP1_TLS_URL"] = Origin(environment.Http1TlsServiceUrl);
    if(environment.Http3ServiceUrl is { } http3)
    {
      variables["DXN_SIGNALR_E2E_HTTP3_URL"] = Origin(http3);
    }
    variables["DXN_SIGNALR_E2E_TLS_CA_PEM_BASE64"] =
      Convert.ToBase64String(System.Text.Encoding.ASCII.GetBytes(environment.TlsCaPem));
    variables["DXN_SIGNALR_E2E_UNTRUSTED_TLS_URL"] = Origin(environment.UntrustedTlsUrlFor(cell.Server));
    variables["DXN_SIGNALR_E2E_CLIENT_CERT_PEM_BASE64"] =
      Convert.ToBase64String(System.Text.Encoding.ASCII.GetBytes(environment.ClientCertificatePem));
    variables["DXN_SIGNALR_E2E_CLIENT_KEY_PEM_BASE64"] =
      Convert.ToBase64String(System.Text.Encoding.ASCII.GetBytes(environment.ClientKeyPem));
    variables["DXN_SIGNALR_E2E_PROXY_URL"] = Origin(environment.ProxyUrl);
    variables["DXN_SIGNALR_E2E_PROXY_CREDENTIALS"] = $"{AspireEnvironment.ProxyUser}:{environment.ProxyPassword}";
    if(environment.FixtureEnabled)
    {
      variables["DXN_SIGNALR_E2E_FIXTURE_URL"] = Origin(environment.FixtureUrl);
    }

    if(environment.ThreadsEnabled)
    {
      variables["DXN_SIGNALR_E2E_ISOLATED_URL"] = Origin(environment.IsolatedFixtureUrl);
    }

    return variables;
  }

  /// <summary>
  /// The variables of a cell that do not depend on the running AppHost: the protocol, the soak
  /// duration and the scenario's <c>RUST_LOG</c> filter.
  /// </summary>
  /// <param name="cell">The cell.</param>
  /// <returns>The variables.</returns>
  public static Dictionary<string, string> CellVariables(E2ECell cell) => new(StringComparer.Ordinal)
  {
    ["DXN_SIGNALR_E2E_PROTOCOL"] = cell.Protocol,
    [TransportVariable] = cell.Transport,
    [SoakSecondsVariable] = $"{SoakDuration.TotalSeconds:0}",
    // Rust cells log the client's lifecycle (diagnostics keep a bounded, redacted tail).
    ["RUST_LOG"] = cell.Scenario.LogFilter
  };

  /// <summary>Judges a libtest run that must have executed exactly one passing test.</summary>
  /// <param name="command">The command.</param>
  /// <param name="result">The result.</param>
  /// <returns>The outcome.</returns>
  public static CellOutcome JudgeLibtest(ProcessCommand command, ProcessResult result) =>
    Judge(command, result, LibtestOnePassed().IsMatch(result.StandardOutput), "libtest did not report exactly one passed test");

  /// <summary>
  /// Judges a libtest run whose launcher may outlive the test: <c>xcrun simctl spawn</c> sometimes
  /// does not return after the simulator process finished. A run that timed out after libtest
  /// already reported exactly one passed test passes, with a note in
  /// its output; a scenario that did not finish within the bound still fails.
  /// </summary>
  /// <param name="command">The command.</param>
  /// <param name="result">The result.</param>
  /// <returns>The outcome.</returns>
  public static CellOutcome JudgeLibtestAllowingLauncherHang(ProcessCommand command, ProcessResult result)
  {
    if(result.TimedOut && LibtestOnePassed().IsMatch(result.StandardOutput))
    {
      ProcessResult finished = result with
      {
        StandardError = result.StandardError
                        + "\nnote: the scenario passed, but the launcher did not exit within the cell bound and was stopped"
      };
      return new CellOutcome(command, finished, true, string.Empty);
    }

    return JudgeLibtest(command, result);
  }

  /// <summary>Judges a Playwright run that must have executed exactly one passing test.</summary>
  /// <param name="command">The command.</param>
  /// <param name="result">The result.</param>
  /// <returns>The outcome.</returns>
  public static CellOutcome JudgePlaywright(ProcessCommand command, ProcessResult result) =>
    Judge(
      command,
      result,
      PlaywrightOnePassed().IsMatch(result.StandardOutput)
      && !PlaywrightOtherOutcome().IsMatch(result.StandardOutput),
      "Playwright did not report exactly one passed test");

  static CellOutcome Judge(ProcessCommand command, ProcessResult result, bool exactlyOnePassed, string summaryFailure)
  {
    if(result.TimedOut)
    {
      return new CellOutcome(command, result, false, "exceeded its cell bound");
    }

    if(result.ExitCode != 0)
    {
      return new CellOutcome(command, result, false, $"failed with exit code {result.ExitCode}");
    }

    return exactlyOnePassed
      ? new CellOutcome(command, result, true, string.Empty)
      : new CellOutcome(command, result, false, summaryFailure);
  }

  static string Origin(Uri uri) => uri.GetLeftPart(UriPartial.Authority);

  [GeneratedRegex(@"(?m)^test result: ok\. 1 passed; 0 failed;")]
  private static partial Regex LibtestOnePassed();

  [GeneratedRegex(@"(?m)^\s*1 passed\b")]
  private static partial Regex PlaywrightOnePassed();

  [GeneratedRegex(@"(?m)^\s*\d+ (failed|flaky|skipped|did not run|interrupted)\b")]
  private static partial Regex PlaywrightOtherOutcome();
}

/// <summary>Builds the Rust <c>e2e</c> test binary once per run.</summary>
public static class NativeE2EBinary
{
  static readonly SemaphoreSlim _gate = new(1, 1);
  static string? _executable;

  /// <summary>Builds (once) and returns the host <c>e2e</c> test executable.</summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <param name="cancellationToken">Cancels the build.</param>
  /// <returns>The executable path.</returns>
  public static async Task<string> BuildAsync(string repositoryRoot, CancellationToken cancellationToken)
  {
    await _gate.WaitAsync(cancellationToken);
    try
    {
      if(_executable is not null && File.Exists(_executable))
      {
        return _executable;
      }

      ProcessCommand build = BuildCommand(repositoryRoot, TlsProvider.Current);
      ProcessResult result = await ProcessRunner.RunAsync(build, TimeSpan.FromMinutes(20), cancellationToken);
      if(!result.Succeeded)
      {
        throw BuildFailure(build, result);
      }

      _executable = ParseExecutable(result.StandardOutput);
      return _executable;
    }
    finally
    {
      _gate.Release();
    }
  }

  /// <summary>
  /// The cargo command that builds the host <c>e2e</c> binary with <paramref name="provider"/>'s
  /// features, into that provider's target directory.
  /// </summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <param name="provider">The TLS provider (<see cref="TlsProvider"/>).</param>
  /// <returns>The command.</returns>
  public static ProcessCommand BuildCommand(string repositoryRoot, string provider) =>
    new(
      "cargo",
      ["test", "-p", "dxn-signalr-client", "--test", "e2e", .. TlsProvider.HostFeatures(provider), "--no-run", "--message-format=json"],
      repositoryRoot)
    {
      Environment = TlsProvider.TargetEnvironment(repositoryRoot, "target", provider)
    };

  /// <summary>
  /// The error of a failed <c>e2e</c> build: an environment error naming the prerequisites when a
  /// toolchain is missing (<see cref="TlsProvider.MissingToolchain"/>), else the compiler errors.
  /// </summary>
  /// <param name="build">The build command.</param>
  /// <param name="result">Its result.</param>
  /// <returns>The exception to throw.</returns>
  public static InvalidOperationException BuildFailure(ProcessCommand build, ProcessResult result)
  {
    string output = Redaction.SafeTail(CompilerErrors(result.StandardOutput) + result.StandardError);
    string failure = $"{build.Display} failed with exit code {result.ExitCode}:\n{output}";
    return new InvalidOperationException(
      TlsProvider.MissingToolchain(result.CombinedOutput) is string environment
        ? $"{environment}\n{failure}"
        : failure);
  }

  /// <summary>
  /// Extracts the rendered compiler errors from <c>cargo --message-format=json</c> output, which
  /// carries them on standard output instead of standard error.
  /// </summary>
  /// <param name="messages">The JSON lines.</param>
  /// <returns>The rendered errors, one per line block.</returns>
  public static string CompilerErrors(string messages)
  {
    System.Text.StringBuilder errors = new();
    foreach(string line in messages.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
    {
      if(!line.StartsWith('{'))
      {
        continue;
      }

      using JsonDocument message = JsonDocument.Parse(line);
      JsonElement root = message.RootElement;
      if(root.TryGetProperty("reason", out JsonElement reason)
         && reason.GetString() == "compiler-message"
         && root.TryGetProperty("message", out JsonElement compiler)
         && compiler.TryGetProperty("level", out JsonElement level)
         && level.GetString() == "error"
         && compiler.TryGetProperty("rendered", out JsonElement rendered)
         && rendered.ValueKind == JsonValueKind.String)
      {
        errors.AppendLine(rendered.GetString());
      }
    }

    return errors.ToString();
  }

  /// <summary>Finds a test target's executable in <c>cargo --message-format=json</c> output.</summary>
  /// <param name="messages">The JSON lines.</param>
  /// <param name="target">The test target name.</param>
  /// <returns>The executable path.</returns>
  public static string ParseExecutable(string messages, string target = "e2e")
  {
    foreach(string line in messages.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
    {
      if(!line.StartsWith('{'))
      {
        continue;
      }

      using JsonDocument message = JsonDocument.Parse(line);
      JsonElement root = message.RootElement;
      if(root.TryGetProperty("reason", out JsonElement reason)
         && reason.GetString() == "compiler-artifact"
         && root.GetProperty("target").GetProperty("name").GetString() == target
         && root.TryGetProperty("executable", out JsonElement executable)
         && executable.ValueKind == JsonValueKind.String)
      {
        return executable.GetString()!;
      }
    }

    throw new InvalidOperationException($"cargo did not report an executable for the {target} test target.");
  }
}

/// <summary>Runs native cells through the prebuilt <c>e2e</c> binary on the host.</summary>
public sealed class NativeCellRunner : ICellRunner
{
  /// <inheritdoc/>
  public async Task<CellOutcome> RunAsync(
    E2ECell cell,
    AspireEnvironment environment,
    CancellationToken cancellationToken)
  {
    string executable = await NativeE2EBinary.BuildAsync(environment.RepositoryRoot, cancellationToken);
    ProcessCommand command = new(
      executable,
      CellExecution.LibtestArguments(cell.Scenario.RustTest(cell.Protocol)),
      environment.RepositoryRoot)
    {
      Environment = CellExecution.ScenarioVariables(environment, cell),
      IsolateFromProxy = true
    };
    // The host's proxy points at the test proxy for a system-proxy cell, which is selected only
    // where the host may change its settings (`SystemProxy.HostAllowed`), and is restored after it.
    await using IAsyncDisposable? systemProxy = cell.Scenario.SystemProxy
      ? await SystemProxy.ApplyToHostAsync(
        await SystemProxy.OpenPortAsync(environment.ProxyUrl, cancellationToken),
        environment.RepositoryRoot)
      : null;
    SuspensionController? suspension = cell.Scenario.Suspends ? Suspension.Host() : null;
    ProcessResult result = await ProcessRunner.RunAsync(
      command,
      cell.Scenario.Bound,
      suspension is null ? null : suspension.OnOutputLine,
      cancellationToken);
    if(suspension is not null)
    {
      result = await suspension.CompleteAsync(result);
    }

    return CellExecution.JudgeLibtest(command, result);
  }
}

/// <summary>Runs browser cells through repository-local Playwright against <c>fixture-host</c>.</summary>
public sealed class BrowserCellRunner : ICellRunner
{
  /// <summary>Builds the Playwright CLI command for a project and optional exact title.</summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <param name="engine">The Playwright project.</param>
  /// <param name="title">The exact title, or <see langword="null"/> with <paramref name="list"/>.</param>
  /// <param name="list">Whether to list instead of run.</param>
  /// <returns>The command.</returns>
  public static ProcessCommand Command(string repositoryRoot, string engine, string? title, bool list = false)
  {
    List<string> arguments =
    [
      Path.Combine(repositoryRoot, "tools-node", "node_modules", "@playwright", "test", "cli.js"),
      "test",
      "--config",
      Path.Combine(repositoryRoot, "tools-node", "playwright.config.ts"),
      $"--project={engine}",
      "--workers=1",
      "--reporter=list"
    ];
    if(list)
    {
      arguments.Add("--list");
    }

    if(title is not null)
    {
      // Playwright matches against "<project> <file> <title>" (no spec uses describe blocks);
      // anchor on the spec file and the whole title, so "server stream" never also selects
      // "client to server stream".
      arguments.Add("--grep");
      arguments.Add($@"/\.spec\.ts {EscapeJavaScriptRegex(title)}$/");
    }

    return new ProcessCommand("node", arguments, Path.Combine(repositoryRoot, "tools-node"))
    {
      Environment = new Dictionary<string, string>(StringComparer.Ordinal) { ["PLAYWRIGHT_BROWSERS_PATH"] = "0" }
    };
  }

  static string EscapeJavaScriptRegex(string value) =>
    string.Concat(value.Select(character => @"\^$.|?*+()[]{}/".Contains(character) ? $@"\{character}" : $"{character}"));

  /// <inheritdoc/>
  public async Task<CellOutcome> RunAsync(
    E2ECell cell,
    AspireEnvironment environment,
    CancellationToken cancellationToken)
  {
    ProcessCommand template = Command(
      environment.RepositoryRoot,
      cell.Target.Name,
      cell.Scenario.PlaywrightTitle(cell.Protocol, cell.Transport));
    Dictionary<string, string> variables = CellExecution.ScenarioVariables(environment, cell);
    foreach((string key, string value) in template.Environment)
    {
      variables[key] = value;
    }

    ProcessCommand command = template with { Environment = variables };
    ProcessResult result = await ProcessRunner.RunAsync(command, cell.Scenario.Bound, cancellationToken);
    return CellExecution.JudgePlaywright(command, result);
  }
}
