using System.Text.RegularExpressions;
using dXn.SignalR.E2E.Tests.Infrastructure;

namespace dXn.SignalR.E2E.Tests.Contracts;

/// <summary>Proves the repository keeps no test scripts and no production test hooks.</summary>
[Collection(AspireTestGroup.Name)]
public sealed partial class RepositoryTests(AspireEnvironment environment)
{
  static readonly string[] _scriptExtensions = [".ps1", ".sh", ".mjs", ".cmd", ".bat"];

  /// <summary>
  /// The Gradle wrapper of the test-only Android app: Gradle's own launcher, which the Aspire
  /// runner invokes (it is not a test script).
  /// </summary>
  static readonly string[] _gradleWrapper = ["tests/android-app/gradlew.bat"];

  /// <summary>
  /// The documentation site's Node build files, which dXn.Docs' exporter generates: the Astro and
  /// site configuration, and the link checker <c>pnpm check:links</c> runs on the built site (none
  /// is a test script).
  /// </summary>
  static readonly string[] _siteBuildFiles = ["website/astro.config.mjs", "website/site.config.mjs", "website/scripts/check-links.mjs"];

  static readonly string[] _removedHooks =
  [
    "TEST_CLIENT",
    "TEST_SOCKET",
    "force_test_transport_drop",
    "pause_next_test_trackable",
    "wait_for_test_trackable_pause",
    "pause_test_trackable",
    "_test_disconnection_handler"
  ];

  [Fact]
  [Trait("Category", "Repository")]
  public async Task RepositoryContainsNoTestScripts()
  {
    IReadOnlyList<string> files = await RepositoryFiles.ListAsync(environment.RepositoryRoot);
    string[] scripts = files
                       .Where(file => !file.StartsWith("tools-node/node_modules/", StringComparison.Ordinal))
                       .Where(file => !_gradleWrapper.Contains(file, StringComparer.Ordinal))
                       .Where(file => !_siteBuildFiles.Contains(file, StringComparer.Ordinal))
                       .Where(file => _scriptExtensions.Contains(Path.GetExtension(file), StringComparer.OrdinalIgnoreCase))
                       .ToArray();
    Assert.Empty(scripts);
    Assert.False(Directory.Exists(Path.Combine(environment.RepositoryRoot, "scripts")), "scripts/ must not exist.");
    Assert.False(
      Directory.Exists(Path.Combine(environment.RepositoryRoot, "tools-node", "scripts")),
      "tools-node/scripts/ must not exist.");
  }

  [Fact]
  [Trait("Category", "Repository")]
  public async Task LibrarySourcesContainNoRemovedTestHooks()
  {
    IReadOnlyList<string> files = await RepositoryFiles.ListAsync(environment.RepositoryRoot);
    List<string> violations = [];
    foreach(string file in files.Where(file => file.StartsWith("crates/", StringComparison.Ordinal)
                                               && file.Contains("/src/", StringComparison.Ordinal)
                                               && file.EndsWith(".rs", StringComparison.Ordinal)))
    {
      string text = await File.ReadAllTextAsync(Path.Combine(environment.RepositoryRoot, file));
      violations.AddRange(_removedHooks.Where(hook => text.Contains(hook, StringComparison.Ordinal)).Select(hook => $"{file}: {hook}"));
    }

    Assert.Empty(violations);
    Assert.False(File.Exists(Path.Combine(environment.RepositoryRoot, "crates", "dxn-signalr-client", "src", "tests", "tests_tokio.rs")));
    Assert.False(File.Exists(Path.Combine(environment.RepositoryRoot, "crates", "dxn-signalr-client", "src", "tests", "tests_msgpack.rs")));
  }

  [Fact]
  [Trait("Category", "Repository")]
  public async Task DocumentationDescribesTheAspireTestWorkflow()
  {
    string root = environment.RepositoryRoot;
    string readme = await File.ReadAllTextAsync(Path.Combine(root, "README.md"));
    Assert.Contains("## Platform support", readme, StringComparison.Ordinal);
    Assert.Contains("docs/README.md", readme, StringComparison.Ordinal);

    // Every section README and examples guide exists, all 22 Aspire examples have required scaffolding,
    // and every relative markdown link across README.md, examples/**/README.md, and docs/**/*.md resolves.
    string[] sectionIndexes =
    [
      Path.Combine(root, "docs", "README.md"),
      Path.Combine(root, "docs", "client", "README.md"),
      Path.Combine(root, "docs", "server", "README.md"),
      Path.Combine(root, "docs", "cloudflare", "README.md"),
      Path.Combine(root, "docs", "examples", "README.md"),
      Path.Combine(root, "docs", "examples", "01-client-examples.md"),
      Path.Combine(root, "docs", "examples", "02-server-examples.md"),
      Path.Combine(root, "docs", "examples", "03-cloudflare-do-examples.md"),
      Path.Combine(root, "docs", "examples", "04-cloudflare-actors-examples.md"),
      Path.Combine(root, "examples", "README.md")
    ];
    foreach(string sectionIndex in sectionIndexes)
    {
      Assert.True(File.Exists(sectionIndex), $"missing documentation index: {Path.GetRelativePath(root, sectionIndex)}");
    }

    (string Category, int ExpectedCount)[] exampleCategories =
    [
      ("client", 6),
      ("server", 6),
      ("cloudflare-do", 6),
      ("cloudflare-actors", 4)
    ];
    int totalExamples = 0;
    foreach((string category, int expectedCount) in exampleCategories)
    {
      string categoryDir = Path.Combine(root, "examples", category);
      Assert.True(Directory.Exists(categoryDir), $"missing examples category directory: examples/{category}");
      string[] projectDirs = Directory.GetDirectories(categoryDir);
      Assert.Equal(expectedCount, projectDirs.Length);
      foreach(string projectDir in projectDirs)
      {
        totalExamples++;
        string rel = Path.GetRelativePath(root, projectDir);
        Assert.True(File.Exists(Path.Combine(projectDir, "aspire.config.json")), $"{rel} is missing aspire.config.json");
        Assert.True(File.Exists(Path.Combine(projectDir, "apphost", "AppHost.csproj")), $"{rel} is missing apphost/AppHost.csproj");
        Assert.True(File.Exists(Path.Combine(projectDir, "README.md")), $"{rel} is missing README.md");
      }
    }

    Assert.Equal(22, totalExamples);

    string[] allMarkdownFiles =
    [
      Path.Combine(root, "README.md"),
      .. Directory.EnumerateFiles(Path.Combine(root, "docs"), "*.md", SearchOption.AllDirectories),
      .. Directory.EnumerateFiles(Path.Combine(root, "examples"), "README.md", SearchOption.AllDirectories)
                  .Where(file => !file.Contains($"{Path.DirectorySeparatorChar}node_modules{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
    ];
    List<string> brokenLinks = [];
    foreach(string markdownFile in allMarkdownFiles)
    {
      string text = await File.ReadAllTextAsync(markdownFile);
      string baseDir = Path.GetDirectoryName(markdownFile)!;
      bool inFence = false;
      foreach(string rawLine in text.ReplaceLineEndings("\n").Split('\n'))
      {
        string trimmed = rawLine.TrimStart();
        if(trimmed.StartsWith("```", StringComparison.Ordinal))
        {
          inFence = !inFence;
          continue;
        }

        if(inFence)
        {
          continue;
        }

        foreach(Match match in MarkdownLink().Matches(rawLine))
        {
          string target = match.Groups["target"].Value.Trim();
          if(string.IsNullOrEmpty(target)
             || target.StartsWith('#')
             || target.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
             || target.StartsWith("https://", StringComparison.OrdinalIgnoreCase)
             || target.StartsWith("mailto:", StringComparison.OrdinalIgnoreCase))
          {
            continue;
          }

          int hashIdx = target.IndexOf('#');
          string pathPart = hashIdx >= 0 ? target[..hashIdx] : target;
          if(string.IsNullOrEmpty(pathPart))
          {
            continue;
          }

          string resolved = Path.GetFullPath(Path.Combine(baseDir, pathPart));
          if(!File.Exists(resolved) && !Directory.Exists(resolved))
          {
            brokenLinks.Add($"{Path.GetRelativePath(root, markdownFile)} -> {target}");
          }
        }
      }
    }

    Assert.Empty(brokenLinks);

    string testing = await File.ReadAllTextAsync(Path.Combine(root, "docs", "testing.md"));
    foreach(string required in new[]
            {
              "## Testing with Aspire",
              "aspire run",
              "dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E",
              "DXN_SIGNALR_E2E_SERVERS",
              "DXN_SIGNALR_E2E_TARGETS",
              "quality / contracts",
              "e2e / native (<os>)",
              "e2e / browser (<engine>)",
              "e2e / android",
              "e2e / ios",
              "quality / platform",
              "DXN_SIGNALR_E2E_ANDROID_SERIAL",
              "DXN_SIGNALR_E2E_IOS_DEVICE"
            })
    {
      Assert.Contains(required, testing, StringComparison.Ordinal);
    }

    string documentation = string.Join(
      '\n',
      await Task.WhenAll(
        Directory.EnumerateFiles(Path.Combine(root, "docs"), "*.md", SearchOption.AllDirectories)
                 .Select(file => File.ReadAllTextAsync(file))));
    foreach(string required in new[]
            {
              "init_with_env",
              "tls-webpki-roots",
              "with_runtime_handle",
              "with_keep_alive_interval",
              "pause()",
              "skip_negotiation()",
              "WASI"
            })
    {
      Assert.Contains(required, documentation, StringComparison.Ordinal);
    }

    string limitations = await File.ReadAllTextAsync(Path.Combine(root, "docs", "client", "12-limitations.md"));
    Assert.Contains("## Not covered by tests", limitations, StringComparison.Ordinal);
    string connecting = await File.ReadAllTextAsync(Path.Combine(root, "docs", "client", "02-connecting.md"));
    Assert.Contains("### Long Polling", connecting, StringComparison.Ordinal);
    Assert.Contains("### Server-Sent Events", connecting, StringComparison.Ordinal);

    foreach(string text in new[] { readme, documentation })
    {
      Assert.DoesNotContain("run-interop.ps1 -Target", text, StringComparison.Ordinal);
      Assert.DoesNotContain("verify-workflows.ps1", text, StringComparison.Ordinal);
    }
  }

  [GeneratedRegex(@"\]\((?<target>[^)\s]+)\)")]
  private static partial Regex MarkdownLink();

  [Fact]
  [Trait("Category", "Repository")]
  public async Task ServiceDependentTestsUseNoFixedEndpointsOrPlaywrightWebServer()
  {
    string playwright = await File.ReadAllTextAsync(Path.Combine(environment.RepositoryRoot, "tools-node", "playwright.config.ts"));
    Assert.DoesNotContain("webServer", playwright, StringComparison.Ordinal);

    IReadOnlyList<string> files = await RepositoryFiles.ListAsync(environment.RepositoryRoot);
    string[] scenarioRoots = ["crates/dxn-signalr-client/tests/e2e/", "tests/rust-test-server/src/", "tests/wasm-fixture/src/", "tools-node/tests/", "tools-node/interop/", "tools-node/wasm-host/", "dotnet/dXn.SignalR."];
    List<string> violations = [];
    foreach(string file in files.Where(file => scenarioRoots.Any(root => file.StartsWith(root, StringComparison.Ordinal))))
    {
      string text = await File.ReadAllTextAsync(Path.Combine(environment.RepositoryRoot, file));
      if(file.EndsWith("RepositoryTests.cs", StringComparison.Ordinal) || file.EndsWith("OrchestrationTests.cs", StringComparison.Ordinal))
      {
        continue;
      }

      foreach(string port in new[] { ":5220", ":7878", "5220)", "7878)" })
      {
        if(text.Contains(port, StringComparison.Ordinal))
        {
          violations.Add($"{file}: {port}");
        }
      }
    }

    Assert.Empty(violations);
  }
}

/// <summary>Lists repository files (tracked and untracked, honoring <c>.gitignore</c>).</summary>
public static class RepositoryFiles
{
  /// <summary>Lists repository-relative paths with forward slashes.</summary>
  /// <param name="repositoryRoot">The repository root.</param>
  /// <returns>The files that exist on disk.</returns>
  public static async Task<IReadOnlyList<string>> ListAsync(string repositoryRoot)
  {
    ProcessResult result = await ProcessRunner.RunAsync(
                             new ProcessCommand(
                               "git",
                               ["ls-files", "--cached", "--others", "--exclude-standard"],
                               repositoryRoot),
                             TimeSpan.FromSeconds(60));
    Assert.True(result.Succeeded, Redaction.SafeTail(result.CombinedOutput));
    return result.StandardOutput
                 .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                 .Where(file => File.Exists(Path.Combine(repositoryRoot, file)))
                 .ToArray();
  }
}
