using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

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
string tlsDir = Path.Combine(
  repositoryRoot,
  "artifacts-temp",
  "examples-tls",
  $"05-auth-tls-{DateTime.UtcNow.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture)}-{Environment.ProcessId}");
string exeSuffix = OperatingSystem.IsWindows() ? ".exe" : string.Empty;

(string caCertPath, string serverCertPath, string serverKeyPath) = GenerateEphemeralCertificates(tlsDir);

string serverManifest = Path.Combine(exampleDirectory, "server", "Cargo.toml");
string clientManifest = Path.Combine(exampleDirectory, "client", "Cargo.toml");
string serverExecutable = Path.Combine(sharedTargetDir, "debug", $"ex-client-05-server{exeSuffix}");
string clientExecutable = Path.Combine(sharedTargetDir, "debug", $"ex-client-05-client{exeSuffix}");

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
  "security-server-build",
  "cargo",
  repositoryRoot,
  "build",
  "--manifest-path",
  serverManifest,
  "--target-dir",
  sharedTargetDir);

IResourceBuilder<ExecutableResource> clientBuild = builder
  .AddExecutable(
    "security-client-build",
    "cargo",
    repositoryRoot,
    "build",
    "--manifest-path",
    clientManifest,
    "--target-dir",
    sharedTargetDir)
  .WaitForCompletion(serverBuild);

// The HTTP endpoint serves Aspire's /health probe and the interactive browser workbench at `/`;
// the unproxied HTTPS endpoint binds our ephemeral self-signed certificate directly so the Rust
// client verifies it against the generated custom CA.
IResourceBuilder<ExecutableResource> server = builder
  .AddExecutable("security-server", serverExecutable, exampleDirectory)
  .WithHttpEndpoint(name: "http", env: "PORT")
  .WithHttpsEndpoint(name: "https", env: "HTTPS_PORT", isProxied: false)
  .WithEnvironment("TLS_CERT_PATH", serverCertPath)
  .WithEnvironment("TLS_KEY_PATH", serverKeyPath)
  .WithEnvironment("WEB_ROOT", webRoot)
  .WithEnvironment("SIGNALR_VENDOR_DIR", vendorDir)
  .WithHttpHealthCheck("/health", endpointName: "http")
  .WaitForCompletion(serverBuild);

if(toolsNodeInstall is not null)
{
  server.WaitForCompletion(toolsNodeInstall);
}

builder
  .AddExecutable("security-client", clientExecutable, exampleDirectory)
  .WithEnvironment("SIGNALR_HTTPS_URL", server.GetEndpoint("https"))
  .WithEnvironment("SIGNALR_CA_PATH", caCertPath)
  .WaitForCompletion(clientBuild)
  .WaitFor(server);

builder.Build().Run();

static (string CaCertPath, string ServerCertPath, string ServerKeyPath) GenerateEphemeralCertificates(string directory)
{
  Directory.CreateDirectory(directory);
  DateTimeOffset now = DateTimeOffset.UtcNow;

  using ECDsa caKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
  CertificateRequest caRequest = new("CN=dXn.SignalR Example 05 Ephemeral CA", caKey, HashAlgorithmName.SHA256);
  caRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
  caRequest.CertificateExtensions.Add(
    new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
  caRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(caRequest.PublicKey, false));
  using X509Certificate2 caCert = caRequest.CreateSelfSigned(now.AddDays(-1), now.AddDays(7));

  using ECDsa serverKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
  CertificateRequest serverRequest = new("CN=localhost", serverKey, HashAlgorithmName.SHA256);
  serverRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
  serverRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
  serverRequest.CertificateExtensions.Add(
    new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1", "Server Authentication")], false));
  SubjectAlternativeNameBuilder san = new();
  san.AddDnsName("localhost");
  san.AddIpAddress(IPAddress.Loopback);
  san.AddIpAddress(IPAddress.IPv6Loopback);
  serverRequest.CertificateExtensions.Add(san.Build());
  serverRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(serverRequest.PublicKey, false));
  serverRequest.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(caCert, true, false));

  byte[] serial = RandomNumberGenerator.GetBytes(16);
  serial[0] &= 0x7F;
  using X509Certificate2 serverCert = serverRequest.Create(caCert, now.AddDays(-1), now.AddDays(6), serial);

  string caPath = Path.Combine(directory, "ca.pem");
  string certPath = Path.Combine(directory, "server.pem");
  string keyPath = Path.Combine(directory, "server.key");

  File.WriteAllText(caPath, caCert.ExportCertificatePem());
  File.WriteAllText(certPath, serverCert.ExportCertificatePem());
  File.WriteAllText(keyPath, serverKey.ExportPkcs8PrivateKeyPem());

  return (caPath, certPath, keyPath);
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
