using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace AllTransportsTlsH2.AppHost;

internal sealed record DevCertificateFiles(string Directory)
{
  public string CaCertificate => Path.Combine(Directory, "ca.pem");
  public string ServerCertificate => Path.Combine(Directory, "server.pem");
  public string ServerKey => Path.Combine(Directory, "server.key");
}

internal static class DevCertificates
{
  public static DevCertificateFiles Generate(string directory)
  {
    Directory.CreateDirectory(directory);
    DevCertificateFiles files = new(directory);

    DateTimeOffset now = DateTimeOffset.UtcNow;

    using ECDsa caKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
    CertificateRequest caRequest = new("CN=dXn.SignalR Example 06 Dev CA", caKey, HashAlgorithmName.SHA256);
    caRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
    caRequest.CertificateExtensions.Add(
      new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
    caRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(caRequest.PublicKey, false));
    using X509Certificate2 ca = caRequest.CreateSelfSigned(now.AddDays(-1), now.AddDays(7));

    using ECDsa serverKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
    CertificateRequest serverRequest = new("CN=localhost", serverKey, HashAlgorithmName.SHA256);
    serverRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
    serverRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
    serverRequest.CertificateExtensions.Add(
      new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1", "Server Authentication")], false));

    SubjectAlternativeNameBuilder names = new();
    names.AddDnsName("localhost");
    names.AddIpAddress(IPAddress.Loopback);
    names.AddIpAddress(IPAddress.IPv6Loopback);
    serverRequest.CertificateExtensions.Add(names.Build());
    serverRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(serverRequest.PublicKey, false));
    serverRequest.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(ca, true, false));

    byte[] serial = RandomNumberGenerator.GetBytes(16);
    serial[0] &= 0x7F;
    using X509Certificate2 server = serverRequest.Create(ca, now.AddDays(-1), now.AddDays(6), serial);

    File.WriteAllText(files.CaCertificate, ca.ExportCertificatePem());
    File.WriteAllText(files.ServerCertificate, server.ExportCertificatePem());
    File.WriteAllText(files.ServerKey, serverKey.ExportPkcs8PrivateKeyPem());

    return files;
  }
}
