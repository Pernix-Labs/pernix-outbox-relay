using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

public sealed class TestCertificates : IDisposable
{
    private readonly X509Certificate2 ca;
    private readonly X509Certificate2 unrelatedCa;

    public TestCertificates()
    {
        Directory = Path.Combine(Path.GetTempPath(), $"relay-kafka-tls-{Guid.NewGuid():N}");
        System.IO.Directory.CreateDirectory(Directory);
        ca = CreateCa("Relay Test CA");
        unrelatedCa = CreateCa("Relay Unrelated CA");
        CaFile = Write("ca.pem", ca.ExportCertificatePem());
        UnrelatedCaFile = Write("unrelated-ca.pem", unrelatedCa.ExportCertificatePem());
    }

    public string Directory { get; }

    public string CaFile { get; }

    public string UnrelatedCaFile { get; }

    // Single-line PEM: the broker reads ssl.keystore.key and ssl.keystore.certificate.chain from properties, which hold one line per key.
    public (string CertificateChain, string PrivateKey) IssueBroker(IEnumerable<string> dnsNames, IEnumerable<IPAddress> addresses)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=relay-test-broker", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var san = new SubjectAlternativeNameBuilder();
        foreach (var name in dnsNames.Distinct(StringComparer.OrdinalIgnoreCase))
        {
            san.AddDnsName(name);
        }

        foreach (var address in addresses.Distinct())
        {
            san.AddIpAddress(address);
        }

        request.CertificateExtensions.Add(san.Build());
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1")], false));

        var serial = RandomNumberGenerator.GetBytes(16);
        serial[0] &= 0x7F;
        using var broker = request.Create(ca, DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(7), serial);
        // Leaf only: the broker misreads a multi-certificate chain on one line, and clients hold the CA.
        var chain = broker.ExportCertificatePem();
        var privateKey = key.ExportPkcs8PrivateKeyPem();
        Write("broker-chain.pem", chain);
        Write("broker-key.pem", privateKey);
        return (SingleLine(chain), SingleLine(privateKey));
    }

    public void Dispose()
    {
        ca.Dispose();
        unrelatedCa.Dispose();
        try
        {
            System.IO.Directory.Delete(Directory, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    private static X509Certificate2 CreateCa(string name)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest($"CN={name} {Guid.NewGuid():N}", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-2), DateTimeOffset.UtcNow.AddDays(30));
    }

    private static string SingleLine(string pem) => string.Join(' ', pem.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries));

    private string Write(string name, string content)
    {
        var path = Path.Combine(Directory, name);
        File.WriteAllText(path, content);
        return path;
    }
}
