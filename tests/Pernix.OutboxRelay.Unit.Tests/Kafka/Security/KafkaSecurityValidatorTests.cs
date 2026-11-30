using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Destination.Kafka;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Kafka.Security;

public sealed class KafkaSecurityValidatorTests : IDisposable
{
    private const string Cluster = "KafkaClusters[Main]";
    private const string Sentinel = "sentinel";
    private readonly string caFile = Path.GetTempFileName();

    public KafkaSecurityValidatorTests() => File.WriteAllText(caFile, $"{Sentinel}-ca-content");

    public void Dispose() => File.Delete(caFile);

    private sealed class FakeFactory : ITokenProviderFactory
    {
        public string Kind => "Fake";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => throw new NotSupportedException();
    }

    private static (KafkaClusterSection Section, IReadOnlyList<string> Failures) Bind(Dictionary<string, string?> settings)
    {
        var all = new Dictionary<string, string?>(settings)
        {
            ["KafkaClusters:Main:BootstrapServers"] = "b:9092",
            ["KafkaCredentials:Full:Username"] = "relay",
            ["KafkaCredentials:Full:Password"] = $"{Sentinel}-password",
            ["KafkaCredentials:NoUser:Password"] = $"{Sentinel}-password",
            ["KafkaCredentials:NoPassword:Username"] = "relay",
            ["TokenProviders:gcp:Kind"] = "Fake",
        };
        var relay = new RelayConfiguration(new ConfigurationBuilder().AddInMemoryCollection(all).Build());
        var section = new KafkaClusterSection(relay, new KafkaCredentialSection(relay), new TokenProviderSection(relay, [new FakeFactory()], TimeProvider.System));
        var failures = section.Validate(relay.Section);
        Assert.All(failures, f => Assert.DoesNotContain(Sentinel, f));
        return (section, failures);
    }

    private static IReadOnlyList<string> Failures(Dictionary<string, string?> settings) => Bind(settings).Failures;

    [Fact]
    public void Protocol_is_required_when_security_is_present()
    {
        var failures = Failures(new() { ["KafkaClusters:Main:Security:Tls:CaFile"] = "x" });

        Assert.Equal([$"{Cluster}.Security.Protocol: required"], failures);
    }

    [Fact]
    public void Invalid_protocol_reports_only_the_binder_failure()
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = Sentinel,
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "Plain",
        });

        Assert.Equal([$"{Cluster}.Security.Protocol: must be one of Plaintext, Ssl, SaslPlaintext, SaslSsl"], failures);
    }

    [Theory]
    [InlineData("KafkaClusters:Main:Security:Protocol", "7", "SaslSsl", "Security.Protocol: must be one of Plaintext, Ssl, SaslPlaintext, SaslSsl")]
    [InlineData("KafkaClusters:Main:Security:Sasl:Mechanism", "9", "SaslSsl", "Security.Sasl.Mechanism: must be one of Plain, ScramSha256, ScramSha512, OAuthBearer")]
    public void Numeric_enum_value_is_refused_at_configuration_stage(string key, string value, string protocol, string expected)
    {
        var settings = new Dictionary<string, string?>
        {
            ["KafkaClusters:Main:Security:Protocol"] = protocol,
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "Plain",
            ["KafkaClusters:Main:Security:Sasl:Credential"] = "Full",
        };
        settings[key] = value;

        var (section, failures) = Bind(settings);

        Assert.Equal([$"{Cluster}.{expected}"], failures);
        Assert.All(failures, f => Assert.DoesNotContain(value, f.Split(':')[1]));
        Assert.True(section.TryGet("Main", out var cluster));
        Assert.Null(cluster.SecurityPlan);
    }

    [Fact]
    public void Unknown_security_key_is_refused()
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "Ssl",
            ["KafkaClusters:Main:Security:Tls:CaPem"] = Sentinel,
        });

        Assert.Equal([$"{Cluster}.Security.Tls: unknown setting 'CaPem'"], failures);
    }

    [Theory]
    [InlineData("SaslPlaintext")]
    [InlineData("SaslSsl")]
    public void Mechanism_is_required_for_sasl_protocols(string protocol)
    {
        var failures = Failures(new() { ["KafkaClusters:Main:Security:Protocol"] = protocol });

        Assert.Equal([$"{Cluster}.Security.Sasl.Mechanism: required when Protocol is {protocol}"], failures);
    }

    [Theory]
    [InlineData("Plaintext")]
    [InlineData("Ssl")]
    public void Sasl_is_not_allowed_without_a_sasl_protocol(string protocol)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = protocol,
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "Plain",
        });

        Assert.Equal([$"{Cluster}.Security.Sasl: not allowed when Protocol is {protocol}"], failures);
    }

    [Theory]
    [InlineData("Plaintext")]
    [InlineData("SaslPlaintext")]
    public void Tls_is_not_allowed_without_a_tls_protocol(string protocol)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = protocol,
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = protocol == "Plaintext" ? null : "OAuthBearer",
            ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = protocol == "Plaintext" ? null : "gcp",
            ["KafkaClusters:Main:Security:Tls:CaFile"] = "/does/not/matter.pem",
        });

        Assert.Equal([$"{Cluster}.Security.Tls: not allowed when Protocol is {protocol}"], failures);
    }

    [Theory]
    [InlineData("security.protocol")]
    [InlineData("sasl.mechanism")]
    [InlineData("sasl.mechanisms")]
    [InlineData("sasl.username")]
    [InlineData("sasl.password")]
    [InlineData("sasl.oauthbearer.config")]
    [InlineData("sasl.oauthbearer.method")]
    [InlineData("sasl.oauthbearer.client.id")]
    [InlineData("sasl.oauthbearer.client.secret")]
    [InlineData("sasl.oauthbearer.scope")]
    [InlineData("sasl.oauthbearer.token.endpoint.url")]
    [InlineData("sasl.oauthbearer.extensions")]
    [InlineData("sasl.oauthbearer.assertion.algorithm")]
    [InlineData("enable.sasl.oauthbearer.unsecure.jwt")]
    [InlineData("ssl.ca.location")]
    [InlineData("ssl.ca.pem")]
    [InlineData("ssl.ca.certificate.stores")]
    [InlineData("enable.ssl.certificate.verification")]
    [InlineData("ssl.endpoint.identification.algorithm")]
    public void Owned_producer_key_is_refused_when_security_is_present(string key)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "Ssl",
            [$"KafkaClusters:Main:Producer:{key}"] = $"{Sentinel}-value",
        });

        Assert.Equal([$"{Cluster}.Producer.{key}: set by Security; remove it"], failures);
    }

    [Theory]
    [InlineData("security.protocol")]
    [InlineData("sasl.mechanisms")]
    [InlineData("sasl.oauthbearer.config")]
    [InlineData("ssl.ca.location")]
    public void Owned_producer_key_passes_through_without_security(string key)
    {
        var (section, failures) = Bind(new() { [$"KafkaClusters:Main:Producer:{key}"] = "x" });

        Assert.Empty(failures);
        Assert.True(section.TryGet("Main", out var cluster));
        Assert.Null(cluster.SecurityPlan);
    }

    [Theory]
    [InlineData("ssl.certificate.location")]
    [InlineData("ssl.key.location")]
    [InlineData("ssl.cipher.suites")]
    [InlineData("sasl.kerberos.service.name")]
    public void Unowned_producer_key_passes_through_with_security(string key)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "Ssl",
            [$"KafkaClusters:Main:Producer:{key}"] = "x",
        });

        Assert.Empty(failures);
    }

    [Fact]
    public void Token_provider_is_required_for_oauthbearer()
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "OAuthBearer",
        });

        Assert.Equal([$"{Cluster}.Security.Sasl.TokenProvider: required when Mechanism is OAuthBearer"], failures);
    }

    [Fact]
    public void Token_provider_must_be_defined()
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "OAuthBearer",
            ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = "aws",
        });

        Assert.Equal([$"{Cluster}.Security.Sasl.TokenProvider: token provider 'aws' is not defined in TokenProviders"], failures);
    }

    [Theory]
    [InlineData("Plain")]
    [InlineData("ScramSha256")]
    [InlineData("ScramSha512")]
    public void Token_provider_is_only_allowed_for_oauthbearer(string mechanism)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = mechanism,
            ["KafkaClusters:Main:Security:Sasl:Credential"] = "Full",
            ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = "gcp",
        });

        Assert.Equal([$"{Cluster}.Security.Sasl.TokenProvider: only allowed when Mechanism is OAuthBearer"], failures);
    }

    [Theory]
    [InlineData("Plain")]
    [InlineData("ScramSha256")]
    [InlineData("ScramSha512")]
    public void Credential_is_required_for_plain_and_scram(string mechanism)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslPlaintext",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = mechanism,
        });

        Assert.Equal([$"{Cluster}.Security.Sasl.Credential: required when Mechanism is {mechanism}"], failures);
    }

    [Theory]
    [InlineData("Missing", "credential 'Missing' is not defined in KafkaCredentials")]
    [InlineData("NoUser", "credential 'NoUser' has no Username")]
    [InlineData("NoPassword", "credential 'NoPassword' has no Password")]
    public void Credential_must_be_defined_with_username_and_password(string credential, string text)
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "ScramSha512",
            ["KafkaClusters:Main:Security:Sasl:Credential"] = credential,
        });

        Assert.Equal([$"{Cluster}.Security.Sasl.Credential: {text}"], failures);
    }

    [Fact]
    public void Credential_is_not_allowed_for_oauthbearer()
    {
        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "OAuthBearer",
            ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = "gcp",
            ["KafkaClusters:Main:Security:Sasl:Credential"] = "Full",
        });

        Assert.Equal([$"{Cluster}.Security.Sasl.Credential: not allowed when Mechanism is OAuthBearer"], failures);
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("directory")]
    public void Ca_file_must_exist_and_be_readable(string kind)
    {
        var path = kind == "missing" ? Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"), "ca.pem") : Path.GetTempPath();

        var failures = Failures(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "Ssl",
            ["KafkaClusters:Main:Security:Tls:CaFile"] = path,
        });

        Assert.Equal([$"{Cluster}.Security.Tls.CaFile: file does not exist or cannot be read"], failures);
    }

    [Fact]
    public void Readable_ca_file_passes_and_the_plan_is_built()
    {
        var (section, failures) = Bind(new()
        {
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "oauthbearer",
            ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = "GCP",
            ["KafkaClusters:Main:Security:Tls:CaFile"] = caFile,
        });

        Assert.Empty(failures);
        Assert.True(section.TryGet("Main", out var cluster));
        Assert.NotNull(cluster.SecurityPlan);
        Assert.Equal("GCP", cluster.SecurityPlan.OAuthBearer?.ProviderName);
    }

    [Fact]
    public void Invalid_cluster_gets_no_plan()
    {
        var (section, failures) = Bind(new() { ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl" });

        Assert.NotEmpty(failures);
        Assert.True(section.TryGet("Main", out var cluster));
        Assert.Null(cluster.SecurityPlan);
    }
}
