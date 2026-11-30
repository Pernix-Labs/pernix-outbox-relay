using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Destination.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Kafka.Security;

public sealed class KafkaSecurityPlanTests
{
    private const string Bootstrap = "b:9092";

    private sealed class FakeFactory : ITokenProviderFactory
    {
        public string Kind => "Fake";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => new FakeProvider();
    }

    private sealed class FakeProvider : ITokenProvider
    {
        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult(new AccessToken("token", DateTimeOffset.UtcNow.AddHours(1), "principal"));
    }

    private static KafkaClusterOptions Resolve(Dictionary<string, string?> settings)
    {
        var all = new Dictionary<string, string?>(settings)
        {
            ["KafkaClusters:Main:BootstrapServers"] = Bootstrap,
            ["KafkaCredentials:Full:Username"] = "relay",
            ["KafkaCredentials:Full:Password"] = "secret",
            ["TokenProviders:gcp:Kind"] = "Fake",
        };
        var relay = new RelayConfiguration(new ConfigurationBuilder().AddInMemoryCollection(all).Build());
        var section = new KafkaClusterSection(relay, new KafkaCredentialSection(relay), new TokenProviderSection(relay, [new FakeFactory()], TimeProvider.System));
        Assert.Empty(section.Validate(relay.Section));
        Assert.True(section.TryGet("Main", out var cluster));
        return cluster;
    }

    private static Dictionary<string, string?> Security(string protocol, string? mechanism = null, string? caFile = null) => new()
    {
        ["KafkaClusters:Main:Security:Protocol"] = protocol,
        ["KafkaClusters:Main:Security:Sasl:Mechanism"] = mechanism,
        ["KafkaClusters:Main:Security:Sasl:Credential"] = mechanism is null or "OAuthBearer" ? null : "Full",
        ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = mechanism == "OAuthBearer" ? "gcp" : null,
        ["KafkaClusters:Main:Security:Tls:CaFile"] = caFile,
    };

    private static readonly string[] TlsKeys = ["enable.ssl.certificate.verification=true", "ssl.endpoint.identification.algorithm=https", "ssl.ca.location=probe"];

    public static TheoryData<string, string?, string[]> Mappings => new()
    {
        { "Plaintext", null, ["security.protocol=plaintext"] },
        { "Ssl", null, ["security.protocol=ssl", .. TlsKeys] },
        { "SaslPlaintext", "Plain", ["security.protocol=sasl_plaintext", "sasl.mechanism=PLAIN", "sasl.username=relay", "sasl.password=secret"] },
        { "SaslPlaintext", "ScramSha256", ["security.protocol=sasl_plaintext", "sasl.mechanism=SCRAM-SHA-256", "sasl.username=relay", "sasl.password=secret"] },
        { "SaslPlaintext", "ScramSha512", ["security.protocol=sasl_plaintext", "sasl.mechanism=SCRAM-SHA-512", "sasl.username=relay", "sasl.password=secret"] },
        { "SaslPlaintext", "OAuthBearer", ["security.protocol=sasl_plaintext", "sasl.mechanism=OAUTHBEARER", "sasl.oauthbearer.method=default", "enable.sasl.oauthbearer.unsecure.jwt=false"] },
        { "SaslSsl", "Plain", ["security.protocol=sasl_ssl", "sasl.mechanism=PLAIN", "sasl.username=relay", "sasl.password=secret", .. TlsKeys] },
        { "SaslSsl", "ScramSha256", ["security.protocol=sasl_ssl", "sasl.mechanism=SCRAM-SHA-256", "sasl.username=relay", "sasl.password=secret", .. TlsKeys] },
        { "SaslSsl", "ScramSha512", ["security.protocol=sasl_ssl", "sasl.mechanism=SCRAM-SHA-512", "sasl.username=relay", "sasl.password=secret", .. TlsKeys] },
        { "SaslSsl", "OAuthBearer", ["security.protocol=sasl_ssl", "sasl.mechanism=OAUTHBEARER", "sasl.oauthbearer.method=default", "enable.sasl.oauthbearer.unsecure.jwt=false", .. TlsKeys] },
    };

    [Theory]
    [MemberData(nameof(Mappings))]
    public void Protocol_and_mechanism_map_to_librdkafka_keys(string protocol, string? mechanism, string[] expected)
    {
        var cluster = Resolve(Security(protocol, mechanism));

        Assert.NotNull(cluster.SecurityPlan);
        Assert.Equal(expected, cluster.SecurityPlan.Keys.Select(k => $"{k.Key}={k.Value}"));
        Assert.Equal(mechanism == "OAuthBearer", cluster.SecurityPlan.OAuthBearer is not null);
    }

    [Theory]
    [MemberData(nameof(Mappings))]
    public void Producer_and_admin_carry_the_same_security_keys(string protocol, string? mechanism, string[] expected)
    {
        var settings = KafkaClientSettings.Build(Resolve(Security(protocol, mechanism)), OrderingMode.PerKey);

        foreach (var pair in expected)
        {
            var (key, value) = (pair[..pair.IndexOf('=')], pair[(pair.IndexOf('=') + 1)..]);
            Assert.Equal(value, settings.Producer.Get(key));
            Assert.Equal(value, settings.Admin.Get(key));
        }
    }

    [Fact]
    public void Ca_file_replaces_probe()
    {
        var caFile = Path.GetTempFileName();
        try
        {
            var cluster = Resolve(Security("Ssl", caFile: caFile));

            Assert.NotNull(cluster.SecurityPlan);
            Assert.Contains(new KeyValuePair<string, string>("ssl.ca.location", caFile), cluster.SecurityPlan.Keys);
            Assert.DoesNotContain(cluster.SecurityPlan.Keys, k => k.Value == "probe");
        }
        finally
        {
            File.Delete(caFile);
        }
    }

    [Fact]
    public async Task OAuthBearer_names_cluster_and_provider_and_resolves_the_shared_provider_lazily()
    {
        var cluster = Resolve(Security("SaslSsl", "OAuthBearer"));
        var settings = KafkaClientSettings.Build(cluster, OrderingMode.None);

        Assert.NotNull(settings.OAuthBearer);
        Assert.Equal("Main", settings.OAuthBearer.Cluster);
        Assert.Equal("gcp", settings.OAuthBearer.ProviderName);
        Assert.Equal("token", (await settings.OAuthBearer.Provider.GetTokenAsync(CancellationToken.None)).Value);
    }

    [Fact]
    public void Forced_keys_still_win_and_unowned_keys_pass_through()
    {
        var settings = Security("SaslSsl", "Plain");
        settings["KafkaClusters:Main:Producer:acks"] = "1";
        settings["KafkaClusters:Main:Producer:linger.ms"] = "100";
        settings["KafkaClusters:Main:Producer:ssl.certificate.location"] = "/certs/client.pem";

        var built = KafkaClientSettings.Build(Resolve(settings), OrderingMode.Strict);

        Assert.Equal("all", built.Producer.Get("acks"));
        Assert.Equal("0", built.Producer.Get("linger.ms"));
        Assert.Equal("true", built.Producer.Get("enable.idempotence"));
        Assert.Equal("/certs/client.pem", built.Producer.Get("ssl.certificate.location"));
        Assert.Equal("/certs/client.pem", built.Admin.Get("ssl.certificate.location"));
        Assert.Equal("sasl_ssl", built.Producer.Get("security.protocol"));
    }

    [Fact]
    public void Security_absent_builds_the_same_client_config_as_without_a_plan()
    {
        var producer = new Dictionary<string, string?>
        {
            ["KafkaClusters:Main:Producer:security.protocol"] = "sasl_ssl",
            ["KafkaClusters:Main:Producer:sasl.mechanisms"] = "PLAIN",
            ["KafkaClusters:Main:Producer:compression.type"] = "zstd",
        };
        var cluster = Resolve(producer);

        var resolved = KafkaClientSettings.Build(cluster, OrderingMode.None);
        var plain = KafkaClientSettings.Build(
            new KafkaClusterOptions
            {
                BootstrapServers = Bootstrap,
                Producer = new(StringComparer.Ordinal) { ["security.protocol"] = "sasl_ssl", ["sasl.mechanisms"] = "PLAIN", ["compression.type"] = "zstd" },
            },
            plan: null,
            OrderingMode.None);

        Assert.Null(cluster.SecurityPlan);
        Assert.Null(resolved.OAuthBearer);
        Assert.Equal(Entries(plain.Producer), Entries(resolved.Producer));
        Assert.Equal(Entries(plain.Admin), Entries(resolved.Admin));
        Assert.DoesNotContain(resolved.Producer, e => e.Key is "ssl.ca.location" or "enable.ssl.certificate.verification");
    }

    [Fact]
    public void Security_without_a_plan_is_refused()
    {
        var cluster = new KafkaClusterOptions { BootstrapServers = Bootstrap, Security = new KafkaSecurityOptions { Protocol = KafkaSecurityProtocol.Ssl } };

        Assert.Throws<InvalidOperationException>(() => KafkaClientSettings.Build(cluster, OrderingMode.None));
    }

    private static string[] Entries(ClientConfig config) => [.. config.Select(e => $"{e.Key}={e.Value}").Order(StringComparer.Ordinal)];
}
