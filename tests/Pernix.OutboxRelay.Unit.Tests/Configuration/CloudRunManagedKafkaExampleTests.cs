using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Credentials.Google;
using Pernix.OutboxRelay.Destination.Kafka;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Configuration;

// Loads the docs/runbook.md § 2e relay.env.yaml block as Cloud Run passes it: one env var per key, "__" read as ":".
public sealed class CloudRunManagedKafkaExampleTests
{
    private const string Marker = "```yaml\n# relay.env.yaml\n";
    private static readonly string RunbookPath = Path.Combine(RepositoryRoot(), "docs", "runbook.md");

    [Fact]
    public void Env_file_binds_and_validates_with_no_failures()
    {
        var relay = new RelayConfiguration(LoadEnvFile().GetSection(RelayConfiguration.SectionName));
        using var tokenProviders = GoogleTokenProviders(relay);
        var kafka = new KafkaClusterSection(relay, new KafkaCredentialSection(relay), tokenProviders);
        var provider = new PostgreSqlOutboxStoreProvider(relay);

        // --set-secrets supplies the connection string on Cloud Run, never the env file.
        var failures = RelayConfigurationValidator.Validate(
            RelayOptionsBinder.Bind(relay.Section),
            name => name == "Main" ? "Host=outbox-db;Database=app;Username=outbox_relay" : null,
            new Dictionary<string, IOutboxStoreProvider>(StringComparer.OrdinalIgnoreCase) { [provider.Name] = provider },
            new DestinationFactoryResolver([new KafkaDestinationFactory(NullLoggerFactory.Instance, kafka)]));

        Assert.Empty(tokenProviders.Validate(relay.Section));
        Assert.Empty(kafka.Validate(relay.Section));
        Assert.Empty(failures);
        Assert.Null(relay.Section.GetConnectionString("Main"));
    }

    [Fact]
    public void Cluster_plan_is_SaslSsl_OAuthBearer_over_the_GoogleManagedKafka_provider_with_system_CAs()
    {
        var configuration = LoadEnvFile();
        var relay = new RelayConfiguration(configuration.GetSection(RelayConfiguration.SectionName));
        using var tokenProviders = GoogleTokenProviders(relay);
        var kafka = new KafkaClusterSection(relay, new KafkaCredentialSection(relay), tokenProviders);

        Assert.True(kafka.TryGet("Main", out var cluster));
        Assert.Equal(KafkaSecurityProtocol.SaslSsl, cluster.Security!.Protocol);
        Assert.Equal(KafkaSaslMechanism.OAuthBearer, cluster.Security.Sasl!.Mechanism);
        Assert.Null(cluster.Security.Tls);
        Assert.EndsWith(":9092", cluster.BootstrapServers, StringComparison.Ordinal);

        var plan = cluster.SecurityPlan!;
        var keys = plan.Keys.ToDictionary(k => k.Key, k => k.Value, StringComparer.Ordinal);
        Assert.Equal("sasl_ssl", keys["security.protocol"]);
        Assert.Equal("OAUTHBEARER", keys["sasl.mechanism"]);
        Assert.Equal("probe", keys["ssl.ca.location"]);
        Assert.Equal("Gcp", plan.OAuthBearer!.ProviderName);

        Assert.Equal(GoogleManagedKafkaTokenProviderFactory.KindName, configuration["OutboxRelay:TokenProviders:Gcp:Kind"]);
        var created = Assert.IsType<CachedTokenProvider>(tokenProviders.Get("Gcp"));
        Assert.IsType<GoogleManagedKafkaTokenProvider>(created.Inner);
    }

    [Fact]
    public void Env_file_keys_are_dot_free_and_relay_settings_sit_under_OutboxRelay()
    {
        var entries = ReadEnvFile();

        Assert.NotEmpty(entries);
        Assert.All(entries.Keys, key => Assert.DoesNotContain('.', key));
        Assert.All(
            entries.Keys.Where(key => !key.StartsWith("OutboxRelay__", StringComparison.Ordinal)),
            key => Assert.Contains(key, new[] { "SERVICE_VERSION", "HostOptions__ShutdownTimeout" }));
    }

    private static TokenProviderSection GoogleTokenProviders(RelayConfiguration relay) =>
        new(relay, [new GoogleManagedKafkaTokenProviderFactory(NullLoggerFactory.Instance, TimeProvider.System)], TimeProvider.System);

    private static IConfigurationRoot LoadEnvFile() =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(ReadEnvFile().Select(e => KeyValuePair.Create(e.Key.Replace("__", ":", StringComparison.Ordinal), (string?)e.Value)))
            .Build();

    // Flat "KEY: value" lines only, the form gcloud --env-vars-file takes. Comments and blank lines are skipped.
    private static Dictionary<string, string> ReadEnvFile()
    {
        var runbook = File.ReadAllText(RunbookPath).ReplaceLineEndings("\n");
        var start = runbook.IndexOf(Marker, StringComparison.Ordinal);
        Assert.True(start >= 0, "docs/runbook.md: yaml fence starting with '# relay.env.yaml' not found.");
        start += Marker.Length;
        var end = runbook.IndexOf("```", start, StringComparison.Ordinal);
        Assert.True(end > start, "docs/runbook.md: unterminated relay.env.yaml fence.");

        var entries = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var raw in runbook[start..end].Split('\n'))
        {
            var line = raw.Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }

            var colon = line.IndexOf(": ", StringComparison.Ordinal);
            Assert.True(colon > 0, $"relay.env.yaml: line is not 'KEY: value': {line}");
            var value = line[(colon + 2)..].Trim();
            Assert.True(value.Length >= 2 && value[0] == '"' && value[^1] == '"', $"relay.env.yaml: value is not quoted: {line}");
            Assert.True(entries.TryAdd(line[..colon], value[1..^1]), $"relay.env.yaml: duplicate key: {line[..colon]}");
        }

        return entries;
    }

    private static string RepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "OutboxRelay.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new InvalidOperationException($"OutboxRelay.slnx not found above {AppContext.BaseDirectory}.");
    }
}
