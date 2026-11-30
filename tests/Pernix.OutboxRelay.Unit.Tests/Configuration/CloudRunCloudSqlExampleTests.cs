using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Credentials.Google;
using Pernix.OutboxRelay.Destination.Kafka;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Configuration;

// Loads the docs/runbook.md § 2f relay.env.yaml block as Cloud Run passes it: one env var per key, "__" read as ":".
public sealed class CloudRunCloudSqlExampleTests : IDisposable
{
    private const string Marker = "```yaml\n# relay.env.yaml (Cloud SQL)\n";
    private const string ManagedKafkaMarker = "```yaml\n# relay.env.yaml\n";
    private const string MountedServerCa = "/etc/relay/cloudsql/server-ca.pem";
    private const string ConnectionKey = "OutboxRelay__ConnectionStrings__Main";
    private static readonly string RunbookPath = Path.Combine(RepositoryRoot(), "docs", "runbook.md");

    // --set-secrets mounts the server CA at MountedServerCa on Cloud Run. The test points Root Certificate at a temp file.
    private readonly string serverCa = Path.GetTempFileName();

    public void Dispose() => File.Delete(serverCa);

    [Fact]
    public void Env_file_binds_and_validates_with_no_failures()
    {
        var relay = new RelayConfiguration(LoadEnvFile().GetSection(RelayConfiguration.SectionName));
        using var tokenProviders = ImageTokenProviders(relay);
        var kafka = new KafkaClusterSection(relay, new KafkaCredentialSection(relay), tokenProviders);
        using var provider = new PostgreSqlOutboxStoreProvider(relay, tokenProviders);

        var failures = RelayConfigurationValidator.Validate(
            RelayOptionsBinder.Bind(relay.Section),
            relay.Section.GetConnectionString,
            new Dictionary<string, IOutboxStoreProvider>(StringComparer.OrdinalIgnoreCase) { [provider.Name] = provider },
            new DestinationFactoryResolver([new KafkaDestinationFactory(NullLoggerFactory.Instance, kafka)]));

        Assert.Empty(tokenProviders.Validate(relay.Section));
        Assert.Empty(kafka.Validate(relay.Section));
        Assert.Empty(failures);
    }

    [Fact]
    public void Outbox_logs_in_with_the_GoogleCloudSql_token_over_VerifyCA_and_no_password()
    {
        var configuration = LoadEnvFile();
        var relay = new RelayConfiguration(configuration.GetSection(RelayConfiguration.SectionName));
        using var tokenProviders = ImageTokenProviders(relay);

        var outbox = Assert.Single(RelayOptionsBinder.Bind(relay.Section).Outboxes);
        Assert.Equal("CloudSql", outbox.Database!.PasswordTokenProvider);
        Assert.Equal(GoogleCloudSqlTokenProviderFactory.KindName, configuration["OutboxRelay:TokenProviders:CloudSql:Kind"]);
        var created = Assert.IsType<CachedTokenProvider>(tokenProviders.Get("CloudSql"));
        Assert.IsType<GoogleCloudSqlTokenProvider>(created.Inner);

        var connection = new NpgsqlConnectionStringBuilder(relay.Section.GetConnectionString("Main"));
        Assert.Equal(SslMode.VerifyCA, connection.SslMode);
        Assert.Equal(serverCa, connection.RootCertificate);
        Assert.True(string.IsNullOrEmpty(connection.Password));
        Assert.True(string.IsNullOrEmpty(connection.Username));
    }

    [Fact]
    public void Env_file_is_the_managed_kafka_env_file_plus_the_three_cloud_sql_lines()
    {
        var cloudSql = ReadEnvFile(Marker);
        var managedKafka = ReadEnvFile(ManagedKafkaMarker);

        Assert.Equal(
            new[] { ConnectionKey, "OutboxRelay__Outboxes__0__Database__PasswordTokenProvider", "OutboxRelay__TokenProviders__CloudSql__Kind" },
            cloudSql.Keys.Except(managedKafka.Keys).Order(StringComparer.Ordinal));
        Assert.Empty(managedKafka.Keys.Except(cloudSql.Keys));
        Assert.All(managedKafka, entry => Assert.Equal(entry.Value, cloudSql[entry.Key]));
        Assert.Contains($"Root Certificate={MountedServerCa}", cloudSql[ConnectionKey], StringComparison.Ordinal);
        Assert.All(cloudSql.Keys, key => Assert.DoesNotContain('.', key));
    }

    private static TokenProviderSection ImageTokenProviders(RelayConfiguration relay) =>
        new(
            relay,
            [
                new GoogleManagedKafkaTokenProviderFactory(NullLoggerFactory.Instance, TimeProvider.System),
                new GoogleCloudSqlTokenProviderFactory(NullLoggerFactory.Instance, TimeProvider.System),
            ],
            TimeProvider.System);

    private IConfigurationRoot LoadEnvFile()
    {
        var entries = ReadEnvFile(Marker);
        entries[ConnectionKey] = entries[ConnectionKey]
            .Replace("<private-ip>", "10.20.0.3", StringComparison.Ordinal)
            .Replace("<db>", "orders", StringComparison.Ordinal)
            .Replace(MountedServerCa, serverCa, StringComparison.Ordinal);

        return new ConfigurationBuilder()
            .AddInMemoryCollection(entries.Select(e => KeyValuePair.Create(e.Key.Replace("__", ":", StringComparison.Ordinal), (string?)e.Value)))
            .Build();
    }

    // Flat "KEY: value" lines only, the form gcloud --env-vars-file takes. Comments and blank lines are skipped.
    private static Dictionary<string, string> ReadEnvFile(string marker)
    {
        var runbook = File.ReadAllText(RunbookPath).ReplaceLineEndings("\n");
        var start = runbook.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(start >= 0, $"docs/runbook.md: yaml fence starting with '{marker.Split('\n')[1]}' not found.");
        start += marker.Length;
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
