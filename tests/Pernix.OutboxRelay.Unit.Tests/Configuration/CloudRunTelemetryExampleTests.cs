using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Credentials.Google;
using Pernix.OutboxRelay.Destination.Kafka;
using Pernix.OutboxRelay.Host.Telemetry;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Configuration;

// Loads the docs/runbook.md § 2g relay.env.yaml block as Cloud Run passes it: one env var per key, "__" read as ":".
public sealed class CloudRunTelemetryExampleTests
{
    private const string Marker = "```yaml\n# relay.env.yaml (Google Cloud Observability)\n";
    private const string ManagedKafkaMarker = "```yaml\n# relay.env.yaml\n";
    private const string ProjectId = "orders-prod";
    private static readonly string RunbookPath = Path.Combine(RepositoryRoot(), "docs", "runbook.md");

    private static readonly Dictionary<string, string> Placeholders = new(StringComparer.Ordinal)
    {
        ["<PROJECT_ID>"] = ProjectId,
        ["<version>"] = "1.3.0",
        ["<cluster-id>"] = "main",
        ["<region>"] = "europe-west1",
        ["<topic>"] = "orders.events",
        ["<dead-letter-topic>"] = "orders.events.dlq",
    };

    [Fact]
    public void Env_file_binds_and_validates_with_no_failures()
    {
        var configuration = LoadEnvFile();
        var relay = new RelayConfiguration(configuration.GetSection(RelayConfiguration.SectionName));
        using var services = ImageServices(relay);
        var tokenProviders = services.GetRequiredService<TokenProviderSection>();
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
        Assert.Empty(new OtlpAuthorizationValidator(configuration, tokenProviders).Validate(relay.Section));
        Assert.Empty(failures);
    }

    [Fact]
    public void Exporter_targets_the_Telemetry_API_with_project_attribution_and_the_GoogleCloudTelemetry_provider()
    {
        var configuration = LoadEnvFile();
        var relay = new RelayConfiguration(configuration.GetSection(RelayConfiguration.SectionName));
        using var services = ImageServices(relay);
        var tokenProviders = services.GetRequiredService<TokenProviderSection>();

        Assert.Equal("https://telemetry.googleapis.com", configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]);
        Assert.Equal("http/protobuf", configuration["OTEL_EXPORTER_OTLP_PROTOCOL"]);
        var attributes = configuration["OTEL_RESOURCE_ATTRIBUTES"]!.Split(',', StringSplitOptions.TrimEntries);
        Assert.Contains($"gcp.project_id={ProjectId}", attributes);
        Assert.Null(configuration["OTEL_EXPORTER_OTLP_HEADERS"]);

        Assert.Equal("telemetry", configuration[OtlpAuthorizationValidator.ReferenceKey]);
        Assert.Equal(GoogleCloudTelemetryTokenProviderFactory.KindName, configuration["OutboxRelay:TokenProviders:telemetry:Kind"]);
        var created = Assert.IsType<CachedTokenProvider>(tokenProviders.Get("telemetry"));
        Assert.IsType<GoogleCloudTelemetryTokenProvider>(created.Inner);
    }

    [Fact]
    public void Env_file_is_the_managed_kafka_env_file_plus_the_telemetry_lines()
    {
        var telemetry = ReadEnvFile(Marker);
        var managedKafka = ReadEnvFile(ManagedKafkaMarker);

        Assert.Equal(
            new[]
            {
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "OTEL_EXPORTER_OTLP_PROTOCOL",
                "OTEL_RESOURCE_ATTRIBUTES",
                "OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider",
                "OutboxRelay__TokenProviders__telemetry__Kind",
            },
            telemetry.Keys.Except(managedKafka.Keys).Order(StringComparer.Ordinal));
        Assert.Empty(managedKafka.Keys.Except(telemetry.Keys));
        Assert.All(
            managedKafka,
            entry => Assert.Equal(entry.Value.Replace("<project>", "<PROJECT_ID>", StringComparison.Ordinal), telemetry[entry.Key]));
        Assert.All(telemetry.Keys, key => Assert.DoesNotContain('.', key));
    }

    private static ServiceProvider ImageServices(RelayConfiguration relay) =>
        new ServiceCollection()
            .AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance)
            .AddSingleton(relay)
            .AddGoogleCredentials()
            .BuildServiceProvider();

    private static IConfigurationRoot LoadEnvFile()
    {
        var entries = ReadEnvFile(Marker).ToDictionary(
            e => e.Key.Replace("__", ":", StringComparison.Ordinal),
            e => (string?)Placeholders.Aggregate(e.Value, (value, p) => value.Replace(p.Key, p.Value, StringComparison.Ordinal)),
            StringComparer.Ordinal);
        Assert.All(entries, e => Assert.DoesNotContain('<', e.Value!));

        return new ConfigurationBuilder().AddInMemoryCollection(entries).Build();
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
