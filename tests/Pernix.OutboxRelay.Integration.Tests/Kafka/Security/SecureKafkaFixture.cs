using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

[CollectionDefinition(Name)]
public sealed class SecureKafkaCollection : ICollectionFixture<SecureKafkaFixture>
{
    public const string Name = "SecureKafka";
}

public enum SecureListener
{
    OAuth,
    Plain,
    Tls,
}

public sealed class SecureKafkaFixture : IAsyncLifetime
{
    public const string PlainUser = "relay";

    private const ushort OAuthPort = 9092;
    private const ushort ControllerPort = 9093;
    private const ushort PlainPort = 9094;
    private const ushort TlsPort = 9095;
    private const ushort InternalPort = 9096;
    private const string StartScript = "/testcontainers.sh";

    private readonly IContainer container;

    public SecureKafkaFixture()
    {
        PlainPassword = $"plain-{Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16))}";
        container = new ContainerBuilder(KafkaFixture.Image)
            .WithPortBinding(OAuthPort, assignRandomHostPort: true)
            .WithPortBinding(PlainPort, assignRandomHostPort: true)
            .WithPortBinding(TlsPort, assignRandomHostPort: true)
            .WithPortBinding(InternalPort, assignRandomHostPort: true)
            .WithEnvironment("KAFKA_NODE_ID", "1")
            .WithEnvironment("KAFKA_PROCESS_ROLES", "broker,controller")
            .WithEnvironment("KAFKA_LISTENERS", $"OAUTH://0.0.0.0:{OAuthPort},CONTROLLER://0.0.0.0:{ControllerPort},PLAIN://0.0.0.0:{PlainPort},TLS://0.0.0.0:{TlsPort},INTERNAL://0.0.0.0:{InternalPort}")
            .WithEnvironment("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,OAUTH:SASL_SSL,PLAIN:SASL_SSL,TLS:SSL")
            .WithEnvironment("KAFKA_INTER_BROKER_LISTENER_NAME", "INTERNAL")
            .WithEnvironment("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .WithEnvironment("KAFKA_CONTROLLER_QUORUM_VOTERS", $"1@localhost:{ControllerPort}")
            .WithEnvironment("KAFKA_SSL_KEYSTORE_TYPE", "PEM")
            .WithEnvironment("KAFKA_LISTENER_NAME_OAUTH_SASL_ENABLED_MECHANISMS", "OAUTHBEARER")
            .WithEnvironment(
                "KAFKA_LISTENER_NAME_OAUTH_OAUTHBEARER_SASL_JAAS_CONFIG",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"admin\";")
            .WithEnvironment("KAFKA_LISTENER_NAME_OAUTH_OAUTHBEARER_CONNECTIONS_MAX_REAUTH_MS", "10000")
            .WithEnvironment("KAFKA_LISTENER_NAME_PLAIN_SASL_ENABLED_MECHANISMS", "PLAIN")
            .WithEnvironment(
                "KAFKA_LISTENER_NAME_PLAIN_PLAIN_SASL_JAAS_CONFIG",
                $"org.apache.kafka.common.security.plain.PlainLoginModule required user_{PlainUser}=\"{PlainPassword}\";")
            .WithEnvironment("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .WithEnvironment("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")
            .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .WithEntrypoint("/bin/sh", "-c")
            .WithCommand($"while [ ! -f {StartScript} ]; do sleep 0.1; done; exec {StartScript}")
            .WithStartupCallback((started, ct) => started.CopyAsync(
                Encoding.ASCII.GetBytes(Script(started)),
                StartScript,
                fileMode: UnixFileModes.UserRead | UnixFileModes.UserWrite | UnixFileModes.UserExecute | UnixFileModes.GroupRead | UnixFileModes.GroupExecute | UnixFileModes.OtherRead | UnixFileModes.OtherExecute,
                ct: ct))
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Kafka Server started"))
            .Build();
    }

    public TestCertificates Certificates { get; } = new();

    public string PlainPassword { get; }

    public string InternalBootstrapServers => Address(InternalPort);

    public string BootstrapServers(SecureListener listener) => Address(listener switch
    {
        SecureListener.OAuth => OAuthPort,
        SecureListener.Plain => PlainPort,
        SecureListener.Tls => TlsPort,
        _ => throw new ArgumentOutOfRangeException(nameof(listener), listener, null),
    });

    public async ValueTask InitializeAsync() => await container.StartBoundedAsync();

    public async ValueTask DisposeAsync()
    {
        await container.DisposeAsync();
        Certificates.Dispose();
    }

    public Task CreateTopicAsync(string name, IReadOnlyDictionary<string, string>? configs = null) =>
        KafkaFixture.CreateTopicAsync(InternalBootstrapServers, name, 1, configs);

    public Task<IReadOnlyList<Confluent.Kafka.ConsumeResult<byte[], byte[]>>> ConsumeAllAsync(string topic, int expected, TimeSpan timeout) =>
        KafkaFixture.ConsumeAllAsync(InternalBootstrapServers, topic, expected, timeout);

    private string Address(ushort port) => $"{container.Hostname}:{container.GetMappedPublicPort(port)}";

    // The broker certificate needs the host name and IP the client dials, known only once the container runs.
    private string Script(IContainer started)
    {
        var host = started.Hostname;
        var names = new List<string> { "localhost" };
        var addresses = new List<IPAddress> { IPAddress.Loopback };
        if (IPAddress.TryParse(host, out var hostAddress))
        {
            addresses.Add(hostAddress);
        }
        else
        {
            names.Add(host);
        }

        if (IPAddress.TryParse(started.IpAddress, out var containerAddress))
        {
            addresses.Add(containerAddress);
        }

        var (chain, key) = Certificates.IssueBroker(names, addresses);
        var advertised = string.Join(
            ',',
            $"OAUTH://{host}:{started.GetMappedPublicPort(OAuthPort)}",
            $"PLAIN://{host}:{started.GetMappedPublicPort(PlainPort)}",
            $"TLS://{host}:{started.GetMappedPublicPort(TlsPort)}",
            $"INTERNAL://{host}:{started.GetMappedPublicPort(InternalPort)}");
        return $"""
            #!/bin/sh
            export KAFKA_ADVERTISED_LISTENERS='{advertised}'
            export KAFKA_SSL_KEYSTORE_CERTIFICATE_CHAIN='{chain}'
            export KAFKA_SSL_KEYSTORE_KEY='{key}'
            exec /etc/kafka/docker/run

            """;
    }
}

internal sealed class SecureRelaySetup
{
    public const string Destination = "Events";
    public const string DeadLetterDestination = "DeadLetters";
    public const string TokenProviderName = "Test";
    public const string CredentialName = "Relay";

    private readonly string connectionString;
    private readonly Dictionary<string, string?> settings;

    private SecureRelaySetup(string connectionString, string schema, string outbox, string topic, string? deadLetterTopic, Dictionary<string, string?> settings)
    {
        this.connectionString = connectionString;
        this.settings = settings;
        Table = $"{schema}.outbox";
        Outbox = outbox;
        Topic = topic;
        DeadLetterTopic = deadLetterTopic;
    }

    public string Table { get; }

    public string Outbox { get; }

    public string Topic { get; }

    public string? DeadLetterTopic { get; }

    public TestUnsecuredJwtTokenProvider Tokens { get; } = new();

    public SecureLogCapture Logs { get; } = new();

    public static async Task<SecureRelaySetup> CreateAsync(
        PostgreSqlFixture postgres,
        SecureKafkaFixture kafka,
        SecureListener listener,
        string? caFile = null,
        TimeSpan? tokenLifetime = null,
        IReadOnlyDictionary<string, string>? topicConfigs = null,
        bool deadLetter = false)
    {
        var schema = await postgres.CreateOutboxAsync();
        var topic = KafkaFixture.NewTopic();
        await kafka.CreateTopicAsync(topic, topicConfigs);
        var outbox = RelayFactory.NewOutboxName();

        const string relay = "OutboxRelay:";
        const string cluster = relay + "KafkaClusters:Main:";
        var settings = new Dictionary<string, string?>
        {
            ["Logging:LogLevel:Default"] = "Trace",
            [relay + "ConnectionStrings:Main"] = postgres.ConnectionString,
            [cluster + "BootstrapServers"] = kafka.BootstrapServers(listener),
            [cluster + "Security:Tls:CaFile"] = caFile ?? kafka.Certificates.CaFile,
            [relay + "Destinations:0:Name"] = Destination,
            [relay + "Destinations:0:Transport"] = "Kafka",
            [relay + "Destinations:0:Kafka:Cluster"] = "Main",
            [relay + "Destinations:0:Kafka:Topic"] = topic,
            [relay + "Outboxes:0:Name"] = outbox,
            [relay + "Outboxes:0:Destination"] = Destination,
            [relay + "Outboxes:0:Database:Provider"] = "PostgreSql",
            [relay + "Outboxes:0:Database:Connection"] = "Main",
            [relay + "Outboxes:0:Database:Table"] = $"{schema}.outbox",
            [relay + "Outboxes:0:Ordering:Mode"] = "None",
            [relay + "Outboxes:0:Retry:InitialDelay"] = "00:00:01",
            [relay + "Outboxes:0:Retry:MaxDelay"] = "00:00:02",
        };

        switch (listener)
        {
            case SecureListener.OAuth:
                settings[cluster + "Security:Protocol"] = "SaslSsl";
                settings[cluster + "Security:Sasl:Mechanism"] = "OAuthBearer";
                settings[cluster + "Security:Sasl:TokenProvider"] = TokenProviderName;
                settings[relay + $"TokenProviders:{TokenProviderName}:Kind"] = TestUnsecuredJwtTokenProvider.KindName;
                if (tokenLifetime is { } lifetime)
                {
                    settings[relay + $"TokenProviders:{TokenProviderName}:{TestUnsecuredJwtTokenProvider.KindName}:Lifetime"] = lifetime.ToString("c", CultureInfo.InvariantCulture);
                }

                break;
            case SecureListener.Plain:
                settings[cluster + "Security:Protocol"] = "SaslSsl";
                settings[cluster + "Security:Sasl:Mechanism"] = "Plain";
                settings[cluster + "Security:Sasl:Credential"] = CredentialName;
                settings[relay + $"KafkaCredentials:{CredentialName}:Username"] = SecureKafkaFixture.PlainUser;
                settings[relay + $"KafkaCredentials:{CredentialName}:Password"] = kafka.PlainPassword;
                break;
            case SecureListener.Tls:
                settings[cluster + "Security:Protocol"] = "Ssl";
                break;
        }

        string? deadLetterTopic = null;
        if (deadLetter)
        {
            deadLetterTopic = KafkaFixture.NewTopic();
            await kafka.CreateTopicAsync(deadLetterTopic);
            settings[relay + "Destinations:1:Name"] = DeadLetterDestination;
            settings[relay + "Destinations:1:Transport"] = "Kafka";
            settings[relay + "Destinations:1:Kafka:Cluster"] = "Main";
            settings[relay + "Destinations:1:Kafka:Topic"] = deadLetterTopic;
            settings[relay + "Outboxes:0:DeadLetter:Destination"] = DeadLetterDestination;
            settings[relay + "Outboxes:0:Retry:MaxRetryAttempts"] = "1";
        }

        return new SecureRelaySetup(postgres.ConnectionString, schema, outbox, topic, deadLetterTopic, settings);
    }

    public RelayFactory Relay() => new RelayFactory()
        .WithRootSettings(settings)
        .WithServices(s =>
        {
            s.AddSingleton<ITokenProviderFactory>(Tokens);
            s.AddSingleton<ILoggerProvider>(Logs);
        });

    public async Task<long> InsertAsync(byte[]? key, byte[] payload, IReadOnlyDictionary<string, string>? headers = null)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand($"INSERT INTO {Table} (message_key, payload, headers) VALUES (@key, @payload, @headers::jsonb) RETURNING id", connection);
        command.Parameters.Add(new NpgsqlParameter("key", NpgsqlTypes.NpgsqlDbType.Bytea) { Value = (object?)key ?? DBNull.Value });
        command.Parameters.AddWithValue("payload", payload);
        command.Parameters.AddWithValue("headers", JsonSerializer.Serialize(headers ?? new Dictionary<string, string>()));
        return (long)(await command.ExecuteScalarAsync())!;
    }

    public Task<long> InsertTagAsync(int tag) =>
        InsertAsync(Encoding.UTF8.GetBytes($"k{tag}"), Encoding.UTF8.GetBytes(tag.ToString(CultureInfo.InvariantCulture)));

    public async Task<long> CountAsync()
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand($"SELECT count(*) FROM {Table}", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    public async Task<long> CountChargedAsync()
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand($"SELECT count(*) FROM {Table} WHERE retry_count > 0 OR last_error IS NOT NULL", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    // None may redeliver after a timed-out send, so collect until every tag is seen.
    public async Task<IReadOnlySet<int>> ConsumeDistinctTagsAsync(SecureKafkaFixture kafka, int total, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        var expected = total;
        while (true)
        {
            var records = await kafka.ConsumeAllAsync(Topic, expected, deadline - DateTime.UtcNow);
            var tags = records.Select(r => int.Parse(Encoding.UTF8.GetString(r.Message.Value), CultureInfo.InvariantCulture)).ToList();
            var distinct = tags.ToHashSet();
            if (distinct.Count >= total || DateTime.UtcNow >= deadline)
            {
                return distinct;
            }

            expected = tags.Count + total - distinct.Count;
        }
    }

    private async Task<NpgsqlConnection> OpenAsync()
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }
}
