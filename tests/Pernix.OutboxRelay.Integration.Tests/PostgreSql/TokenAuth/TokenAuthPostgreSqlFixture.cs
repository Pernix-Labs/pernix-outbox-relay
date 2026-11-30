using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Net;
using System.Net.Http;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Diagnostics;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Integration.Tests.Http;
using TestCertificates = Pernix.OutboxRelay.Integration.Tests.Kafka.Security.TestCertificates;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

[CollectionDefinition(Name)]
public sealed class TokenAuthCollection : ICollectionFixture<TokenAuthPostgreSqlFixture>
{
    public const string Name = "PostgreSQL token auth";
}

// Own container, TLS off: SSL Mode=Prefer against a TLS server makes Npgsql ask the provider twice per failed open.
public class TokenAuthPostgreSqlFixture : IAsyncLifetime
{
    public const string Role = "relay_token";

    private readonly PostgreSqlContainer container = TestContainer.PostgreSql("postgres:17.11").Build();

    protected virtual bool Tls => false;

    public TestCertificates Certificates { get; } = new();

    public string AdminConnectionString => container.GetConnectionString();

    public string Host => container.Hostname;

    public int Port => container.GetMappedPublicPort(PostgreSqlBuilder.PostgreSqlPort);

    public string TokenConnectionString(string? extra = null)
    {
        var builder = new NpgsqlConnectionStringBuilder { Host = Host, Port = Port, Database = new NpgsqlConnectionStringBuilder(AdminConnectionString).Database };
        return extra is null ? builder.ConnectionString : $"{builder.ConnectionString};{extra}";
    }

    public async ValueTask InitializeAsync()
    {
        await container.StartBoundedAsync();
        await ExecuteAsync($"CREATE ROLE {Role} LOGIN PASSWORD '{NewPassword()}'; GRANT pg_monitor TO {Role};");
        if (Tls)
        {
            await EnableTlsAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await container.DisposeAsync();
        Certificates.Dispose();
    }

    public static string NewPassword() => $"pw-{Guid.NewGuid():N}";

    public Task SetPasswordAsync(string password) => ExecuteAsync($"ALTER ROLE {Role} PASSWORD '{password}'");

    public async Task<string> CreateOutboxAsync()
    {
        var schema = PostgreSqlFixture.NewSchema();
        await PostgreSqlFixture.CreateOutboxSchemaAsync(AdminConnectionString, schema);
        await ExecuteAsync($"GRANT USAGE ON SCHEMA {schema} TO {Role}; GRANT SELECT, UPDATE, DELETE ON {schema}.outbox TO {Role};");
        return schema;
    }

    public async Task<int?> FindLockHolderPidAsync(string qualifiedTable)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand(
            """
            SELECT pid FROM pg_locks
            WHERE locktype = 'advisory' AND granted
              AND classid = hashtext('outbox-relay')::oid
              AND objid = hashtext(@table)::oid
              AND objsubid = 2
            """,
            connection);
        command.Parameters.AddWithValue("table", qualifiedTable);
        return await command.ExecuteScalarAsync() is int pid ? pid : null;
    }

    public async Task<(string User, bool Ssl)> BackendAsync(int pid)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT a.usename, coalesce(s.ssl, false) FROM pg_stat_activity a LEFT JOIN pg_stat_ssl s ON s.pid = a.pid WHERE a.pid = @pid",
            connection);
        command.Parameters.AddWithValue("pid", pid);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), $"backend {pid} not found");
        return (reader.GetString(0), reader.GetBoolean(1));
    }

    public async Task TerminateAsync(int pid)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand("SELECT pg_terminate_backend(@pid, 5000)", connection);
        command.Parameters.AddWithValue("pid", pid);
        await command.ExecuteScalarAsync();
    }

    public async Task<long> InsertAsync(string table)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand($"INSERT INTO {table} (message_key, payload, headers) VALUES (NULL, '\\x7b7d'::bytea, '{{}}'::jsonb) RETURNING id", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    public async Task<long> CountAsync(string table)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand($"SELECT count(*) FROM {table}", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<NpgsqlConnection> OpenAsync()
    {
            var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(AdminConnectionString) { SslMode = SslMode.Disable, Pooling = false }.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    // Written by the exec user (postgres) with mode 0600, as the server requires for the key.
    private async Task EnableTlsAsync()
    {
        IPAddress[] addresses = IPAddress.TryParse(Host, out var hostAddress) ? [IPAddress.Loopback, hostAddress] : [IPAddress.Loopback];
        Certificates.IssueBroker(["localhost", Host], addresses);
        var certificate = await File.ReadAllTextAsync(Path.Combine(Certificates.Directory, "broker-chain.pem"));
        var key = await File.ReadAllTextAsync(Path.Combine(Certificates.Directory, "broker-key.pem"));

        var write = await container.ExecAsync(
        [
            "bash", "-c",
            "set -e; d=\"$PGDATA/tls\"; mkdir -p \"$d\"; printf '%s' \"$1\" > \"$d/server.crt\"; umask 077; printf '%s' \"$2\" > \"$d/server.key\"; chmod 600 \"$d/server.key\"; stat -c '%U %a' \"$d/server.key\"",
            "_", certificate, key,
        ]);
        Assert.True(write.ExitCode == 0, $"writing TLS files failed: {write.Stderr}");
        Assert.Equal("postgres 600", write.Stdout.Trim());

        await ExecuteAsync(
            """
            ALTER SYSTEM SET ssl_cert_file = 'tls/server.crt';
            ALTER SYSTEM SET ssl_key_file = 'tls/server.key';
            ALTER SYSTEM SET ssl = on;
            """);
        await ExecuteAsync("SELECT pg_reload_conf()");

        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand("SHOW ssl", connection);
        var deadline = Stopwatch.StartNew();
        while ((string?)await command.ExecuteScalarAsync() != "on")
        {
            Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10), "ssl not on after reload");
            await Task.Delay(100);
        }
    }
}

public sealed class TokenAuthTlsPostgreSqlFixture : TokenAuthPostgreSqlFixture
{
    protected override bool Tls => true;
}

internal sealed class TokenAuthRelay : IAsyncDisposable
{
    public const string TokenProviderName = "Db";
    public const int DatabaseUnreachable = 104;
    public const int DatabaseReachable = 105;

    public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private readonly TokenAuthPostgreSqlFixture postgres;
    private readonly HttpTestEndpoint endpoint;
    private readonly List<long> inserted = [];

    private TokenAuthRelay(TokenAuthPostgreSqlFixture postgres, HttpTestEndpoint endpoint, string schema, string password)
    {
        this.postgres = postgres;
        this.endpoint = endpoint;
        Table = $"{schema}.outbox";
        Tokens = new TestPasswordTokenProvider(password, TokenAuthPostgreSqlFixture.Role);
        Settings = new Dictionary<string, string?>
        {
            ["OutboxRelay:ConnectionStrings:Main"] = postgres.TokenConnectionString(),
            ["OutboxRelay:TokenProviders:" + TokenProviderName + ":Kind"] = TestPasswordTokenProvider.KindName,
            ["OutboxRelay:Destinations:0:Name"] = RelayFactory.DestinationName,
            ["OutboxRelay:Destinations:0:Transport"] = "Http",
            ["OutboxRelay:Destinations:0:Http:Url"] = endpoint.Url("/rows/{id}"),
            ["OutboxRelay:Outboxes:0:Name"] = Outbox,
            ["OutboxRelay:Outboxes:0:Destination"] = RelayFactory.DestinationName,
            ["OutboxRelay:Outboxes:0:Database:Provider"] = "PostgreSql",
            ["OutboxRelay:Outboxes:0:Database:Connection"] = "Main",
            ["OutboxRelay:Outboxes:0:Database:Table"] = Table,
            ["OutboxRelay:Outboxes:0:Database:PasswordTokenProvider"] = TokenProviderName,
            ["OutboxRelay:Outboxes:0:Ordering:Mode"] = "None",
            ["OutboxRelay:Outboxes:0:Polling:Interval"] = "00:00:00.200",
            ["OutboxRelay:Outboxes:0:Retry:InitialDelay"] = "00:00:01",
            ["OutboxRelay:Outboxes:0:Retry:MaxDelay"] = "00:00:02",
        };
    }

    public string Outbox { get; } = RelayFactory.NewOutboxName();

    public string Table { get; }

    public TestPasswordTokenProvider Tokens { get; }

    public RelayLogCapture Logs { get; } = new();

    public Dictionary<string, string?> Settings { get; }

    public IReadOnlyList<long> Inserted => inserted;

    public static async Task<TokenAuthRelay> CreateAsync(TokenAuthPostgreSqlFixture postgres)
    {
        var password = TokenAuthPostgreSqlFixture.NewPassword();
        await postgres.SetPasswordAsync(password);
        var schema = await postgres.CreateOutboxAsync();
        var endpoint = await HttpTestEndpoint.StartAsync();
        return new TokenAuthRelay(postgres, endpoint, schema, password);
    }

    public string ConnectionString
    {
        set => Settings["OutboxRelay:ConnectionStrings:Main"] = value;
    }

    public RelayFactory Relay() => new RelayFactory()
        .WithRootSettings(Settings)
        .WithServices(s =>
        {
            s.AddSingleton<ITokenProviderFactory>(Tokens);
            s.AddSingleton<ILoggerProvider>(Logs);
        });

    public static OutboxRuntimeStatus StatusOf(RelayFactory relay) =>
        relay.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();

    public async Task InsertAsync(int count = 1)
    {
        for (var i = 0; i < count; i++)
        {
            inserted.Add(await postgres.InsertAsync(Table));
        }
    }

    public IReadOnlySet<long> Delivered =>
        endpoint.Requests.Select(r => long.Parse(r.Path["/rows/".Length..], CultureInfo.InvariantCulture)).ToHashSet();

    public Task<bool> AllDeliveredAsync() =>
        LeadershipTests.EventuallyAsync(async () => Delivered.IsSupersetOf(inserted) && await postgres.CountAsync(Table) == 0, Timeout);

    public Task<int?> LockHolderAsync() => postgres.FindLockHolderPidAsync(Table);

    public async Task<int> LeaderPidAsync()
    {
        int? pid = null;
        Assert.True(await LeadershipTests.EventuallyAsync(async () => (pid = await LockHolderAsync()) is not null, Timeout), "no lock holder");
        return pid!.Value;
    }

    public IReadOnlyList<LogEntry> Events(int eventId) =>
        [.. Logs.Entries.Where(e => e.EventId == eventId && e.State.GetValueOrDefault("Outbox") == Outbox)];

    public Task<bool> LoggedAsync(int eventId, int count = 1) =>
        LeadershipTests.EventuallyAsync(() => Events(eventId).Count >= count, Timeout);

    public Task WaitForStaleTokenAsync() => Task.Delay(Tokens.Lifetime, TestContext.Current.CancellationToken);

    public static async Task<HttpStatusCode> StatusAsync(HttpClient client, string path)
    {
        using var response = await client.GetAsync(path, TestContext.Current.CancellationToken);
        return response.StatusCode;
    }

    public static Task<bool> EventuallyStatusAsync(HttpClient client, string path, HttpStatusCode expected) =>
        LeadershipTests.EventuallyAsync(async () => await StatusAsync(client, path) == expected, Timeout);

    public IEnumerable<string> Secrets => Tokens.Issued.Append(Tokens.Value).Distinct();

    public async ValueTask DisposeAsync() => await endpoint.DisposeAsync();
}

internal sealed class OutboxGauges : IDisposable
{
    public const string Pending = "outbox.pending";

    private readonly MeterListener listener = new();
    private readonly Lock gate = new();
    private readonly string outbox;
    private Dictionary<string, List<double>> values = [];

    public OutboxGauges(string outbox)
    {
        this.outbox = outbox;
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == RelayDiagnostics.Name && instrument.Name is LeaderGauge.InstrumentName or Pending)
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<int>((i, v, tags, _) => Add(i, v, tags));
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) => Add(i, v, tags));
        listener.SetMeasurementEventCallback<double>((i, v, tags, _) => Add(i, v, tags));
        listener.Start();
    }

    public IReadOnlyList<double> Read(string instrument)
    {
        lock (gate)
        {
            values = [];
            listener.RecordObservableInstruments();
            return values.TryGetValue(instrument, out var series) ? [.. series] : [];
        }
    }

    public void Dispose() => listener.Dispose();

    private void Add(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        foreach (var tag in tags)
        {
            if (tag.Key == "outbox" && Equals(tag.Value, outbox))
            {
                if (!values.TryGetValue(instrument.Name, out var series))
                {
                    values[instrument.Name] = series = [];
                }

                series.Add(value);
            }
        }
    }
}
