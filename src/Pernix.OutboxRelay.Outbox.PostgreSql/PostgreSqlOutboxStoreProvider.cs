using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;

[assembly: InternalsVisibleTo("Pernix.OutboxRelay.Unit.Tests")]
[assembly: InternalsVisibleTo("Pernix.OutboxRelay.Integration.Tests")]
[assembly: InternalsVisibleTo("Pernix.OutboxRelay.Benchmarks")]

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

public sealed class PostgreSqlOutboxStoreProvider : IOutboxStoreProvider, IAsyncDisposable, IDisposable
{
    public const string ProviderName = "PostgreSql";

    private static readonly IReadOnlySet<OrderingMode> Modes =
        new[] { OrderingMode.None, OrderingMode.PerKey, OrderingMode.Strict }.ToFrozenSet();

    private readonly ConcurrentDictionary<TableIdentity, string> tableOwners = new();
    private readonly ConcurrentDictionary<LockKeyIdentity, string> lockKeyOwners = new();
    private readonly RelayConfiguration configuration;
    private readonly TokenProviderSection tokenProviders;
    private readonly List<PostgreSqlDataSources> dataSources = [];
    private readonly Lock sync = new();
    private bool disposed;

    public PostgreSqlOutboxStoreProvider(RelayConfiguration configuration)
        : this(configuration, new TokenProviderSection(configuration, [], TimeProvider.System))
    {
    }

    public PostgreSqlOutboxStoreProvider(RelayConfiguration configuration, TokenProviderSection tokenProviders)
    {
        this.configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        this.tokenProviders = tokenProviders ?? throw new ArgumentNullException(nameof(tokenProviders));
    }

    public string Name => ProviderName;

    public IReadOnlySet<OrderingMode> SupportedModes => Modes;

    public IReadOnlyList<string> ValidateDatabase(OutboxOptions outbox, string path, string? connectionString)
    {
        ArgumentNullException.ThrowIfNull(outbox);

        var tokenProvider = outbox.Database?.PasswordTokenProvider;
        if (string.IsNullOrWhiteSpace(tokenProvider))
        {
            return [];
        }

        var failures = new List<string>();
        PostgreSqlPasswordTokenValidator.Validate(path, tokenProvider, connectionString, tokenProviders, failures);
        return failures;
    }

    public IOutboxStore CreateStore(OutboxOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var name = options.Name ?? throw new InvalidOperationException("Outbox Name is required.");
        var table = options.Database?.Table ?? throw new InvalidOperationException($"Outboxes[{name}].Database.Table is required.");
        var connectionName = options.Database.Connection
            ?? throw new InvalidOperationException($"Outboxes[{name}].Database.Connection is required.");

        var configured = configuration.Section.GetConnectionString(connectionName);
        if (string.IsNullOrEmpty(configured))
        {
            throw new InvalidOperationException($"Outboxes[{name}].Database.Connection: connection '{connectionName}' is not configured.");
        }

        string session;
        string validation;
        string stats;
        try
        {
            session = PostgreSqlConnectionStrings.ForSession(configured);
            validation = PostgreSqlConnectionStrings.ForValidation(configured);
            stats = PostgreSqlConnectionStrings.ForStats(configured, name);
        }
        catch (Exception)
        {
            // Npgsql's parse errors quote fragments of the string, which may hold secrets. No inner exception.
            throw new OutboxValidationException($"Outboxes[{name}].Database.Connection: connection string is not valid");
        }

        var mode = options.Ordering?.Mode ?? throw new InvalidOperationException($"Outboxes[{name}].Ordering.Mode is required.");

        var tokenProvider = options.Database.PasswordTokenProvider;
        var password = string.IsNullOrWhiteSpace(tokenProvider)
            ? null
            : new PostgreSqlPasswordCallback(tokenProvider, tokenProviders.Get(tokenProvider));

        lock (sync)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            var created = new PostgreSqlDataSources(session, validation, stats, password);
            dataSources.Add(created);
            return new PostgreSqlOutboxStore(name, table, mode, created, tableOwners, lockKeyOwners);
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var created in TakeDataSources())
        {
            await created.DisposeAsync().ConfigureAwait(false);
        }
    }

    // The container disposes synchronously when its owner calls Dispose, so both paths are supported.
    public void Dispose()
    {
        foreach (var created in TakeDataSources())
        {
            created.Dispose();
        }
    }

    private PostgreSqlDataSources[] TakeDataSources()
    {
        lock (sync)
        {
            if (disposed)
            {
                return [];
            }

            disposed = true;
            PostgreSqlDataSources[] taken = [.. dataSources];
            dataSources.Clear();
            return taken;
        }
    }
}
