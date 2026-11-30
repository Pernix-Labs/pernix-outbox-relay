using Pernix.OutboxRelay.Core.Abstractions;
using Npgsql;

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

internal sealed class PostgreSqlDataSources : IAsyncDisposable, IDisposable
{
    private const string NoPrincipalReason = "reported no principal; set Username in the connection string";

    private readonly string sessionConnectionString;
    private readonly string validationConnectionString;
    private readonly string statsConnectionString;
    private readonly PostgreSqlPasswordCallback? password;
    private readonly SemaphoreSlim gate = new(1, 1);
    private Built? built;
    private int buildCount;
    private int lazyBuildCount;
    private int disposed;

    public PostgreSqlDataSources(string session, string validation, string stats, PostgreSqlPasswordCallback? password = null)
    {
        sessionConnectionString = session ?? throw new ArgumentNullException(nameof(session));
        validationConnectionString = validation ?? throw new ArgumentNullException(nameof(validation));
        statsConnectionString = stats ?? throw new ArgumentNullException(nameof(stats));
        this.password = password;

        if (password is null || !string.IsNullOrEmpty(new NpgsqlConnectionStringBuilder(session).Username))
        {
            built = Build(session, validation, stats);
        }
    }

    public string ValidationConnectionString => validationConnectionString;

    internal (string Session, string Validation, string Stats)? BuilderConnectionStrings => Volatile.Read(ref built)?.ConnectionStrings;

    internal int BuildCount => Volatile.Read(ref buildCount);

    internal int LazyBuildCount => Volatile.Read(ref lazyBuildCount);

    public ValueTask<NpgsqlDataSource> SessionAsync(CancellationToken ct) =>
        Volatile.Read(ref built) is { } current ? new(current.Session) : BuildLazilyAsync(static b => b.Session, ct);

    public ValueTask<NpgsqlDataSource> ValidationAsync(CancellationToken ct) =>
        Volatile.Read(ref built) is { } current ? new(current.Validation) : BuildLazilyAsync(static b => b.Validation, ct);

    public ValueTask<NpgsqlDataSource> StatsAsync(CancellationToken ct) =>
        Volatile.Read(ref built) is { } current ? new(current.Stats) : BuildLazilyAsync(static b => b.Stats, ct);

    public void ClearStats() => Volatile.Read(ref built)?.Stats.Clear();

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        await gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (built is { } current)
            {
                await current.Session.DisposeAsync().ConfigureAwait(false);
                await current.Validation.DisposeAsync().ConfigureAwait(false);
                await current.Stats.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            gate.Release();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        gate.Wait();
        try
        {
            if (built is { } current)
            {
                current.Session.Dispose();
                current.Validation.Dispose();
                current.Stats.Dispose();
            }
        }
        finally
        {
            gate.Release();
        }
    }

    private async ValueTask<NpgsqlDataSource> BuildLazilyAsync(Func<Built, NpgsqlDataSource> pick, CancellationToken ct)
    {
        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
            if (built is null)
            {
                var callback = password!;
                var token = await callback.TokenAsync().ConfigureAwait(false);
                if (string.IsNullOrEmpty(token.Principal))
                {
                    throw new PostgreSqlPasswordTokenException(callback.ProviderName, NoPrincipalReason);
                }

                var current = Build(
                    WithUsername(sessionConnectionString, token.Principal),
                    WithUsername(validationConnectionString, token.Principal),
                    WithUsername(statsConnectionString, token.Principal));
                Interlocked.Increment(ref lazyBuildCount);
                Volatile.Write(ref built, current);
            }

            return pick(built);
        }
        finally
        {
            gate.Release();
        }
    }

    private Built Build(string session, string validation, string stats) =>
        new(Create(session), Create(validation), Create(stats), (session, validation, stats));

    private NpgsqlDataSource Create(string connectionString)
    {
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        if (password is not null)
        {
            builder.UsePasswordProvider(password.Password, password.PasswordAsync);
        }

        var dataSource = builder.Build();
        Interlocked.Increment(ref buildCount);
        return dataSource;
    }

    private static string WithUsername(string connectionString, string username) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Username = username }.ConnectionString;

    private sealed record Built(
        NpgsqlDataSource Session,
        NpgsqlDataSource Validation,
        NpgsqlDataSource Stats,
        (string Session, string Validation, string Stats) ConnectionStrings);
}
