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
    private readonly CancellationTokenSource disposal = new();
    private Built? built;
    private int buildCount;
    private int lazyBuildCount;
    private int disposeCount;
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

    internal int DisposeCount => Volatile.Read(ref disposeCount);

    public ValueTask<NpgsqlDataSource> SessionAsync(CancellationToken ct) =>
        Volatile.Read(ref built) is { } current ? new(current.Session) : BuildLazilyAsync(static b => b.Session, ct);

    public ValueTask<NpgsqlDataSource> ValidationAsync(CancellationToken ct) =>
        Volatile.Read(ref built) is { } current ? new(current.Validation) : BuildLazilyAsync(static b => b.Validation, ct);

    public ValueTask<NpgsqlDataSource> StatsAsync(CancellationToken ct) =>
        Volatile.Read(ref built) is { } current ? new(current.Stats) : BuildLazilyAsync(static b => b.Stats, ct);

    public void ClearStats() => Volatile.Read(ref built)?.Stats.Clear();

    public async ValueTask DisposeAsync()
    {
        if (BeginDispose() is { } current)
        {
            List<Exception>? failures = null;
            foreach (var dataSource in current.All)
            {
                try
                {
                    await dataSource.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    (failures ??= []).Add(ex);
                }
                finally
                {
                    Interlocked.Increment(ref disposeCount);
                }
            }

            ThrowIfFailed(failures);
        }
    }

    public void Dispose()
    {
        if (BeginDispose() is { } current)
        {
            DisposeAll(current.All);
        }
    }

    // Never takes the gate, so disposal does not wait for an in-flight lazy build. That build disposes what it built.
    private Built? BeginDispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return null;
        }

        disposal.Cancel();
        return Interlocked.Exchange(ref built, null);
    }

    private async ValueTask<NpgsqlDataSource> BuildLazilyAsync(Func<Built, NpgsqlDataSource> pick, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
        using (var wait = CancellationTokenSource.CreateLinkedTokenSource(ct, disposal.Token))
        {
            try
            {
                await gate.WaitAsync(wait.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new ObjectDisposedException(GetType().FullName);
            }
        }

        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
            if (Volatile.Read(ref built) is { } existing)
            {
                return pick(existing);
            }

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
            Interlocked.Exchange(ref built, current);

            // Disposal that ran during the build missed what was just published. Whoever removes it disposes it.
            if (Volatile.Read(ref disposed) != 0)
            {
                if (Interlocked.CompareExchange(ref built, null, current) == current)
                {
                    DisposeAll(current.All);
                }

                throw new ObjectDisposedException(GetType().FullName);
            }

            return pick(current);
        }
        finally
        {
            gate.Release();
        }
    }

    private Built Build(string session, string validation, string stats)
    {
        var created = new List<NpgsqlDataSource>(3);
        try
        {
            created.Add(Create(session));
            created.Add(Create(validation));
            created.Add(Create(stats));
        }
        catch
        {
            DisposeAll(created);
            throw;
        }

        return new(created[0], created[1], created[2], (session, validation, stats));
    }

    private void DisposeAll(IEnumerable<NpgsqlDataSource> dataSources)
    {
        List<Exception>? failures = null;
        foreach (var dataSource in dataSources)
        {
            try
            {
                dataSource.Dispose();
            }
            catch (Exception ex)
            {
                (failures ??= []).Add(ex);
            }
            finally
            {
                Interlocked.Increment(ref disposeCount);
            }
        }

        ThrowIfFailed(failures);
    }

    private static void ThrowIfFailed(List<Exception>? failures)
    {
        if (failures is null)
        {
            return;
        }

        if (failures.Count == 1)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failures[0]);
        }

        throw new AggregateException(failures);
    }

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
        (string Session, string Validation, string Stats) ConnectionStrings)
    {
        public NpgsqlDataSource[] All => [Session, Validation, Stats];
    }
}
