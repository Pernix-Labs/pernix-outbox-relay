using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.PostgreSql;

public sealed class PostgreSqlDataSourcesTests
{
    private const string Outbox = "Orders";
    private const string Unreachable = "Host=127.0.0.1;Port=1";

    // Parses, but NpgsqlDataSourceBuilder.Build refuses it.
    private const string InvalidAtBuild = "Host=db;Multiplexing=true;Pooling=false";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("Host=db;Database=orders;Username=relay")]
    [InlineData("Host=db1,db2;Database=orders;Username=relay;Options=-c search_path=app")]
    [InlineData("Host=/cloudsql/p:r:i;Database=orders")]
    public void Builders_get_the_derived_strings_unchanged_without_a_token(string configured)
    {
        using var sources = Create(configured);

        Assert.Equal(Derived(configured), sources.BuilderConnectionStrings);
        Assert.Equal(3, sources.BuildCount);
        Assert.Equal(0, sources.LazyBuildCount);
        Assert.Equal(PostgreSqlConnectionStrings.ForValidation(configured), sources.ValidationConnectionString);
    }

    [Theory]
    [InlineData("Host=10.0.0.5;Database=orders;Username=configured;SSL Mode=VerifyCA")]
    [InlineData("Host=db1,db2;Database=orders;Username=configured;SSL Mode=VerifyFull")]
    public void Configured_username_wins_and_builds_eagerly_with_a_token(string configured)
    {
        var provider = new FakePasswordTokenProvider();
        using var sources = Create(configured, provider);

        Assert.Equal(Derived(configured), sources.BuilderConnectionStrings);
        Assert.Equal(3, sources.BuildCount);
        Assert.Equal(0, sources.LazyBuildCount);
        Assert.Equal(0, provider.Fetches);
        AssertNoPassword(sources);
    }

    [Theory]
    [InlineData("Host=10.0.0.5;Database=orders;SSL Mode=VerifyCA")]
    [InlineData("Host=db1,db2;Database=orders;SSL Mode=VerifyFull;Options=-c search_path=app")]
    public async Task Unset_username_takes_the_principal_on_first_use(string configured)
    {
        var provider = new FakePasswordTokenProvider();
        using var sources = Create(configured, provider);
        Assert.Null(sources.BuilderConnectionStrings);
        Assert.Equal(0, sources.BuildCount);

        await sources.StatsAsync(Ct);

        var (session, validation, stats) = Derived(configured);
        Assert.Equal((WithUser(session), WithUser(validation), WithUser(stats)), sources.BuilderConnectionStrings);
        Assert.Equal(3, sources.BuildCount);
        Assert.Equal(1, sources.LazyBuildCount);
        AssertNoPassword(sources);
        Assert.Equal(PostgreSqlConnectionStrings.ForValidation(configured), sources.ValidationConnectionString);

        static string WithUser(string derived) => new NpgsqlConnectionStringBuilder(derived) { Username = "relay_token" }.ConnectionString;
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public async Task Missing_principal_fails_naming_username_and_is_not_cached(string? principal)
    {
        var provider = new FakePasswordTokenProvider { Principal = principal };
        using var sources = Create("Host=/cloudsql/p:r:i;Database=orders", provider);

        var ex = await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(async () => await sources.SessionAsync(Ct));

        Assert.Equal("token provider 'gcp' reported no principal; set Username in the connection string", ex.Message);
        Assert.Equal(0, sources.BuildCount);

        provider.Principal = "relay_token";
        await sources.SessionAsync(Ct);
        Assert.Equal(2, provider.Fetches);
        Assert.Equal(1, sources.LazyBuildCount);
    }

    [Fact]
    public async Task Failed_fetch_is_not_cached()
    {
        var provider = new FakePasswordTokenProvider { Failure = new InvalidOperationException("secret-body-91d0") };
        using var sources = Create("Host=/cloudsql/p:r:i;Database=orders", provider);

        var ex = await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(async () => await sources.ValidationAsync(Ct));
        Assert.Equal("token provider 'gcp' failed (InvalidOperationException)", ex.Message);

        provider.Failure = null;
        await sources.ValidationAsync(Ct);
        Assert.Equal(1, sources.LazyBuildCount);
    }

    [Fact]
    public async Task Concurrent_first_opens_fetch_once()
    {
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        using var sources = Create("Host=/cloudsql/p:r:i;Database=orders", provider);

        var opens = Enumerable.Range(0, 6)
            .Select(i => (i % 3) switch
            {
                0 => sources.SessionAsync(Ct).AsTask(),
                1 => sources.ValidationAsync(Ct).AsTask(),
                _ => sources.StatsAsync(Ct).AsTask(),
            })
            .ToArray();
        provider.Gate.SetResult();
        var results = await Task.WhenAll(opens);

        Assert.Equal(1, provider.Fetches);
        Assert.Equal(1, sources.LazyBuildCount);
        Assert.Equal(3, results.Distinct().Count());
    }

    [Theory]
    [InlineData(Unreachable + ";Username=relay", false, 0)]
    [InlineData(Unreachable + ";Username=relay", true, 0)]
    [InlineData(Unreachable, true, 1)]
    public async Task Repeated_opens_reuse_the_same_three_data_sources(string configured, bool token, int lazyBuilds)
    {
        var provider = new FakePasswordTokenProvider();
        using var sources = Create(configured, token ? provider : null);
        var store = Store(sources);
        var validated = Validated(sources);

        for (var attempt = 0; attempt < 3; attempt++)
        {
            await Assert.ThrowsAsync<OutboxDatabaseUnreachableException>(() => store.ValidateAsync(Ct));
            await Assert.ThrowsAsync<OutboxDatabaseUnreachableException>(() => validated.OpenSessionAsync(Ct));
            await Assert.ThrowsAsync<OutboxStatsUnavailableException>(() => validated.GetStatsAsync(Ct));
        }

        var first = (await sources.SessionAsync(Ct), await sources.ValidationAsync(Ct), await sources.StatsAsync(Ct));
        await Assert.ThrowsAsync<OutboxDatabaseUnreachableException>(() => validated.OpenSessionAsync(Ct));
        var second = (await sources.SessionAsync(Ct), await sources.ValidationAsync(Ct), await sources.StatsAsync(Ct));

        Assert.Same(first.Item1, second.Item1);
        Assert.Same(first.Item2, second.Item2);
        Assert.Same(first.Item3, second.Item3);
        Assert.Equal(3, sources.BuildCount);
        Assert.Equal(lazyBuilds, sources.LazyBuildCount);
    }

    [Fact]
    public async Task Token_failure_at_open_is_unreachable_naming_the_provider()
    {
        var provider = new FakePasswordTokenProvider { Failure = new HttpRequestException("secret-body-91d0") };
        using var sources = Create(Unreachable, provider);
        var store = Store(sources);
        var validated = Validated(sources);

        var validation = await Assert.ThrowsAsync<OutboxDatabaseUnreachableException>(() => store.ValidateAsync(Ct));
        var session = await Assert.ThrowsAsync<OutboxDatabaseUnreachableException>(() => validated.OpenSessionAsync(Ct));
        var stats = await Assert.ThrowsAsync<OutboxStatsUnavailableException>(() => validated.GetStatsAsync(Ct));

        const string reason = "token provider 'gcp' failed (HttpRequestException)";
        Assert.Equal($"Outboxes[{Outbox}]: database unreachable ({reason})", validation.Message);
        Assert.Equal($"Outboxes[{Outbox}]: database unreachable ({reason})", session.Message);
        Assert.Equal(reason, stats.Reason);
        Assert.All(new Exception[] { validation, session, stats }, e => Assert.DoesNotContain("secret-body-91d0", e.Message, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Clear_stats_works_before_and_after_build()
    {
        using var sources = Create("Host=/cloudsql/p:r:i;Database=orders", new FakePasswordTokenProvider());

        sources.ClearStats();
        await sources.StatsAsync(Ct);
        sources.ClearStats();
    }

    [Fact]
    public async Task Dispose_disposes_the_data_sources_once()
    {
        var sources = Create("Host=db;Username=relay");
        var built = new[] { await sources.SessionAsync(Ct), await sources.ValidationAsync(Ct), await sources.StatsAsync(Ct) };

        await sources.DisposeAsync();
        await sources.DisposeAsync();
        sources.Dispose();

        foreach (var d in built)
        {
            await Assert.ThrowsAsync<ObjectDisposedException>(async () => await d.OpenConnectionAsync(TestContext.Current.CancellationToken));
        }
    }

    [Fact]
    public async Task Lazy_build_after_dispose_is_refused()
    {
        var sources = Create("Host=/cloudsql/p:r:i;Database=orders", new FakePasswordTokenProvider());

        await sources.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await sources.SessionAsync(Ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_does_not_wait_for_a_stuck_lazy_build_and_the_late_build_disposes_what_it_built(bool async)
    {
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        var callback = new PostgreSqlPasswordCallback("gcp", provider) { TokenFetchBound = Timeout.InfiniteTimeSpan };
        var (session, validation, stats) = Derived("Host=/cloudsql/p:r:i;Database=orders");
        var sources = new PostgreSqlDataSources(session, validation, stats, callback);

        var building = sources.SessionAsync(Ct).AsTask();
        var waiting = sources.StatsAsync(Ct).AsTask();
        Assert.Equal(1, provider.Fetches);

        var dispose = async ? sources.DisposeAsync().AsTask() : Task.Run(sources.Dispose, Ct);
        await dispose.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(5), Ct));
        Assert.False(building.IsCompleted);

        provider.Gate.SetResult();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => building.WaitAsync(TimeSpan.FromSeconds(5), Ct));

        Assert.Equal(3, sources.BuildCount);
        Assert.Equal(3, sources.DisposeCount);
        Assert.Null(sources.BuilderConnectionStrings);
        Assert.Equal(1, provider.Fetches);
    }

    [Fact]
    public void Failed_lazy_build_disposes_the_data_sources_it_already_created_and_is_retried()
    {
        var (session, _, stats) = Derived("Host=/cloudsql/p:r:i;Database=orders");
        var callback = new PostgreSqlPasswordCallback("gcp", new FakePasswordTokenProvider());
        using var sources = new PostgreSqlDataSources(session, InvalidAtBuild, stats, callback);

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            Assert.ThrowsAny<ArgumentException>(() => sources.SessionAsync(Ct).AsTask().GetAwaiter().GetResult());
            Assert.Equal(attempt, sources.BuildCount);
            Assert.Equal(attempt, sources.DisposeCount);
        }

        Assert.Null(sources.BuilderConnectionStrings);
    }

    [Fact]
    public async Task Dispose_counts_every_data_source_once()
    {
        var sources = Create("Host=db;Username=relay");

        sources.Dispose();
        await sources.DisposeAsync();

        Assert.Equal(3, sources.DisposeCount);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await sources.SessionAsync(Ct));
    }

    private static PostgreSqlDataSources Create(string configured, ITokenProvider? provider = null)
    {
        var (session, validation, stats) = Derived(configured);
        return new PostgreSqlDataSources(
            session, validation, stats, provider is null ? null : new PostgreSqlPasswordCallback("gcp", provider));
    }

    private static (string Session, string Validation, string Stats) Derived(string configured) => (
        PostgreSqlConnectionStrings.ForSession(configured),
        PostgreSqlConnectionStrings.ForValidation(configured),
        PostgreSqlConnectionStrings.ForStats(configured, Outbox));

    private static void AssertNoPassword(PostgreSqlDataSources sources)
    {
        var (session, validation, stats) = sources.BuilderConnectionStrings!.Value;
        Assert.All(new[] { session, validation, stats }, s => Assert.Null(new NpgsqlConnectionStringBuilder(s).Password));
    }

    private static PostgreSqlOutboxStore Store(PostgreSqlDataSources sources) =>
        new(Outbox, "public.outbox", OrderingMode.None, sources, new(), new());

    private static PostgreSqlValidatedOutboxStore Validated(PostgreSqlDataSources sources) =>
        new(Outbox, "public.outbox", OrderingMode.None, sources, partitioned: false, static recovering => recovering);
}
