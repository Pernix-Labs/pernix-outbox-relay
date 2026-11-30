using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Destination.Kafka;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Kafka.Security;

public sealed class KafkaOAuthBearerRefresherTests
{
    private const string Cluster = "Main";
    private const string Provider = "gcp";
    private const string Sentinel = "SENTINEL-token-body-must-not-leak";

    private static readonly DateTimeOffset Expiry = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Completed_fetch_sets_token_inline()
    {
        var sink = new FakeSink();
        using var refresher = Refresher(new FakeProvider(() => ValueTask.FromResult(new AccessToken("tok", Expiry, "svc@x"))), new CapturingLogger());

        refresher.Refresh(sink);

        var set = Assert.Single(sink.Sets);
        Assert.Equal(("tok", Expiry.ToUnixTimeMilliseconds(), "svc@x"), set);
        Assert.Empty(sink.Failures);
    }

    [Fact]
    public async Task Pending_fetch_returns_at_once_and_sets_token_on_completion()
    {
        var sink = new FakeSink();
        var fetch = new TaskCompletionSource<AccessToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var refresher = Refresher(new FakeProvider(() => new ValueTask<AccessToken>(fetch.Task)), new CapturingLogger());

        refresher.Refresh(sink);

        Assert.Empty(sink.Sets);
        fetch.SetResult(new AccessToken("tok", Expiry, "svc@x"));
        await KafkaHarness.WaitUntilAsync(() => sink.Sets.Count == 1);
        Assert.Equal(("tok", Expiry.ToUnixTimeMilliseconds(), "svc@x"), sink.Sets[0]);
    }

    [Fact]
    public async Task Faulted_fetch_fails_with_type_only_and_logs_205()
    {
        var sink = new FakeSink();
        var logger = new CapturingLogger();
        var fetch = new TaskCompletionSource<AccessToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var refresher = Refresher(new FakeProvider(() => new ValueTask<AccessToken>(fetch.Task)), logger);

        refresher.Refresh(sink);
        fetch.SetException(new InvalidOperationException(Sentinel));
        await KafkaHarness.WaitUntilAsync(() => sink.Failures.Count == 1);

        AssertFailure(sink, logger, "InvalidOperationException");
    }

    [Fact]
    public void Synchronous_throw_from_provider_is_a_failure()
    {
        var sink = new FakeSink();
        var logger = new CapturingLogger();
        using var refresher = Refresher(new FakeProvider(() => throw new ObjectDisposedException(Sentinel)), logger);

        refresher.Refresh(sink);

        AssertFailure(sink, logger, "ObjectDisposedException");
    }

    [Fact]
    public void Missing_principal_falls_back_to_provider_name()
    {
        var sink = new FakeSink();
        using var refresher = Refresher(new FakeProvider(() => ValueTask.FromResult(new AccessToken("tok", Expiry, null))), new CapturingLogger());

        refresher.Refresh(sink);

        Assert.Equal(Provider, Assert.Single(sink.Sets).Principal);
    }

    [Fact]
    public void Native_set_throw_is_a_failure()
    {
        var sink = new FakeSink { SetThrows = new ArgumentException(Sentinel) };
        var logger = new CapturingLogger();
        using var refresher = Refresher(new FakeProvider(() => ValueTask.FromResult(new AccessToken("tok", Expiry, "svc@x"))), logger);

        refresher.Refresh(sink);

        AssertFailure(sink, logger, "ArgumentException");
    }

    [Fact]
    public async Task Dispose_while_fetch_pending_stops_every_sink_call()
    {
        var sink = new FakeSink();
        var logger = new CapturingLogger();
        var fetch = new TaskCompletionSource<AccessToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider(() => new ValueTask<AccessToken>(fetch.Task));
        var refresher = Refresher(provider, logger);

        refresher.Refresh(sink);
        refresher.Dispose();
        fetch.SetResult(new AccessToken("tok", Expiry, "svc@x"));
        await fetch.Task;
        await Task.Delay(50, TestContext.Current.CancellationToken);
        refresher.Refresh(sink);

        Assert.Empty(sink.Sets);
        Assert.Empty(sink.Failures);
        Assert.Empty(logger.Events);
        Assert.True(provider.LastToken.IsCancellationRequested);
        Assert.Equal(1, provider.Calls);
    }

    private static KafkaOAuthBearerRefresher Refresher(ITokenProvider provider, ILogger logger) =>
        new(new KafkaOAuthBearer(Cluster, Provider, provider), logger);

    private static void AssertFailure(FakeSink sink, CapturingLogger logger, string type)
    {
        Assert.Empty(sink.Sets);
        Assert.Equal($"token provider '{Provider}': {type}", Assert.Single(sink.Failures));

        var (id, level, message) = Assert.Single(logger.Events);
        Assert.Equal(205, id);
        Assert.Equal(LogLevel.Warning, level);
        Assert.Equal($"Kafka token refresh for cluster {Cluster} via token provider {Provider} failed: {type}", message);
        Assert.DoesNotContain(Sentinel, message, StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, sink.Failures[0], StringComparison.Ordinal);
    }

    private sealed class FakeProvider(Func<ValueTask<AccessToken>> fetch) : ITokenProvider
    {
        public int Calls;
        public CancellationToken LastToken;

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            Calls++;
            LastToken = cancellationToken;
            return fetch();
        }
    }

    private sealed class FakeSink : KafkaOAuthBearerRefresher.ISink
    {
        private readonly List<(string Value, long LifetimeMs, string Principal)> sets = [];
        private readonly List<string> failures = [];

        public Exception? SetThrows { get; init; }

        public IReadOnlyList<(string Value, long LifetimeMs, string Principal)> Sets
        {
            get
            {
                lock (sets)
                {
                    return [.. sets];
                }
            }
        }

        public IReadOnlyList<string> Failures
        {
            get
            {
                lock (failures)
                {
                    return [.. failures];
                }
            }
        }

        public void Set(string value, long lifetimeMs, string principal)
        {
            if (SetThrows is { } thrown)
            {
                throw thrown;
            }

            lock (sets)
            {
                sets.Add((value, lifetimeMs, principal));
            }
        }

        public void Fail(string reason)
        {
            lock (failures)
            {
                failures.Add(reason);
            }
        }
    }

    private sealed class CapturingLogger : ILogger
    {
        private readonly List<(int Id, LogLevel Level, string Message)> events = [];

        public IReadOnlyList<(int Id, LogLevel Level, string Message)> Events
        {
            get
            {
                lock (events)
                {
                    return [.. events];
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (events)
            {
                events.Add((eventId.Id, logLevel, formatter(state, exception)));
            }
        }
    }
}
