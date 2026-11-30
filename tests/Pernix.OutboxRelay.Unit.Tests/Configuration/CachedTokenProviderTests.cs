using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Configuration;

public sealed class CachedTokenProviderTests
{
    private sealed class FakeSource(FakeTimeProvider time) : ITokenProvider
    {
        private int fetches;

        public int Fetches => Volatile.Read(ref fetches);
        public TimeSpan Lifetime { get; set; } = TimeSpan.FromHours(1);
        public Exception? Failure { get; set; }
        public TaskCompletionSource? Gate { get; set; }
        public CancellationToken LastToken { get; private set; }

        public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            var n = Interlocked.Increment(ref fetches);
            LastToken = cancellationToken;
            if (Gate is { } gate)
            {
                await gate.Task;
            }

            if (Failure is { } failure)
            {
                throw failure;
            }

            return new AccessToken($"token-{n}", time.GetUtcNow() + Lifetime, "relay");
        }
    }

    private static readonly CancellationToken None = CancellationToken.None;

    private static (CachedTokenProvider Cache, FakeSource Source, FakeTimeProvider Time) Create()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 0, 0, 0, TimeSpan.Zero));
        var source = new FakeSource(time);
        return (new CachedTokenProvider(source, time), source, time);
    }

    [Fact]
    public async Task One_hour_token_refreshes_five_minutes_before_expiry()
    {
        var (cache, source, time) = Create();

        Assert.Equal("token-1", (await cache.GetTokenAsync(None)).Value);
        time.Advance(TimeSpan.FromMinutes(55) - TimeSpan.FromTicks(1));
        Assert.Equal("token-1", (await cache.GetTokenAsync(None)).Value);
        Assert.Equal(1, source.Fetches);

        time.Advance(TimeSpan.FromTicks(1));
        Assert.Equal("token-2", (await cache.GetTokenAsync(None)).Value);
        Assert.Equal(2, source.Fetches);
    }

    [Fact]
    public async Task Fifteen_second_token_refreshes_at_half_lifetime()
    {
        var (cache, source, time) = Create();
        source.Lifetime = TimeSpan.FromSeconds(15);

        await cache.GetTokenAsync(None);
        time.Advance(TimeSpan.FromMilliseconds(7499));
        Assert.Equal("token-1", (await cache.GetTokenAsync(None)).Value);

        time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Equal("token-2", (await cache.GetTokenAsync(None)).Value);
    }

    [Fact]
    public async Task Concurrent_callers_share_one_fetch()
    {
        var (cache, source, _) = Create();
        source.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var callers = Enumerable.Range(0, 50).Select(_ => Task.Run(() => cache.GetTokenAsync(None).AsTask())).ToArray();
        await Task.Delay(50, TestContext.Current.CancellationToken);
        source.Gate.SetResult();
        var tokens = await Task.WhenAll(callers);

        Assert.Equal(1, source.Fetches);
        Assert.All(tokens, t => Assert.Equal("token-1", t.Value));
    }

    [Fact]
    public async Task Failure_is_not_cached()
    {
        var (cache, source, _) = Create();
        source.Failure = new InvalidOperationException("boom");

        await Assert.ThrowsAsync<InvalidOperationException>(() => cache.GetTokenAsync(None).AsTask());
        source.Failure = null;

        Assert.Equal("token-2", (await cache.GetTokenAsync(None)).Value);
        Assert.Equal(2, source.Fetches);
    }

    [Fact]
    public async Task Expired_on_arrival_is_a_failure()
    {
        var (cache, source, _) = Create();
        source.Lifetime = TimeSpan.Zero;

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => cache.GetTokenAsync(None).AsTask());

        Assert.Equal("token provider returned an expired token", exception.Message);
        source.Lifetime = TimeSpan.FromHours(1);
        Assert.Equal("token-2", (await cache.GetTokenAsync(None)).Value);
    }

    [Fact]
    public async Task Waiter_cancel_does_not_cancel_shared_fetch()
    {
        var (cache, source, _) = Create();
        source.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();

        var cancelled = cache.GetTokenAsync(cts.Token).AsTask();
        var other = cache.GetTokenAsync(None).AsTask();
        await Task.Delay(20, TestContext.Current.CancellationToken);
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        Assert.False(source.LastToken.IsCancellationRequested);
        source.Gate.SetResult();

        Assert.Equal("token-1", (await other).Value);
        Assert.Equal(1, source.Fetches);
    }

    [Fact]
    public async Task Dispose_cancels_fetch_token()
    {
        var (cache, source, _) = Create();
        source.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pending = cache.GetTokenAsync(None).AsTask();
        await Task.Delay(20, TestContext.Current.CancellationToken);
        await cache.DisposeAsync();

        Assert.True(source.LastToken.IsCancellationRequested);
        source.Gate.SetResult();
        await pending;
    }

    [Fact]
    public async Task Fresh_path_does_not_allocate()
    {
        var (cache, _, _) = Create();
        await cache.GetTokenAsync(None);
        ReadFresh(cache, 1);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var completed = ReadFresh(cache, 100);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.True(completed);
        Assert.Equal(0, allocated);
    }

    private static bool ReadFresh(CachedTokenProvider cache, int count)
    {
        var completed = true;
        for (var i = 0; i < count; i++)
        {
            var task = cache.GetTokenAsync(None);
            completed &= task.IsCompletedSuccessfully;
            _ = task.Result;
        }

        return completed;
    }

    [Fact]
    public void Token_to_string_hides_value()
    {
        Assert.Equal("AccessToken", new AccessToken("sentinel", DateTimeOffset.UnixEpoch, "p").ToString());
    }
}
