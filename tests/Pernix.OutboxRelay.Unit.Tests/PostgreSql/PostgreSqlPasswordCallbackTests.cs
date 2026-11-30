using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.PostgreSql;

internal sealed class FakePasswordTokenProvider : ITokenProvider
{
    private int fetches;

    public string Value { get; set; } = "token-sentinel-7f3c";
    public string? Principal { get; set; } = "relay_token";
    public Exception? Failure { get; set; }
    public TaskCompletionSource? Gate { get; set; }
    public int Fetches => Volatile.Read(ref fetches);

    public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref fetches);
        if (Gate is { } gate)
        {
            return SlowAsync(gate);
        }

        return Failure is { } failure
            ? ValueTask.FromException<AccessToken>(failure)
            : new ValueTask<AccessToken>(Token());
    }

    private async ValueTask<AccessToken> SlowAsync(TaskCompletionSource gate)
    {
        await gate.Task.ConfigureAwait(false);
        return Failure is { } failure ? throw failure : Token();
    }

    private AccessToken Token() => new(Value, DateTimeOffset.UtcNow.AddHours(1), Principal);
}

public sealed class PostgreSqlPasswordCallbackTests
{
    private const string Sentinel = "secret-body-91d0";
    private static readonly NpgsqlConnectionStringBuilder Settings = new("Host=db");

    [Fact]
    public void Fresh_token_returns_completed_value_without_allocating()
    {
        var callback = new PostgreSqlPasswordCallback("gcp", new FakePasswordTokenProvider());
        _ = Completed(callback.PasswordAsync(Settings, CancellationToken.None));

        var before = GC.GetAllocatedBytesForCurrentThread();
        var password = callback.PasswordAsync(Settings, CancellationToken.None);
        var completed = password.IsCompletedSuccessfully;
        var value = Completed(password);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.True(completed);
        Assert.Equal("token-sentinel-7f3c", value);
        Assert.Equal(0, allocated);
    }

    [Fact]
    public async Task Each_call_reads_the_current_token()
    {
        var provider = new FakePasswordTokenProvider();
        var callback = new PostgreSqlPasswordCallback("gcp", provider);

        Assert.Equal("token-sentinel-7f3c", await callback.PasswordAsync(Settings, CancellationToken.None));
        provider.Value = "rotated";
        Assert.Equal("rotated", await callback.PasswordAsync(Settings, CancellationToken.None));
        Assert.Equal(2, provider.Fetches);
    }

    [Fact]
    public async Task Pending_fetch_completing_in_time_returns_its_value()
    {
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        var callback = new PostgreSqlPasswordCallback("gcp", provider);

        var password = callback.PasswordAsync(Settings, CancellationToken.None);
        Assert.False(password.IsCompleted);
        provider.Gate.SetResult();

        Assert.Equal("token-sentinel-7f3c", await password);
    }

    [Fact]
    public async Task Slow_provider_fails_with_a_timeout_naming_the_provider()
    {
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource() };
        var callback = new PostgreSqlPasswordCallback("gcp", provider) { TokenFetchBound = TimeSpan.FromMilliseconds(50) };

        var ex = await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(
            async () => await callback.PasswordAsync(Settings, CancellationToken.None));

        Assert.IsType<TimeoutException>(ex.InnerException);
        Assert.Equal("token provider 'gcp' failed (TimeoutException)", ex.Message);
        provider.Gate.SetResult();
    }

    [Fact]
    public async Task Second_call_on_a_timed_out_pending_fetch_fails_without_waiting_again()
    {
        var bound = TimeSpan.FromMilliseconds(300);
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource() };
        var callback = new PostgreSqlPasswordCallback("gcp", provider) { TokenFetchBound = bound };
        var total = System.Diagnostics.Stopwatch.StartNew();

        await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(async () => await callback.PasswordAsync(Settings, CancellationToken.None));
        var second = System.Diagnostics.Stopwatch.StartNew();
        var ex = await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(async () => await callback.PasswordAsync(Settings, CancellationToken.None));

        Assert.True(second.Elapsed < bound / 2, $"second call waited {second.Elapsed}");
        Assert.True(total.Elapsed < bound * 1.5, $"two calls took {total.Elapsed}, bound {bound}");
        Assert.IsType<TimeoutException>(ex.InnerException);
        Assert.Equal("token provider 'gcp' failed (TimeoutException)", ex.Message);
        provider.Gate.SetResult();
    }

    [Fact]
    public async Task Fetch_completing_after_a_timeout_is_used_by_the_next_call()
    {
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource() };
        var callback = new PostgreSqlPasswordCallback("gcp", provider) { TokenFetchBound = TimeSpan.FromMilliseconds(50) };
        await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(async () => await callback.PasswordAsync(Settings, CancellationToken.None));

        provider.Gate.SetResult();

        Assert.Equal("token-sentinel-7f3c", await callback.PasswordAsync(Settings, CancellationToken.None));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Timed_out_fetch_completing_clears_the_memo_and_the_next_pending_fetch_is_waited_normally(bool faulted)
    {
        var first = new TaskCompletionSource();
        var provider = new FakePasswordTokenProvider { Gate = first };
        var callback = new PostgreSqlPasswordCallback("gcp", provider) { TokenFetchBound = TimeSpan.FromMilliseconds(50) };
        await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(async () => await callback.PasswordAsync(Settings, CancellationToken.None));

        provider.Failure = faulted ? new InvalidOperationException(Sentinel) : null;
        first.SetResult();
        provider.Failure = null;
        var next = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        provider.Gate = next;
        provider.Value = "rotated";

        var password = callback.PasswordAsync(Settings, CancellationToken.None);
        await Task.Delay(10, TestContext.Current.CancellationToken);
        Assert.False(password.IsCompleted, "next call failed fast instead of waiting");
        next.SetResult();

        Assert.Equal("rotated", await password);
    }

    [Fact]
    public void Default_bound_fires_one_second_before_the_open_deadline()
    {
        var callback = new PostgreSqlPasswordCallback("gcp", new FakePasswordTokenProvider());

        Assert.Equal(TimeSpan.FromSeconds(4), callback.TokenFetchBound);
        Assert.Equal(PostgreSqlSessionSettings.Deadline - TimeSpan.FromSeconds(1), PostgreSqlPasswordCallback.DefaultTokenFetchBound);
    }

    [Fact]
    public async Task Provider_failure_is_wrapped_without_its_message()
    {
        var provider = new FakePasswordTokenProvider { Failure = new InvalidOperationException(Sentinel) };
        var callback = new PostgreSqlPasswordCallback("gcp", provider);

        var ex = await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(
            async () => await callback.PasswordAsync(Settings, CancellationToken.None));

        Assert.Equal("token provider 'gcp' failed (InvalidOperationException)", ex.Message);
        Assert.DoesNotContain(Sentinel, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("token-sentinel-7f3c", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Provider_throwing_synchronously_is_wrapped()
    {
        var callback = new PostgreSqlPasswordCallback("gcp", new ThrowingProvider());

        var ex = await Assert.ThrowsAsync<PostgreSqlPasswordTokenException>(
            async () => await callback.PasswordAsync(Settings, CancellationToken.None));

        Assert.Equal("token provider 'gcp' failed (InvalidOperationException)", ex.Message);
        Assert.Throws<PostgreSqlPasswordTokenException>(() => callback.Password(Settings));
    }

    [Fact]
    public void Sync_delegate_returns_a_fresh_value()
    {
        var callback = new PostgreSqlPasswordCallback("gcp", new FakePasswordTokenProvider());

        Assert.Equal("token-sentinel-7f3c", callback.Password(Settings));
    }

    [Fact]
    public void Sync_delegate_never_blocks_on_a_pending_fetch()
    {
        var provider = new FakePasswordTokenProvider { Gate = new TaskCompletionSource() };
        var callback = new PostgreSqlPasswordCallback("gcp", provider);

        var ex = Assert.Throws<PostgreSqlPasswordTokenException>(() => callback.Password(Settings));

        Assert.IsType<NotSupportedException>(ex.InnerException);
        Assert.Equal("token provider 'gcp' failed (NotSupportedException)", ex.Message);
        provider.Gate.SetResult();
    }

    private static string Completed(ValueTask<string> password) => password.Result;

    private sealed class ThrowingProvider : ITokenProvider
    {
        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            throw new InvalidOperationException(Sentinel);
    }
}
