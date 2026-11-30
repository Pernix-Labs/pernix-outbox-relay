using Pernix.OutboxRelay.Core.Abstractions;

namespace Pernix.OutboxRelay.Core.Configuration;

internal sealed class CachedTokenProvider : ITokenProvider, IAsyncDisposable, IDisposable
{
    internal static readonly TimeSpan RefreshMargin = TimeSpan.FromMinutes(5);

    private readonly ITokenProvider inner;
    private readonly TimeProvider time;
    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly CancellationTokenSource disposed = new();
    private Cached? current;
    private Task<AccessToken>? pending;
    private int disposeState;

    internal CachedTokenProvider(ITokenProvider inner, TimeProvider time)
    {
        this.inner = inner ?? throw new ArgumentNullException(nameof(inner));
        this.time = time ?? throw new ArgumentNullException(nameof(time));
    }

    internal ITokenProvider Inner => inner;

    public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposeState) != 0, this);
        var cached = Volatile.Read(ref current);
        return cached is not null && time.GetUtcNow() < cached.RefreshAt
            ? new ValueTask<AccessToken>(cached.Token)
            : new ValueTask<AccessToken>(RefreshAsync(cancellationToken));
    }

    public async ValueTask DisposeAsync()
    {
        // The flag makes concurrent Dispose and DisposeAsync calls dispose the inner provider at most once.
        if (Interlocked.Exchange(ref disposeState, 1) != 0)
        {
            return;
        }

        await disposed.CancelAsync().ConfigureAwait(false);
        switch (inner)
        {
            case IAsyncDisposable asyncDisposable:
                await asyncDisposable.DisposeAsync().ConfigureAwait(false);
                break;
            case IDisposable disposable:
                disposable.Dispose();
                break;
        }

        disposed.Dispose();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposeState, 1) != 0)
        {
            return;
        }

        disposed.Cancel();
        switch (inner)
        {
            case IDisposable disposable:
                disposable.Dispose();
                break;
            case IAsyncDisposable asyncDisposable:
                asyncDisposable.DisposeAsync().AsTask().GetAwaiter().GetResult();
                break;
        }

        disposed.Dispose();
    }

    private async Task<AccessToken> RefreshAsync(CancellationToken cancellationToken)
    {
        Task<AccessToken> fetch;
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var cached = current;
            if (cached is not null && time.GetUtcNow() < cached.RefreshAt)
            {
                return cached.Token;
            }

            if (pending is null || pending.IsCompleted)
            {
                pending = FetchAsync();

                // When every waiter was cancelled nobody awaits the fetch, so observe a fault here.
                _ = pending.ContinueWith(
                    static t => _ = t.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }

            fetch = pending;
        }
        finally
        {
            gate.Release();
        }

        // Caller cancellation ends only this wait. The fetch runs under the provider-owned token.
        return await fetch.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<AccessToken> FetchAsync()
    {
        await Task.Yield();
        var token = await inner.GetTokenAsync(disposed.Token).ConfigureAwait(false);
        var fetchedAt = time.GetUtcNow();
        var lifetime = token.ExpiresAt - fetchedAt;
        if (lifetime <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("token provider returned an expired token");
        }

        var margin = lifetime / 2 < RefreshMargin ? lifetime / 2 : RefreshMargin;
        Volatile.Write(ref current, new Cached(token, token.ExpiresAt - margin));
        return token;
    }

    private sealed record Cached(AccessToken Token, DateTimeOffset RefreshAt);
}
