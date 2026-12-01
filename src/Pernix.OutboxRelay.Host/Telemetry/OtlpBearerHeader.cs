using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;

namespace Pernix.OutboxRelay.Host.Telemetry;

internal sealed class OtlpBearerHeader(string name, Func<ITokenProvider> resolve, ILogger logger)
{
    private readonly string name = name ?? throw new ArgumentNullException(nameof(name));
    private readonly Func<ITokenProvider> resolve = resolve ?? throw new ArgumentNullException(nameof(resolve));
    private readonly ILogger logger = logger ?? throw new ArgumentNullException(nameof(logger));
    private ITokenProvider? provider;
    private Entry? current;
    private int failing;

    public string Name => name;

    public ValueTask<string> GetAsync(CancellationToken ct)
    {
        ValueTask<AccessToken> pending;
        try
        {
            var resolved = Volatile.Read(ref provider);
            if (resolved is null)
            {
                resolved = resolve();
                Volatile.Write(ref provider, resolved);
            }

            pending = resolved.GetTokenAsync(ct);
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<string>(Fail(ex, ct));
        }

        return pending.IsCompletedSuccessfully
            ? new ValueTask<string>(Succeed(pending.Result))
            : SlowAsync(pending, ct);
    }

    private async ValueTask<string> SlowAsync(ValueTask<AccessToken> pending, CancellationToken ct)
    {
        AccessToken token;
        try
        {
            token = await pending.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw Fail(ex, ct);
        }

        return Succeed(token);
    }

    private string Succeed(AccessToken token)
    {
        if (Volatile.Read(ref failing) == 1 && Interlocked.Exchange(ref failing, 0) == 1)
        {
            logger.OtlpAuthorizationRecovered(name);
        }

        var entry = Volatile.Read(ref current);
        if (entry is not null && ReferenceEquals(entry.Token, token.Value))
        {
            return entry.Header;
        }

        entry = new Entry(token.Value, "Bearer " + token.Value);
        Volatile.Write(ref current, entry);
        return entry.Header;
    }

    // HttpClient links Timeout, CancelPendingRequests (exporter shutdown) and the caller into one token, so the cause is
    // unknown here: a shutdown-cancelled final flush waiting on a token also logs event 10 "timeout".
    private OtlpAuthorizationException Fail(Exception ex, CancellationToken ct)
    {
        var reason = ct.IsCancellationRequested ? "timeout" : TokenFailure.Describe(ex);
        if (Interlocked.Exchange(ref failing, 1) == 0)
        {
            logger.OtlpAuthorizationFailed(name, reason);
        }

        return new OtlpAuthorizationException(name, reason);
    }

    private sealed class Entry(string token, string header)
    {
        public string Token { get; } = token;

        public string Header { get; } = header;

        // No value in debugger or log output.
        public override string ToString() => nameof(OtlpBearerHeader);
    }
}
