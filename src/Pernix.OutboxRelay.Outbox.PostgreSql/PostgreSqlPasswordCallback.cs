using Pernix.OutboxRelay.Core.Abstractions;
using Npgsql;

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

internal sealed class PostgreSqlPasswordCallback
{
    // Fires before the open deadline, so a slow provider fails with a reason naming it.
    public static readonly TimeSpan DefaultTokenFetchBound = PostgreSqlSessionSettings.Deadline - TimeSpan.FromSeconds(1);

    private readonly string providerName;
    private readonly ITokenProvider provider;

    public PostgreSqlPasswordCallback(string providerName, ITokenProvider provider)
    {
        this.providerName = providerName ?? throw new ArgumentNullException(nameof(providerName));
        this.provider = provider ?? throw new ArgumentNullException(nameof(provider));
    }

    public string ProviderName => providerName;

    internal TimeSpan TokenFetchBound { get; init; } = DefaultTokenFetchBound;

    public ValueTask<string> PasswordAsync(NpgsqlConnectionStringBuilder settings, CancellationToken cancellationToken)
    {
        ValueTask<AccessToken> pending;
        try
        {
            pending = provider.GetTokenAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<string>(Wrap(ex));
        }

        return pending.IsCompletedSuccessfully
            ? new ValueTask<string>(pending.Result.Value)
            : SlowPasswordAsync(pending);
    }

    // The relay opens with OpenAsync only. Never blocks: a fresh cached value or a wrapped NotSupportedException.
    public string Password(NpgsqlConnectionStringBuilder settings)
    {
        ValueTask<AccessToken> pending;
        try
        {
            pending = provider.GetTokenAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            throw Wrap(ex);
        }

        if (pending.IsCompletedSuccessfully)
        {
            return pending.Result.Value;
        }

        _ = PostgreSqlCommands.Abandon(pending.AsTask());
        throw new PostgreSqlPasswordTokenException(providerName, new NotSupportedException());
    }

    public ValueTask<AccessToken> TokenAsync()
    {
        ValueTask<AccessToken> pending;
        try
        {
            pending = provider.GetTokenAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<AccessToken>(Wrap(ex));
        }

        return pending.IsCompletedSuccessfully ? pending : SlowTokenAsync(pending);
    }

    private async ValueTask<string> SlowPasswordAsync(ValueTask<AccessToken> pending) =>
        (await SlowTokenAsync(pending).ConfigureAwait(false)).Value;

    private async ValueTask<AccessToken> SlowTokenAsync(ValueTask<AccessToken> pending)
    {
        var fetch = pending.AsTask();
        try
        {
            return await fetch.WaitAsync(TokenFetchBound).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The shared fetch keeps running in the cache. Observed so a late fault is not unobserved.
            _ = PostgreSqlCommands.Abandon(fetch);
            throw Wrap(ex);
        }
    }

    private Exception Wrap(Exception exception) =>
        exception as PostgreSqlPasswordTokenException ?? new PostgreSqlPasswordTokenException(providerName, exception);
}
