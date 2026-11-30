using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Logging;
using Nk = Nanov.Kafka;

namespace Pernix.OutboxRelay.Destination.Kafka;

internal sealed class KafkaOAuthBearerRefresher(KafkaOAuthBearer source, ILogger logger) : IDisposable
{
    private readonly object gate = new();
    private readonly CancellationTokenSource detach = new();
    private bool detached;

    internal interface ISink
    {
        void Set(string value, long lifetimeMs, string principal);

        void Fail(string reason);
    }

    public void Refresh(ISink sink)
    {
        if (Volatile.Read(ref detached))
        {
            return;
        }

        ValueTask<AccessToken> pending;
        try
        {
            pending = source.Provider.GetTokenAsync(detach.Token);
        }
        catch (Exception ex)
        {
            Fail(sink, ex);
            return;
        }

        if (pending.IsCompletedSuccessfully)
        {
            Deliver(sink, pending.Result);
            return;
        }

        _ = CompleteAsync(pending, sink);
    }

    // Detaches only this client's waiter. A shared fetch keeps running for other clients.
    public void Dispose()
    {
        lock (gate)
        {
            if (detached)
            {
                return;
            }

            Volatile.Write(ref detached, true);
        }

        detach.Cancel();
    }

    private async Task CompleteAsync(ValueTask<AccessToken> pending, ISink sink)
    {
        AccessToken token;
        try
        {
            token = await pending.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Fail(sink, ex);
            return;
        }

        Deliver(sink, token);
    }

    private void Deliver(ISink sink, AccessToken token)
    {
        lock (gate)
        {
            if (detached)
            {
                return;
            }

            try
            {
                sink.Set(token.Value, token.ExpiresAt.ToUnixTimeMilliseconds(), token.Principal ?? source.ProviderName);
            }
            // librdkafka rejects an expired lifetime or a bad principal.
            catch (Exception ex)
            {
                FailLocked(sink, ex);
            }
        }
    }

    private void Fail(ISink sink, Exception exception)
    {
        lock (gate)
        {
            if (!detached)
            {
                FailLocked(sink, exception);
            }
        }
    }

    private void FailLocked(ISink sink, Exception exception)
    {
        var failure = TokenFailure.Describe(exception);
        try
        {
            sink.Fail($"token provider '{source.ProviderName}': {failure}");
        }
        catch (Exception)
        {
            // librdkafka retries the refresh after its retry delay either way.
        }

        logger.KafkaTokenRefreshFailed(source.Cluster, source.ProviderName, failure);
    }

    internal sealed class NanovSink(Nk.IClient client) : ISink
    {
        public void Set(string value, long lifetimeMs, string principal) =>
            Nk.ClientExtensions.OAuthBearerSetToken(client, value, lifetimeMs, principal, null);

        public void Fail(string reason) => Nk.ClientExtensions.OAuthBearerSetTokenFailure(client, reason);
    }

    internal sealed class ConfluentSink(Confluent.Kafka.IClient client) : ISink
    {
        public void Set(string value, long lifetimeMs, string principal) =>
            Confluent.Kafka.ClientExtensions.OAuthBearerSetToken(client, value, lifetimeMs, principal, null);

        public void Fail(string reason) => Confluent.Kafka.ClientExtensions.OAuthBearerSetTokenFailure(client, reason);
    }
}
