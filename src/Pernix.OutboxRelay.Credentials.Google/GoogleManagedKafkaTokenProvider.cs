using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

internal sealed class GoogleManagedKafkaTokenProvider : ITokenProvider, IDisposable
{
    private readonly string name;
    private readonly string? principal;
    private readonly IGoogleAccessTokenSource source;
    private readonly TimeProvider time;
    private readonly ILogger logger;
    private int announced;

    internal GoogleManagedKafkaTokenProvider(string name, string? principal, IGoogleAccessTokenSource source, TimeProvider time, ILogger logger)
    {
        this.name = name ?? throw new ArgumentNullException(nameof(name));
        this.principal = principal;
        this.source = source ?? throw new ArgumentNullException(nameof(source));
        this.time = time ?? throw new ArgumentNullException(nameof(time));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
    {
        var access = await source.GetAsync(cancellationToken).ConfigureAwait(false);
        var resolved = principal ?? access.AccountEmail
            ?? throw new InvalidOperationException(
                $"GoogleManagedKafka: principal unknown for this credential; set TokenProviders.{name}.GoogleManagedKafka.Principal");

        var token = new AccessToken(
            GoogleManagedKafkaToken.Encode(access.AccessToken, resolved, time.GetUtcNow(), access.ExpiresAt), access.ExpiresAt, resolved);

        if (Interlocked.Exchange(ref announced, 1) == 0)
        {
            logger.GoogleTokenProviderReady(name, access.CredentialType, resolved);
        }

        return token;
    }

    public void Dispose() => (source as IDisposable)?.Dispose();
}
