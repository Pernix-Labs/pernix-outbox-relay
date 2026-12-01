using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

internal sealed class GoogleCloudTelemetryTokenProvider : ITokenProvider, IDisposable
{
    private readonly string name;
    private readonly IGoogleAccessTokenSource source;
    private readonly ILogger logger;
    private int announced;

    internal GoogleCloudTelemetryTokenProvider(string name, IGoogleAccessTokenSource source, ILogger logger)
    {
        this.name = name ?? throw new ArgumentNullException(nameof(name));
        this.source = source ?? throw new ArgumentNullException(nameof(source));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
    {
        var access = await source.GetAsync(cancellationToken).ConfigureAwait(false);

        if (Interlocked.Exchange(ref announced, 1) == 0)
        {
            logger.GoogleTokenProviderReady(name, access.CredentialType, access.AccountEmail ?? access.CredentialType);
        }

        return new AccessToken(access.AccessToken, access.ExpiresAt, access.AccountEmail);
    }

    public void Dispose() => (source as IDisposable)?.Dispose();
}
