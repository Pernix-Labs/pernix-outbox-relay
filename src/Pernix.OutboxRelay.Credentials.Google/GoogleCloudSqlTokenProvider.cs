using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

internal sealed class GoogleCloudSqlTokenProvider : ITokenProvider, IDisposable
{
    private readonly string name;
    private readonly string? principal;
    private readonly IGoogleAccessTokenSource source;
    private readonly ILogger logger;
    private int announced;

    internal GoogleCloudSqlTokenProvider(string name, string? principal, IGoogleAccessTokenSource source, ILogger logger)
    {
        this.name = name ?? throw new ArgumentNullException(nameof(name));
        this.principal = principal?.Trim();
        this.source = source ?? throw new ArgumentNullException(nameof(source));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
    {
        var access = await source.GetAsync(cancellationToken).ConfigureAwait(false);
        var email = principal ?? access.AccountEmail;

        // A null user is reported to the caller, which then requires Username in the connection string.
        var token = new AccessToken(access.AccessToken, access.ExpiresAt, GoogleCloudSqlUser.FromEmail(email));

        if (Interlocked.Exchange(ref announced, 1) == 0)
        {
            logger.GoogleCloudSqlTokenProviderReady(name, access.CredentialType, email, token.Principal);
        }

        return token;
    }

    public void Dispose() => (source as IDisposable)?.Dispose();
}
