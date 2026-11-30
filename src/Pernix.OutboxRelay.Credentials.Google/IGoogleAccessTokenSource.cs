namespace Pernix.OutboxRelay.Credentials.Google;

internal interface IGoogleAccessTokenSource
{
    ValueTask<GoogleAccessToken> GetAsync(CancellationToken cancellationToken);
}

internal readonly record struct GoogleAccessToken(string AccessToken, DateTimeOffset ExpiresAt, string? AccountEmail, string CredentialType)
{
    // The record default would print AccessToken.
    public override string ToString() => "GoogleAccessToken";
}
