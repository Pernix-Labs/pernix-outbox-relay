namespace Pernix.OutboxRelay.Credentials.Google;

public sealed class GoogleCloudSqlOptions
{
    public const string DefaultScope = "https://www.googleapis.com/auth/sqlservice.login";

    public string? Principal { get; set; }

    public string[]? Scopes { get; set; }
}
