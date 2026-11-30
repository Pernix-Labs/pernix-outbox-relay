namespace Pernix.OutboxRelay.Credentials.Google;

// Cloud SQL names a service account IAM database user after its email without the ".gserviceaccount.com" suffix.
internal static class GoogleCloudSqlUser
{
    private const string ServiceAccountSuffix = ".gserviceaccount.com";

    public static string? FromEmail(string? email) =>
        email is not null && email.EndsWith(ServiceAccountSuffix, StringComparison.OrdinalIgnoreCase)
            ? email[..^ServiceAccountSuffix.Length]
            : email;
}
