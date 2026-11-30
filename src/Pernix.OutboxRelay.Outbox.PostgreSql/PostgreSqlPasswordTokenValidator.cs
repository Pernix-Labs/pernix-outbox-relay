using Npgsql;
using Pernix.OutboxRelay.Core.Configuration;

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

internal static class PostgreSqlPasswordTokenValidator
{
    public static void Validate(
        string path,
        string tokenProvider,
        string? connectionString,
        TokenProviderSection tokenProviders,
        ICollection<string> failures)
    {
        if (!tokenProviders.Contains(tokenProvider))
        {
            failures.Add($"{path}.PasswordTokenProvider: token provider '{tokenProvider}' is not defined in TokenProviders");
        }

        if (connectionString is null)
        {
            return;
        }

        NpgsqlConnectionStringBuilder builder;
        try
        {
            builder = new NpgsqlConnectionStringBuilder(connectionString);
        }
        catch (Exception)
        {
            // CreateStore reports the sanitized parse failure.
            return;
        }

        if (!string.IsNullOrEmpty(builder.Password))
        {
            failures.Add($"{path}.Connection: connection string sets Password; remove it when PasswordTokenProvider is set");
        }

        if (!string.IsNullOrEmpty(builder.Passfile))
        {
            failures.Add($"{path}.Connection: connection string sets Passfile; remove it when PasswordTokenProvider is set");
        }

        if (!PostgreSqlHosts.AreLocal(builder.Host))
        {
            if (builder.SslMode is not (SslMode.VerifyCA or SslMode.VerifyFull))
            {
                failures.Add($"{path}.Connection: SSL Mode must be VerifyCA or VerifyFull when PasswordTokenProvider is set and Host is not local");
            }

            // Npgsql 10 ignores it, but setting it signals intent to skip verification, so it is refused.
#pragma warning disable CS0618
            if (builder.TrustServerCertificate)
#pragma warning restore CS0618
            {
                failures.Add($"{path}.Connection: Trust Server Certificate is not allowed when PasswordTokenProvider is set and Host is not local");
            }
        }

        if (!string.IsNullOrEmpty(builder.RootCertificate) && !IsReadable(builder.RootCertificate))
        {
            failures.Add($"{path}.Connection: Root Certificate file does not exist or cannot be read");
        }
    }

    private static bool IsReadable(string file)
    {
        try
        {
            File.OpenRead(file).Dispose();
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }
}
