using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

internal static partial class GoogleLog
{
    [LoggerMessage(EventId = 400, Level = LogLevel.Information, Message = "Google token provider {TokenProvider} uses {CredentialType} as {Principal}")]
    public static partial void GoogleTokenProviderReady(this ILogger logger, string tokenProvider, string credentialType, string principal);

    [LoggerMessage(EventId = 401, Level = LogLevel.Debug, Message = "Google credential {CredentialType} reports no access token expiry, using {FallbackLifetime}")]
    public static partial void GoogleTokenExpiryUnknown(this ILogger logger, string credentialType, TimeSpan fallbackLifetime);

    [LoggerMessage(EventId = 402, Level = LogLevel.Information, Message = "Google token provider {TokenProvider} uses {CredentialType} as {Principal}, Cloud SQL user {DatabaseUser}")]
    public static partial void GoogleCloudSqlTokenProviderReady(this ILogger logger, string tokenProvider, string credentialType, string? principal, string? databaseUser);
}
