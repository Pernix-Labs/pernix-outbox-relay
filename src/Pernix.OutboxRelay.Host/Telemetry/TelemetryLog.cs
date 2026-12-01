namespace Pernix.OutboxRelay.Host.Telemetry;

internal static partial class TelemetryLog
{
    [LoggerMessage(
        EventId = 10,
        Level = LogLevel.Warning,
        Message = "OTLP export authorization failed: token provider {TokenProvider} ({Reason}). Telemetry export is failing until it recovers.")]
    public static partial void OtlpAuthorizationFailed(this ILogger logger, string tokenProvider, string reason);

    [LoggerMessage(
        EventId = 11,
        Level = LogLevel.Information,
        Message = "OTLP export authorization recovered: token provider {TokenProvider}")]
    public static partial void OtlpAuthorizationRecovered(this ILogger logger, string tokenProvider);
}
