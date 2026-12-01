namespace Pernix.OutboxRelay.Host.Telemetry;

internal sealed class OtlpTelemetryOptions
{
    public OtlpOptions? Otlp { get; set; }
}

internal sealed class OtlpOptions
{
    public string? AuthorizationTokenProvider { get; set; }
}
