namespace Pernix.OutboxRelay.Credentials.Google;

public sealed class GoogleCloudTelemetryOptions
{
    public static readonly IReadOnlyList<string> DefaultScopes =
    [
        "https://www.googleapis.com/auth/trace.append",
        "https://www.googleapis.com/auth/monitoring.write",
    ];

    public string[]? Scopes { get; set; }
}
