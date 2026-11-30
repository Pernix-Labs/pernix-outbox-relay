namespace Pernix.OutboxRelay.Credentials.Google;

public sealed class GoogleManagedKafkaOptions
{
    public const string DefaultScope = "https://www.googleapis.com/auth/cloud-platform";

    public string? Principal { get; set; }

    public string[]? Scopes { get; set; }
}
