namespace Pernix.OutboxRelay.Destination.Kafka;

internal sealed class KafkaCredential
{
    public string? Username { get; set; }
    public string? Password { get; set; }
}
