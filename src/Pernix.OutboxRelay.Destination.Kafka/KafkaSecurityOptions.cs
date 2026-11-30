namespace Pernix.OutboxRelay.Destination.Kafka;

internal sealed class KafkaSecurityOptions
{
    public KafkaSecurityProtocol? Protocol { get; set; }
    public KafkaSaslOptions? Sasl { get; set; }
    public KafkaTlsOptions? Tls { get; set; }
}

internal sealed class KafkaSaslOptions
{
    public KafkaSaslMechanism? Mechanism { get; set; }
    public string? TokenProvider { get; set; }
    public string? Credential { get; set; }
}

internal sealed class KafkaTlsOptions
{
    public string? CaFile { get; set; }
}

internal enum KafkaSecurityProtocol
{
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

internal enum KafkaSaslMechanism
{
    Plain,
    ScramSha256,
    ScramSha512,
    OAuthBearer,
}
