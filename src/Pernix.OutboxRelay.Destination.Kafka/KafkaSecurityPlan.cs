using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;

namespace Pernix.OutboxRelay.Destination.Kafka;

internal sealed class KafkaSecurityPlan
{
    private const string OAuthBearerPrefix = "sasl.oauthbearer.";

    // Checked against Producer keys when Security is present. Every other sasl.oauthbearer. key is owned by prefix.
    internal static readonly IReadOnlySet<string> OwnedKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "security.protocol",
        "sasl.mechanism",
        "sasl.mechanisms",
        "sasl.username",
        "sasl.password",
        "sasl.oauthbearer.config",
        "sasl.oauthbearer.method",
        "sasl.oauthbearer.client.id",
        "sasl.oauthbearer.client.secret",
        "sasl.oauthbearer.scope",
        "sasl.oauthbearer.token.endpoint.url",
        "sasl.oauthbearer.extensions",
        "enable.sasl.oauthbearer.unsecure.jwt",
        "ssl.ca.location",
        "ssl.ca.pem",
        "ssl.ca.certificate.stores",
        "enable.ssl.certificate.verification",
        "ssl.endpoint.identification.algorithm",
    };

    private KafkaSecurityPlan(IReadOnlyList<KeyValuePair<string, string>> keys, KafkaOAuthBearer? oAuthBearer)
    {
        Keys = keys;
        OAuthBearer = oAuthBearer;
    }

    public IReadOnlyList<KeyValuePair<string, string>> Keys { get; }

    public KafkaOAuthBearer? OAuthBearer { get; }

    internal static bool IsOwned(string key)
    {
        var canonical = KafkaClientSettings.ForcedAliases.TryGetValue(key, out var alias) ? alias : key;
        return OwnedKeys.Contains(canonical) || canonical.StartsWith(OAuthBearerPrefix, StringComparison.Ordinal);
    }

    internal static bool IsTls(KafkaSecurityProtocol protocol) => protocol is KafkaSecurityProtocol.Ssl or KafkaSecurityProtocol.SaslSsl;

    internal static bool IsSasl(KafkaSecurityProtocol protocol) => protocol is KafkaSecurityProtocol.SaslPlaintext or KafkaSecurityProtocol.SaslSsl;

    internal static KafkaSecurityPlan? Build(string cluster, KafkaSecurityOptions? security, KafkaCredentialSection credentials, TokenProviderSection tokenProviders)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(tokenProviders);

        if (security is null)
        {
            return null;
        }

        var protocol = security.Protocol ?? throw new InvalidOperationException($"Kafka cluster '{cluster}' has no Security.Protocol.");
        var keys = new List<KeyValuePair<string, string>> { new("security.protocol", ProtocolName(protocol)) };
        KafkaOAuthBearer? oAuthBearer = null;

        if (IsSasl(protocol))
        {
            var sasl = security.Sasl ?? throw new InvalidOperationException($"Kafka cluster '{cluster}' has no Security.Sasl.");
            var mechanism = sasl.Mechanism ?? throw new InvalidOperationException($"Kafka cluster '{cluster}' has no Security.Sasl.Mechanism.");
            keys.Add(new("sasl.mechanism", MechanismName(mechanism)));
            if (mechanism == KafkaSaslMechanism.OAuthBearer)
            {
                var name = sasl.TokenProvider!;
                keys.Add(new("sasl.oauthbearer.method", "default"));
                keys.Add(new("enable.sasl.oauthbearer.unsecure.jwt", "false"));
                oAuthBearer = new KafkaOAuthBearer(cluster, name, new DeferredTokenProvider(tokenProviders, name));
            }
            else
            {
                if (!credentials.TryGet(sasl.Credential!, out var credential))
                {
                    throw new InvalidOperationException($"Kafka cluster '{cluster}' names an undefined credential.");
                }

                keys.Add(new("sasl.username", credential.Username!));
                keys.Add(new("sasl.password", credential.Password!));
            }
        }

        if (IsTls(protocol))
        {
            keys.Add(new("enable.ssl.certificate.verification", "true"));
            keys.Add(new("ssl.endpoint.identification.algorithm", "https"));

            // probe: librdkafka searches the standard system CA paths, independent of the static OpenSSL default paths.
            var caFile = security.Tls?.CaFile;
            keys.Add(new("ssl.ca.location", string.IsNullOrWhiteSpace(caFile) ? "probe" : caFile));
        }

        return new KafkaSecurityPlan(keys, oAuthBearer);
    }

    private static string ProtocolName(KafkaSecurityProtocol protocol) => protocol switch
    {
        KafkaSecurityProtocol.Plaintext => "plaintext",
        KafkaSecurityProtocol.Ssl => "ssl",
        KafkaSecurityProtocol.SaslPlaintext => "sasl_plaintext",
        KafkaSecurityProtocol.SaslSsl => "sasl_ssl",
        _ => throw new ArgumentOutOfRangeException(nameof(protocol), protocol, "Unknown Security.Protocol."),
    };

    private static string MechanismName(KafkaSaslMechanism mechanism) => mechanism switch
    {
        KafkaSaslMechanism.Plain => "PLAIN",
        KafkaSaslMechanism.ScramSha256 => "SCRAM-SHA-256",
        KafkaSaslMechanism.ScramSha512 => "SCRAM-SHA-512",
        KafkaSaslMechanism.OAuthBearer => "OAUTHBEARER",
        _ => throw new ArgumentOutOfRangeException(nameof(mechanism), mechanism, "Unknown Security.Sasl.Mechanism."),
    };

    // Resolves the shared provider on first use, so a cluster no destination uses never creates its provider.
    private sealed class DeferredTokenProvider(TokenProviderSection section, string name) : ITokenProvider
    {
        private ITokenProvider? provider;

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            var resolved = Volatile.Read(ref provider);
            if (resolved is null)
            {
                resolved = section.Get(name);
                Volatile.Write(ref provider, resolved);
            }

            return resolved.GetTokenAsync(cancellationToken);
        }
    }
}

internal sealed record KafkaOAuthBearer(string Cluster, string ProviderName, ITokenProvider Provider);
