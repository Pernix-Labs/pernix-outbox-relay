using Pernix.OutboxRelay.Core.Configuration;

namespace Pernix.OutboxRelay.Destination.Kafka;

internal static class KafkaSecurityValidator
{
    // Failures name paths and config identifiers only, never Password, Producer values or CaFile contents.
    public static void Validate(KafkaClusterOptions cluster, string path, KafkaCredentialSection credentials, TokenProviderSection tokenProviders, ICollection<string> failures)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(path);
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(tokenProviders);
        ArgumentNullException.ThrowIfNull(failures);

        if (cluster.Security is not { } security)
        {
            return;
        }

        foreach (var key in cluster.Producer.Keys)
        {
            if (KafkaSecurityPlan.IsOwned(key))
            {
                failures.Add($"{path}.Producer.{key}: set by Security; remove it");
            }
        }

        var securityPath = $"{path}.Security";
        if (security.Protocol is not { } protocol)
        {
            Add(failures, $"{securityPath}.Protocol", "required");
            return;
        }

        if (security.Tls is { } tls)
        {
            if (!KafkaSecurityPlan.IsTls(protocol))
            {
                Add(failures, $"{securityPath}.Tls", $"not allowed when Protocol is {protocol}");
            }
            else if (!string.IsNullOrWhiteSpace(tls.CaFile) && !IsReadable(tls.CaFile))
            {
                Add(failures, $"{securityPath}.Tls.CaFile", "file does not exist or cannot be read");
            }
        }

        var saslPath = $"{securityPath}.Sasl";
        if (!KafkaSecurityPlan.IsSasl(protocol))
        {
            if (security.Sasl is not null)
            {
                Add(failures, saslPath, $"not allowed when Protocol is {protocol}");
            }

            return;
        }

        if (security.Sasl?.Mechanism is not { } mechanism)
        {
            Add(failures, $"{saslPath}.Mechanism", $"required when Protocol is {protocol}");
            return;
        }

        var sasl = security.Sasl;
        if (mechanism == KafkaSaslMechanism.OAuthBearer)
        {
            if (!HasValue(sasl.TokenProvider))
            {
                Add(failures, $"{saslPath}.TokenProvider", "required when Mechanism is OAuthBearer");
            }
            else if (!tokenProviders.Contains(sasl.TokenProvider!))
            {
                Add(failures, $"{saslPath}.TokenProvider", $"token provider '{sasl.TokenProvider}' is not defined in TokenProviders");
            }

            if (HasValue(sasl.Credential))
            {
                Add(failures, $"{saslPath}.Credential", "not allowed when Mechanism is OAuthBearer");
            }

            return;
        }

        if (HasValue(sasl.TokenProvider))
        {
            Add(failures, $"{saslPath}.TokenProvider", "only allowed when Mechanism is OAuthBearer");
        }

        var credentialPath = $"{saslPath}.Credential";
        if (!HasValue(sasl.Credential))
        {
            Add(failures, credentialPath, $"required when Mechanism is {mechanism}");
        }
        else if (!credentials.TryGet(sasl.Credential!, out var credential))
        {
            Add(failures, credentialPath, $"credential '{sasl.Credential}' is not defined in KafkaCredentials");
        }
        else
        {
            if (!HasValue(credential.Username))
            {
                Add(failures, credentialPath, $"credential '{sasl.Credential}' has no Username");
            }

            if (!HasValue(credential.Password))
            {
                Add(failures, credentialPath, $"credential '{sasl.Credential}' has no Password");
            }
        }
    }

    // An enum value the binder refused leaves the setting null; its "must be one of" failure already names the path.
    private static void Add(ICollection<string> failures, string path, string text)
    {
        if (!failures.Any(f => f.StartsWith(path + ":", StringComparison.Ordinal)) || !text.StartsWith("required", StringComparison.Ordinal))
        {
            failures.Add($"{path}: {text}");
        }
    }

    private static bool IsReadable(string file)
    {
        try
        {
            using var stream = File.OpenRead(file);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            return false;
        }
    }

    private static bool HasValue(string? value) => !string.IsNullOrWhiteSpace(value);
}
