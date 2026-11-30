using System.Diagnostics.CodeAnalysis;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Destination.Kafka;

internal sealed class KafkaClusterSection : IRelaySectionValidator
{
    internal const string Key = "KafkaClusters";
    private readonly Dictionary<string, KafkaClusterOptions> clusters = new(StringComparer.OrdinalIgnoreCase);
    private readonly IReadOnlyList<string> failures;

    public KafkaClusterSection(RelayConfiguration configuration)
        : this(configuration, new KafkaCredentialSection(configuration), new TokenProviderSection(configuration, [], TimeProvider.System))
    {
    }

    public KafkaClusterSection(RelayConfiguration configuration, KafkaCredentialSection credentials, TokenProviderSection tokenProviders)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(tokenProviders);

        // Elements are bound one by one: binding a whole dictionary silently drops elements that fail to convert.
        var allFailures = new List<string>();
        foreach (var section in configuration.Section.GetSection(Key).GetChildren())
        {
            var path = $"{Key}[{section.Key}]";
            var clusterFailures = new List<string>();
            var cluster = RelayOptionsBinder.BindSection<KafkaClusterOptions>(section, path, clusterFailures);
            KafkaSecurityValidator.Validate(cluster, path, credentials, tokenProviders, clusterFailures);
            if (clusterFailures.Count == 0)
            {
                cluster.SecurityPlan = KafkaSecurityPlan.Build(section.Key, cluster.Security, credentials, tokenProviders);
            }

            clusters[section.Key] = cluster;
            allFailures.AddRange(clusterFailures);
        }

        failures = allFailures.Distinct(StringComparer.Ordinal).ToList();
    }

    // Bound once in the constructor from RelayConfiguration.Section, the same section RelayStartupValidator passes.
    public IReadOnlyList<string> Validate(IConfiguration section) => failures;

    internal bool TryGet(string name, [NotNullWhen(true)] out KafkaClusterOptions? cluster) => clusters.TryGetValue(name, out cluster);
}
