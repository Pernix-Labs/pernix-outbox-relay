using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Destination.Kafka;
using Microsoft.Extensions.Logging.Abstractions;

namespace Pernix.OutboxRelay.Benchmarks.Infrastructure;

internal static class KafkaMock
{
    public const string Topic = "bench";
    public const string DeadLetterTopic = "bench-dlq";
    public const string DeadLetterName = "bench-dlq";
    private const string ClusterName = "mock";
    private const int MaxMessageBytes = 1_048_588;

    public static IDestination Create(OrderingMode mode) => Create(Workload.Destination, KafkaAddressMap.ForTopic(Topic), mode, []);

    public static IDestination CreateDeadLetter(OrderingMode mode) =>
        Create(DeadLetterName, KafkaAddressMap.ForTopic(DeadLetterTopic), mode, [Workload.Outbox]);

    // Dead-letter Routes { bench: bench-dlq }.
    public static IDestination CreateDeadLetterRoutes(OrderingMode mode) =>
        Create(DeadLetterName, KafkaAddressMap.ForRoutes(new Dictionary<string, string> { [Workload.Route] = DeadLetterTopic }), mode, [Workload.Outbox]);

    private static IDestination Create(string name, KafkaAddressMap addresses, OrderingMode mode, IReadOnlyList<string> deadLetterOf)
    {
        var cluster = new KafkaClusterOptions { BootstrapServers = "localhost:1" };
        cluster.Producer["test.mock.num.brokers"] = "1";
        var settings = KafkaClientSettings.Build(cluster, mode);

        // Pre-filled so ValidateAsync skips the admin describe.
        foreach (var address in addresses.Distinct)
        {
            address.Config = new TopicConfig(MaxMessageBytes, false);
        }

        return new KafkaDestination(
            name, addresses, ClusterName, settings, probe: false, deadLetterOf, KafkaDestinationFactory.BuildProducer, NullLogger.Instance);
    }
}
