using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Destination.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Kafka.Security;

public sealed class KafkaOAuthBearerDeadLetterTests
{
    [Fact]
    public async Task Dead_letter_producer_gets_the_cluster_refresher_and_shares_its_provider()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["KafkaClusters:Main:BootstrapServers"] = "b:9092",
            ["KafkaClusters:Main:Security:Protocol"] = "SaslSsl",
            ["KafkaClusters:Main:Security:Sasl:Mechanism"] = "OAuthBearer",
            ["KafkaClusters:Main:Security:Sasl:TokenProvider"] = "gcp",
            ["TokenProviders:gcp:Kind"] = "Fake",
            ["Destinations:0:Name"] = "Orders",
            ["Destinations:0:Transport"] = "Kafka",
            ["Destinations:0:Kafka:Cluster"] = "Main",
            ["Destinations:0:Kafka:Topic"] = "orders.events",
            ["Destinations:1:Name"] = "OrdersDead",
            ["Destinations:1:Transport"] = "Kafka",
            ["Destinations:1:Kafka:Cluster"] = "Main",
            ["Destinations:1:Kafka:Topic"] = "orders.dead",
            ["Outboxes:0:Name"] = "Orders",
            ["Outboxes:0:Destination"] = "Orders",
            ["Outboxes:0:DeadLetter:Destination"] = "OrdersDead",
        }).Build();
        var relayConfiguration = new RelayConfiguration(configuration);
        var clusters = new KafkaClusterSection(
            relayConfiguration,
            new KafkaCredentialSection(relayConfiguration),
            new TokenProviderSection(relayConfiguration, [new FakeFactory()], TimeProvider.System));
        Assert.Empty(clusters.Validate(relayConfiguration.Section));
        Assert.True(clusters.TryGet("Main", out var cluster));

        var built = new Dictionary<string, KafkaOAuthBearer?>();
        var building = string.Empty;
        var factory = new KafkaDestinationFactory(NullLoggerFactory.Instance, clusters, (ProducerConfig _, KafkaOAuthBearer? oAuthBearer, Microsoft.Extensions.Logging.ILogger _, Action<Error> _, KafkaReportHandler _) =>
        {
            built[building] = oAuthBearer;
            return new FakeProducer();
        });
        var relay = RelayOptionsBinder.Bind(configuration);

        foreach (var destination in relay.Destinations)
        {
            Assert.Empty(factory.Validate(destination, $"Destinations[{destination.Name}]", relay));
            factory.AddressesOf(destination.Name!).Single!.Config = new TopicConfig(1_000_000, Compacted: false);
            await using var created = factory.Create(destination, new DestinationContext(OrderingMode.None));
            building = destination.Name!;
            _ = created.SendAsync(KafkaHarness.Message([1], [1]), CancellationToken.None);
        }

        var main = built["Orders"];
        var deadLetter = built["OrdersDead"];
        Assert.NotNull(main);
        Assert.NotNull(deadLetter);
        Assert.Same(cluster.SecurityPlan!.OAuthBearer, deadLetter);
        Assert.Same(main.Provider, deadLetter.Provider);
    }

    private sealed class FakeFactory : ITokenProviderFactory
    {
        public string Kind => "Fake";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => new FakeProvider();
    }

    private sealed class FakeProvider : ITokenProvider
    {
        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult(new AccessToken("token", DateTimeOffset.UtcNow.AddHours(1), "principal"));
    }
}
