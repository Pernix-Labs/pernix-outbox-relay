using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

[Collection(SecureKafkaCollection.Name)]
public sealed class KafkaSaslPlainTests(PostgreSqlFixture postgres, SecureKafkaFixture kafka)
{
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task Plain_with_kafka_credentials_delivers()
    {
        var setup = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.Plain);
        await using var relay = setup.Relay();
        _ = relay.Services;

        await setup.InsertTagAsync(1);
        await setup.InsertTagAsync(2);

        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout), "rows not delivered");
        Assert.Equal(new HashSet<int> { 1, 2 }, await setup.ConsumeDistinctTagsAsync(kafka, 2, DeliveryTimeout));
        KafkaSecurityLogSecrecyTests.AssertSecretFree(kafka, setup);
    }
}
