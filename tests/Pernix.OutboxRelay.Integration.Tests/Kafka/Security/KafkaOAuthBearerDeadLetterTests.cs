using System.Globalization;
using System.Text;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

[Collection(SecureKafkaCollection.Name)]
public sealed class KafkaOAuthBearerDeadLetterTests(PostgreSqlFixture postgres, SecureKafkaFixture kafka)
{
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task Oversized_row_is_dead_lettered_over_oauthbearer_with_dead_letter_headers()
    {
        var setup = await SecureRelaySetup.CreateAsync(
            postgres,
            kafka,
            SecureListener.OAuth,
            topicConfigs: new Dictionary<string, string> { ["max.message.bytes"] = "1024" },
            deadLetter: true);
        await using var relay = setup.Relay();
        _ = relay.Services;

        var key = "big"u8.ToArray();
        var payload = new byte[2048];
        var id = await setup.InsertAsync(key, payload, new Dictionary<string, string> { ["type"] = "Order" });

        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout), "row not dead-lettered");
        var record = Assert.Single(await kafka.ConsumeAllAsync(setup.DeadLetterTopic!, 1, DeliveryTimeout));
        Assert.Equal(key, record.Message.Key);
        Assert.Equal(payload, record.Message.Value);

        var headers = record.Message.Headers.ToDictionary(h => h.Key, h => Encoding.UTF8.GetString(h.GetValueBytes()));
        Assert.Equal("Order", headers["type"]);
        Assert.False(string.IsNullOrWhiteSpace(headers["x-dead-letter-reason"]));
        Assert.Equal("1", headers["x-retry-attempts"]);
        Assert.Equal(SecureRelaySetup.Destination, headers["x-original-destination"]);
        Assert.Equal(setup.Outbox, headers["x-original-outbox"]);
        Assert.Equal(id.ToString(CultureInfo.InvariantCulture), headers["x-original-id"]);
        Assert.True(headers.ContainsKey("x-failed-at"), "missing x-failed-at");
        Assert.Empty(await kafka.ConsumeAllAsync(setup.Topic, 1, TimeSpan.FromSeconds(5)));
        KafkaSecurityLogSecrecyTests.AssertSecretFree(kafka, setup);
    }
}
