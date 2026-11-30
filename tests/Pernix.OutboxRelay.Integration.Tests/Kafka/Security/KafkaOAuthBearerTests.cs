using System.Diagnostics;
using Pernix.OutboxRelay.Integration.Tests.Delivery;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

[Collection(SecureKafkaCollection.Name)]
public sealed class KafkaOAuthBearerTests(PostgreSqlFixture postgres, SecureKafkaFixture kafka)
{
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(60);

    // Token expiry (15 s) plus message.timeout.ms (30 s) of a None send, with slack.
    private static readonly TimeSpan FaultTimeout = TimeSpan.FromSeconds(120);

    private static readonly TimeSpan ShortLifetime = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan RefreshRun = TimeSpan.FromSeconds(45);

    [Fact]
    public async Task Oauthbearer_with_ca_file_passes_startup_describe_and_delivers()
    {
        var setup = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.OAuth);
        await using var relay = setup.Relay();

        // Startup describes the topic through the admin client before any worker runs, so a started host proves the admin path.
        _ = relay.Services;
        Assert.True(setup.Tokens.Fetches >= 1, "admin client fetched no token");

        await setup.InsertTagAsync(1);
        await setup.InsertTagAsync(2);

        Assert.True(await EmptyAsync(setup), "rows not delivered");
        Assert.Equal(new HashSet<int> { 1, 2 }, await setup.ConsumeDistinctTagsAsync(kafka, 2, DeliveryTimeout));
        KafkaSecurityLogSecrecyTests.AssertSecretFree(kafka, setup);
    }

    [Fact]
    public async Task Short_lived_tokens_refresh_across_reauthentication_without_destination_fault()
    {
        var setup = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.OAuth, tokenLifetime: ShortLifetime);
        using var counters = new FaultCounters(setup.Outbox);
        await using var relay = setup.Relay();
        _ = relay.Services;

        var tag = 0;
        var run = Stopwatch.StartNew();
        while (run.Elapsed < RefreshRun)
        {
            await setup.InsertTagAsync(++tag);
            await Task.Delay(250, TestContext.Current.CancellationToken);
        }

        Assert.True(await EmptyAsync(setup), "rows not delivered");
        Assert.Equal(Enumerable.Range(1, tag).ToHashSet(), await setup.ConsumeDistinctTagsAsync(kafka, tag, DeliveryTimeout));
        Assert.True(setup.Tokens.Issued.Count >= 2, $"{setup.Tokens.Issued.Count} tokens issued, expected >= 2");
        Assert.Equal(0, counters.Count(FaultCounters.DestinationFaults, SecureRelaySetup.Destination));
        Assert.False(setup.Logs.Has(KafkaSecurityLogSecrecyTests.KafkaTokenRefreshFailed));
        KafkaSecurityLogSecrecyTests.AssertSecretFree(kafka, setup);
    }

    [Fact]
    public async Task Provider_failure_faults_destination_and_recovery_resumes_without_restart()
    {
        var setup = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.OAuth, tokenLifetime: ShortLifetime);
        using var counters = new FaultCounters(setup.Outbox);
        await using var relay = setup.Relay();
        _ = relay.Services;

        await setup.InsertTagAsync(1);
        Assert.True(await EmptyAsync(setup), "warm-up row not delivered");

        setup.Tokens.Failing = true;
        var tag = 1;
        var faulted = Stopwatch.StartNew();
        while (counters.Count(FaultCounters.DestinationFaults, SecureRelaySetup.Destination) == 0)
        {
            Assert.True(faulted.Elapsed < FaultTimeout, "no DestinationFault while the token provider fails");
            await setup.InsertTagAsync(++tag);
            await Task.Delay(1000, TestContext.Current.CancellationToken);
        }

        Assert.True(setup.Logs.Has(KafkaSecurityLogSecrecyTests.KafkaTokenRefreshFailed), "event 205 not logged");
        Assert.True(setup.Logs.Has("DeliveryPaused"), "DeliveryPaused not logged");
        Assert.True(await setup.CountAsync() > 0, "no rows held while the token provider fails");
        Assert.Equal(0, await setup.CountChargedAsync());

        var issued = setup.Tokens.Issued.Count;
        setup.Tokens.Failing = false;

        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, FaultTimeout), "rows not delivered after recovery");
        Assert.True(setup.Tokens.Issued.Count > issued, "no token issued after recovery");
        Assert.Equal(Enumerable.Range(1, tag).ToHashSet(), await setup.ConsumeDistinctTagsAsync(kafka, tag, DeliveryTimeout));
        KafkaSecurityLogSecrecyTests.AssertSecretFree(kafka, setup);
    }

    private static Task<bool> EmptyAsync(SecureRelaySetup setup) =>
        LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout);
}
