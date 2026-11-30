using System.Diagnostics;
using System.Net;
using Pernix.OutboxRelay.Core.Diagnostics;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

[Collection(TokenAuthCollection.Name)]
public sealed class PostgreSqlTokenFailureTests(TokenAuthPostgreSqlFixture postgres)
{
    private static readonly TimeSpan OpenDeadline = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan SlowFetch = TimeSpan.FromSeconds(7);

    [Fact]
    public async Task Failing_provider_makes_outbox_unreachable_and_recovery_restores_leadership_without_restart()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        using var gauges = new OutboxGauges(setup.Outbox);
        await using var relay = setup.Relay();
        using var client = relay.CreateClient();
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");
        await setup.InsertAsync();
        Assert.True(await setup.AllDeliveredAsync(), "warm-up row not delivered");

        setup.Tokens.Failing = true;
        await setup.WaitForStaleTokenAsync();
        await postgres.TerminateAsync(await setup.LeaderPidAsync());

        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseUnreachable), "event 104 not logged");
        var reason = setup.Events(TokenAuthRelay.DatabaseUnreachable)[0].State["Reason"];
        Assert.Contains($"token provider '{TokenAuthRelay.TokenProviderName}' failed (InvalidOperationException)", reason, StringComparison.Ordinal);
        Assert.True(await TokenAuthRelay.EventuallyStatusAsync(client, "/readyz", HttpStatusCode.ServiceUnavailable), "/readyz not 503");
        Assert.False(status.IsLeader);
        Assert.Equal([0d], gauges.Read(LeaderGauge.InstrumentName));
        Assert.Null(await setup.LockHolderAsync());

        await setup.InsertAsync();
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        Assert.Equal(1, await postgres.CountAsync(setup.Table));

        setup.Tokens.Failing = false;

        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseReachable), "event 105 not logged");
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "leadership not regained");
        Assert.True(await setup.AllDeliveredAsync(), "row inserted during the failure not delivered");
        Assert.True(await TokenAuthRelay.EventuallyStatusAsync(client, "/readyz", HttpStatusCode.OK), "/readyz not 200 after recovery");
        Assert.Equal([1d], gauges.Read(LeaderGauge.InstrumentName));
    }

    [Fact]
    public async Task Stale_token_is_refused_with_28P01_and_recovers_after_provider_switch()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        await using var relay = setup.Relay();
        using var client = relay.CreateClient();
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");

        var rotated = TokenAuthPostgreSqlFixture.NewPassword();
        await postgres.SetPasswordAsync(rotated);
        await postgres.TerminateAsync(await setup.LeaderPidAsync());

        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseUnreachable), "event 104 not logged");
        Assert.Contains("28P01", setup.Events(TokenAuthRelay.DatabaseUnreachable)[0].State["Reason"], StringComparison.Ordinal);
        Assert.True(await TokenAuthRelay.EventuallyStatusAsync(client, "/readyz", HttpStatusCode.ServiceUnavailable), "/readyz not 503");
        Assert.False(status.IsLeader);

        await setup.InsertAsync();
        setup.Tokens.Value = rotated;

        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseReachable), "event 105 not logged");
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "leadership not regained");
        Assert.True(await setup.AllDeliveredAsync(), "row not delivered after recovery");
    }

    [Fact]
    public async Task Slow_provider_fails_open_within_deadline_and_next_open_uses_completed_fetch()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        using var gauges = new OutboxGauges(setup.Outbox);
        await using var relay = setup.Relay();
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");

        // The pooled stats connection is open, so the session reopen is the only open that fetches.
        Assert.True(await LeadershipTests.EventuallyAsync(() => gauges.Read(OutboxGauges.Pending).Count == 1, TokenAuthRelay.Timeout), "no stats read");

        setup.Tokens.Delay = SlowFetch;
        setup.Tokens.Lifetime = TimeSpan.FromMinutes(5);
        await Task.Delay(TestPasswordTokenProvider.ShortLifetime, TestContext.Current.CancellationToken);
        var fetchesBefore = setup.Tokens.Fetches;
        await postgres.TerminateAsync(await setup.LeaderPidAsync());

        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseUnreachable), "event 104 not logged");
        var slowStart = setup.Tokens.FetchStarts.Last();
        var failedAfter = Stopwatch.GetElapsedTime(slowStart);
        Assert.True(setup.Tokens.Pending > 0, "open did not fail while the fetch was still running");
        Assert.True(failedAfter < OpenDeadline, $"open failed {failedAfter} after the fetch started, deadline {OpenDeadline}");
        Assert.Contains(
            $"token provider '{TokenAuthRelay.TokenProviderName}' failed (TimeoutException)",
            setup.Events(TokenAuthRelay.DatabaseUnreachable)[0].State["Reason"],
            StringComparison.Ordinal);

        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseReachable), "event 105 not logged");
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "leadership not regained");
        Assert.Equal(fetchesBefore + 1, setup.Tokens.Fetches);
        await setup.InsertAsync();
        Assert.True(await setup.AllDeliveredAsync(), "row not delivered after recovery");
    }
}
