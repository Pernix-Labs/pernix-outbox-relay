using System.Net;
using Pernix.OutboxRelay.Core.Diagnostics;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

[Collection(TokenAuthCollection.Name)]
public sealed class PostgreSqlTokenAuthTests(TokenAuthPostgreSqlFixture postgres)
{
    private static readonly TimeSpan StatsTimeout = TimeSpan.FromSeconds(20);

    [Fact]
    public async Task Token_without_password_or_username_passes_startup_leads_delivers_and_reports_stats()
    {
        Assert.DoesNotContain("Password", postgres.TokenConnectionString(), StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("Username", postgres.TokenConnectionString(), StringComparison.OrdinalIgnoreCase);

        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        using var gauges = new OutboxGauges(setup.Outbox);
        await setup.InsertAsync(3);
        await using var relay = setup.Relay();
        using var client = relay.CreateClient();

        Assert.True(setup.Tokens.Fetches >= 1, "startup validation fetched no token");
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");
        Assert.True(await setup.AllDeliveredAsync(), "rows not delivered");
        Assert.Equal(HttpStatusCode.OK, await TokenAuthRelay.StatusAsync(client, "/readyz"));

        var backend = await postgres.BackendAsync(await setup.LeaderPidAsync());
        Assert.Equal(TokenAuthPostgreSqlFixture.Role, backend.User);

        Assert.True(
            await LeadershipTests.EventuallyAsync(() => gauges.Read(OutboxGauges.Pending).Count == 1, StatsTimeout),
            "outbox.pending not reported");
        Assert.Equal([1d], gauges.Read(LeaderGauge.InstrumentName));
        Assert.Empty(setup.Events(TokenAuthRelay.DatabaseUnreachable));
    }
}
