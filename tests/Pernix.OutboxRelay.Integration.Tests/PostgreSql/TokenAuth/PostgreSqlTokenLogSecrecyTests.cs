using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

[Collection(TokenAuthCollection.Name)]
public sealed class PostgreSqlTokenLogSecrecyTests(TokenAuthPostgreSqlFixture postgres)
{
    [Fact]
    public async Task Connect_rotation_failure_and_recovery_never_log_a_token()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        setup.Settings["Logging:LogLevel:Default"] = "Trace";
        await using var relay = setup.Relay();
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");
        await setup.InsertAsync();
        Assert.True(await setup.AllDeliveredAsync(), "row not delivered on connect");

        var rotated = TokenAuthPostgreSqlFixture.NewPassword();
        await postgres.SetPasswordAsync(rotated);
        setup.Tokens.Value = rotated;
        await setup.WaitForStaleTokenAsync();
        await postgres.TerminateAsync(await setup.LeaderPidAsync());
        await setup.InsertAsync();
        Assert.True(await setup.AllDeliveredAsync(), "row not delivered after rotation");

        // The fake's failure message carries the current token.
        setup.Tokens.Failing = true;
        await setup.WaitForStaleTokenAsync();
        await postgres.TerminateAsync(await setup.LeaderPidAsync());
        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseUnreachable), "event 104 not logged");

        setup.Tokens.Failing = false;
        Assert.True(await setup.LoggedAsync(TokenAuthRelay.DatabaseReachable), "event 105 not logged");
        await setup.InsertAsync();
        Assert.True(await setup.AllDeliveredAsync(), "row not delivered after recovery");

        string[] secrets = [.. setup.Secrets];
        Assert.True(secrets.Length >= 2, "expected the old and the rotated token");
        var entries = setup.Logs.Entries;
        Assert.NotEmpty(entries);
        Assert.All(entries, e => Assert.All(secrets, secret =>
        {
            Assert.DoesNotContain(secret, e.Message, StringComparison.Ordinal);
            Assert.All(e.State.Values, v => Assert.DoesNotContain(secret, v, StringComparison.Ordinal));
        }));
    }
}
