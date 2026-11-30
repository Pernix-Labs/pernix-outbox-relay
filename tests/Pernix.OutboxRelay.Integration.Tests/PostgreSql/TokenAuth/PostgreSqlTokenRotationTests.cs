using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

[Collection(TokenAuthCollection.Name)]
public sealed class PostgreSqlTokenRotationTests(TokenAuthPostgreSqlFixture postgres)
{
    [Fact]
    public async Task Rotated_password_keeps_old_session_and_reopens_with_new_token()
    {
        await using var setup = await TokenAuthRelay.CreateAsync(postgres);
        await using var relay = setup.Relay();
        var status = TokenAuthRelay.StatusOf(relay);
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "no leader");
        await setup.InsertAsync(3);
        Assert.True(await setup.AllDeliveredAsync(), "rows not delivered before rotation");
        var oldPid = await setup.LeaderPidAsync();

        var rotated = TokenAuthPostgreSqlFixture.NewPassword();
        await postgres.SetPasswordAsync(rotated);
        setup.Tokens.Value = rotated;

        await setup.WaitForStaleTokenAsync();
        await setup.InsertAsync(3);
        Assert.True(await setup.AllDeliveredAsync(), "rows not delivered on the old session after rotation");
        Assert.Equal(oldPid, await setup.LockHolderAsync());
        Assert.True(status.IsLeader);

        await postgres.TerminateAsync(oldPid);

        int? newPid = null;
        Assert.True(
            await LeadershipTests.EventuallyAsync(async () => (newPid = await setup.LockHolderAsync()) is { } pid && pid != oldPid, TokenAuthRelay.Timeout),
            "leadership not regained on a new session");
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TokenAuthRelay.Timeout), "worker not leader after reopen");
        Assert.Equal(TokenAuthPostgreSqlFixture.Role, (await postgres.BackendAsync(newPid!.Value)).User);
        Assert.Contains(rotated, setup.Tokens.Issued);

        await setup.InsertAsync(3);
        Assert.True(await setup.AllDeliveredAsync(), "rows not delivered after reopen");
        Assert.Equal(9, setup.Inserted.Count);
    }
}
