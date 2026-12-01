using System.Globalization;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Integration.Tests.Delivery;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Http;

public sealed class HttpStopTests(PostgreSqlFixture postgres)
{
    private const int Rows = 10;

    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(30);

    // Past every budget and below the default SendTimeout (30 s), so sends stay in flight until the stop cuts them.
    private static readonly EndpointResponse Held = new(200, TimeSpan.FromSeconds(25));

    [Theory]
    [MemberData(nameof(DeliveryStopTests.StopBudgets), MemberType = typeof(DeliveryStopTests))]
    public async Task Stop_with_held_responses_ends_by_stop_budget_keeps_rows_and_second_relay_delivers_them(string budget, string shutdownTimeout)
    {
        var stopBudget = TimeSpan.Parse(budget, CultureInfo.InvariantCulture);
        await using var endpoint = await HttpTestEndpoint.StartAsync();
        endpoint.Respond = _ => Held;
        var setup = await HttpOutbox.CreateAsync(postgres, url: endpoint.Url("/stop/{id}"));

        await using var relay = DeliveryStopTests.WithStopBudget(setup.Relay(), budget, shutdownTimeout);
        var host = relay.Services.GetRequiredService<IHost>();
        Assert.Equal(TimeSpan.Parse(shutdownTimeout, CultureInfo.InvariantCulture), relay.Services.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout);
        var status = relay.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TimeSpan.FromSeconds(10)), "no leader");

        var ids = await setup.InsertAsync([.. Enumerable.Range(1, Rows).Select(i => new HttpRow($"k{i}", i.ToString(CultureInfo.InvariantCulture)))]);
        Assert.True(await LeadershipTests.EventuallyAsync(() => endpoint.Requests.Count > 0, TimeSpan.FromSeconds(10)), "no send in flight");

        var stop = await RelayStopClock.StopAsync(host);

        Assert.True(stop.Relay < stopBudget, DeliveryStopTests.StopMessage(stop, stopBudget, TimeSpan.Zero));
        // 134 is unit-only (DeliveryTermStopBudgetTests): Http DisposeAsync is synchronous.
        Assert.True(DeliveryStopTests.Logged(setup.Logs, DeliveryStopTests.StopAbandoned), "114 not logged");
        Assert.Equal(Rows, await setup.CountAsync());

        var heldUpTo = endpoint.Requests.Max(r => r.Sequence);
        endpoint.Respond = _ => EndpointResponse.Ok;
        await using var second = setup.Relay();
        _ = second.Services.GetRequiredService<IHost>();
        Assert.True(await setup.DrainedAsync(DeliveryTimeout), "second relay did not drain the rows");

        var delivered = endpoint.Requests.Where(r => r.Sequence > heldUpTo).Select(r => r.Path).ToHashSet();
        Assert.Equal(ids.Select(id => $"/stop/{id}").ToHashSet(), delivered);
    }
}
