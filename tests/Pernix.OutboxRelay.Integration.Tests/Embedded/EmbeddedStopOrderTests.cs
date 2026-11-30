using System.Diagnostics;
using System.Globalization;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Destination.Http;
using Pernix.OutboxRelay.Hosting;
using Pernix.OutboxRelay.Integration.Tests.Delivery;
using Pernix.OutboxRelay.Integration.Tests.Http;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Embedded;

public sealed class EmbeddedStopOrderTests(PostgreSqlFixture postgres)
{
    private const string StopBudget = "00:00:08";
    private const string ShutdownTimeout = "00:00:09";

    private static readonly TimeSpan SlowStop = TimeSpan.FromSeconds(3);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Slow_service_registered_after_the_relay_does_not_push_relay_stop_past_T0_plus_budget()
    {
        var budget = TimeSpan.Parse(StopBudget, CultureInfo.InvariantCulture);
        await using var endpoint = await HttpTestEndpoint.StartAsync();

        endpoint.Respond = _ => new EndpointResponse(200, TimeSpan.FromSeconds(25));
        var setup = await HttpOutbox.CreateAsync(postgres, url: endpoint.Url("/embedded-stop/{id}"));
        setup.Settings["StopBudget"] = StopBudget;

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(EmbeddedRelayHost.Prefixed(setup.Settings));
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["HostOptions:ShutdownTimeout"] = ShutdownTimeout });
        builder.Services.AddSingleton<ILoggerProvider>(setup.Logs);
        builder.AddOutboxRelay().AddPostgreSqlOutbox().AddHttpDestination();
        var slow = new SlowStopService(SlowStop);
        builder.Services.AddHostedService(_ => slow);

        await using var app = builder.Build();
        await app.StartAsync(Ct);

        var clock = Stopwatch.StartNew();
        var t0 = TimeSpan.MinValue;
        app.Lifetime.ApplicationStopping.Register(() => t0 = clock.Elapsed);
        var status = app.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TimeSpan.FromSeconds(10)), "no leader");

        await setup.InsertAsync(new HttpRow("k1", "1"));
        Assert.True(await LeadershipTests.EventuallyAsync(() => endpoint.Requests.Count > 0, TimeSpan.FromSeconds(10)), "no send in flight");

        var relayStopped = TimeSpan.MinValue;
        var loop = status.Loop!.ContinueWith(_ => relayStopped = clock.Elapsed, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

        await app.StopAsync(CancellationToken.None);
        await loop.WaitAsync(TimeSpan.FromSeconds(1), Ct);

        Assert.True(slow.Stopped, "slow service not stopped");
        Assert.True(relayStopped - t0 < budget, $"relay stopped at T0 + {relayStopped - t0}, budget {budget}");
        Assert.True(DeliveryStopTests.Logged(setup.Logs, DeliveryStopTests.StopAbandoned), "114 not logged");
        Assert.Equal(1, await setup.CountAsync());
    }

    private sealed class SlowStopService(TimeSpan delay) : IHostedService
    {
        public bool Stopped { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await Task.Delay(delay, CancellationToken.None);
            Stopped = true;
        }
    }
}
