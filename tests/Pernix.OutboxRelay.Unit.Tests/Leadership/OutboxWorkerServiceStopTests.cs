using Pernix.OutboxRelay.Core;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Unit.Tests.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Leadership;

public sealed class OutboxWorkerServiceStopTests : IDisposable
{
    private const string Outbox = "Orders";
    private static readonly TimeSpan Step = TimeSpan.FromMilliseconds(100);

    private readonly WorkerClock time = new();
    private readonly FakeOutboxStore store;
    private readonly OutboxRuntimeState state = new();
    private readonly RecordingLogger<OutboxWorkerService> logger = new();
    private readonly FakeLifetime lifetime = new();

    public OutboxWorkerServiceStopTests() => store = new FakeOutboxStore(time);

    public void Dispose() => lifetime.Dispose();

    [Fact]
    public async Task Application_stopping_stamps_T0_before_StopAsync()
    {
        var budget = TimeSpan.FromSeconds(8);
        var validatedOutboxes = Validated(new RelayStopBudget(budget));
        using var service = new OutboxWorkerService(validatedOutboxes, state, new FixedJitter(TimeSpan.Zero), time, logger) { Lifetime = lifetime };
        await service.StartAsync(TestContext.Current.CancellationToken);
        await WorkerClock.WaitUntilAsync(() => state.HeldCount == 1);
        var session = store.CurrentSession;
        session.DisposeGate = new TaskCompletionSource();
        var loop = state.Outboxes[0].Loop!;
        bool Settled() => loop.IsCompleted || session.DisposeStarted;
        var t0 = store.Now;

        // ApplicationStopping alone starts the stop: the close cap is armed at T0 + budget.
        var mark = time.Created;
        await lifetime.Stopping.CancelAsync();
        await time.WaitForTimerAsync(budget, mark);

        // Embedding services that stop first spend time before StopAsync runs. It must not move T0.
        await time.AdvanceAsync(TimeSpan.FromSeconds(3), Step, Settled);
        var stop = service.StopAsync(TestContext.Current.CancellationToken);

        await time.AdvanceAsync(budget - TimeSpan.FromSeconds(3) - Step, Step, Settled);
        Assert.False(loop.IsCompleted);

        await time.AdvanceAsync(Step, Step, Settled);
        await stop.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.True(loop.IsCompletedSuccessfully);
        Assert.Equal(t0 + budget, store.Now);
        session.DisposeGate.SetResult();
    }

    [Fact]
    public async Task Without_lifetime_T0_is_StopAsync()
    {
        var validatedOutboxes = Validated(RelayStopBudget.Default);
        using var service = new OutboxWorkerService(validatedOutboxes, state, new FixedJitter(TimeSpan.Zero), time, logger);
        await service.StartAsync(TestContext.Current.CancellationToken);
        await WorkerClock.WaitUntilAsync(() => state.HeldCount == 1);

        await lifetime.Stopping.CancelAsync();
        Assert.False(state.Outboxes[0].Loop!.IsCompleted);
        Assert.True(state.Outboxes[0].IsLeader);

        await service.StopAsync(TestContext.Current.CancellationToken);

        Assert.True(state.Outboxes[0].Loop!.IsCompletedSuccessfully);
    }

    [Theory]
    [InlineData(27, false)]
    [InlineData(9, true)]
    [InlineData(8, true)]
    public async Task Stop_budget_configured_is_logged_only_when_not_default(int seconds, bool logged)
    {
        var validatedOutboxes = Validated(new RelayStopBudget(TimeSpan.FromSeconds(seconds)));
        using var service = new OutboxWorkerService(validatedOutboxes, state, new FixedJitter(TimeSpan.Zero), time, logger) { Lifetime = lifetime };

        await service.StartAsync(TestContext.Current.CancellationToken);
        await service.StopAsync(TestContext.Current.CancellationToken);

        var entries = logger.WithEvent(133).ToArray();
        if (!logged)
        {
            Assert.Empty(entries);
            return;
        }

        var entry = Assert.Single(entries);
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal("StopBudgetConfigured", entry.EventId.Name);
        var budget = new RelayStopBudget(TimeSpan.FromSeconds(seconds));
        Assert.Equal(
            $"Stop budget {budget.Budget} for every outbox: drain until T0 + {budget.DrainDeadline}, commits and dispose until T0 + {budget.FinalDeadline}, session close until T0 + {budget.CloseDeadline}",
            entry.Message);
    }

    [Fact]
    public void Service_provider_sets_lifetime_and_keeps_hosted_service_order()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IConfiguration>(new ConfigurationBuilder().Build());
        services.AddSingleton<IHostApplicationLifetime>(lifetime);
        services.AddLogging();
        services.AddOptions();
        services.AddOutboxRelayCore();
        using var provider = services.BuildServiceProvider();

        var hosted = provider.GetServices<IHostedService>().ToArray();

        var worker = Assert.Single(hosted.OfType<OutboxWorkerService>());
        Assert.Same(lifetime, worker.Lifetime);
        Assert.Equal(1, Array.IndexOf(hosted, worker));
        Assert.IsType<RelayStartupValidator>(hosted[0]);
    }

    private ValidatedOutboxes Validated(RelayStopBudget stopBudget)
    {
        var validatedOutboxes = new ValidatedOutboxes { StopBudget = stopBudget };
        validatedOutboxes.Add(new ValidatedOutbox(new OutboxOptions { Name = Outbox, Ordering = new OrderingOptions { Mode = OrderingMode.None } }, store, new DestinationOptions { Name = "Events" }, new FakeDestinationFactory()));
        return validatedOutboxes;
    }

    private sealed class FakeLifetime : IHostApplicationLifetime, IDisposable
    {
        public CancellationTokenSource Started { get; } = new();
        public CancellationTokenSource Stopping { get; } = new();
        public CancellationTokenSource Stopped { get; } = new();

        public CancellationToken ApplicationStarted => Started.Token;
        public CancellationToken ApplicationStopping => Stopping.Token;
        public CancellationToken ApplicationStopped => Stopped.Token;

        public void StopApplication() => Stopping.Cancel();

        public void Dispose()
        {
            Started.Dispose();
            Stopping.Dispose();
            Stopped.Dispose();
        }
    }
}
