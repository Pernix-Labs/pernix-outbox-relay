using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Integration.Tests.Http;
using Pernix.OutboxRelay.Integration.Tests.Kafka;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Delivery;

public sealed class DeliveryStopTests(PostgreSqlFixture postgres, KafkaFixture kafka)
{
    private static readonly TimeSpan ShutdownTimeout = TimeSpan.FromSeconds(28);
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan TakeoverTimeout = TimeSpan.FromSeconds(60);

    // Session close is abandoned at CloseDeadline = budget and the loop ends just after. The product's own host-teardown
    // margin; it equals ShutdownTimeout minus budget, so an overrun past the host kill still fails.
    private static readonly TimeSpan CloseAbandonTolerance = RelayStopBudget.HostTeardownMargin;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Stop_mid_stream_deletes_only_rows_on_topic_within_shutdown_timeout()
    {
        const int total = 2000;
        var setup = await DeliverySetup.CreateAsync(postgres, kafka, batchSize: 50);
        await using var relay = setup.Relay();
        var host = StartedHost(relay);
        var status = relay.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TimeSpan.FromSeconds(10)), "no leader");

        using var inserter = new StreamingInserter(setup, total, chunk: 100, pause: TimeSpan.FromMilliseconds(20));
        Assert.True(await inserter.DeliveryStartedAsync(DeliveryTimeout), "no delivery before stop");

        var stop = await RelayStopClock.StopAsync(host);
        await inserter.StopAsync();

        var bound = RelayStopBudget.Default.Budget;
        Assert.True(stop.Relay < bound, StopMessage(stop, bound, TimeSpan.Zero));
        var inserted = Enumerable.Range(1, inserter.Inserted).ToHashSet();
        var remaining = await setup.TagsInTableAsync();
        var deleted = inserted.Except(remaining).ToHashSet();
        var onTopic = (await setup.ConsumeTagsAsync(inserted.Count, TimeSpan.FromSeconds(10))).ToHashSet();

        Assert.NotEmpty(deleted);
        Assert.Subset(onTopic, deleted);
        Assert.Subset(inserted, onTopic);
    }

    [Fact]
    public async Task Stop_with_paused_broker_ends_within_shutdown_timeout_and_keeps_rows()
    {
        await using var own = await KafkaFixture.StartOwnContainerAsync();
        var setup = await DeliverySetup.CreateAsync(postgres, own);
        var recorder = new DestinationRecorder();
        await using var relay = RecordingDestinationFactory.Decorate(setup.Relay(), recorder);
        var host = StartedHost(relay);
        var status = relay.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TimeSpan.FromSeconds(10)), "no leader");

        await setup.InsertTagsAsync(1, 1);
        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout), "warm-up row not delivered");

        await own.Container.PauseAsync(Ct);
        try
        {
            await setup.InsertTagsAsync(2, 10);
            Assert.True(await LeadershipTests.EventuallyAsync(() => recorder.Destinations.Count > 0 && recorder.Destinations[^1].InFlight > 0, TimeSpan.FromSeconds(10)), "no send in flight");

            var stop = await RelayStopClock.StopAsync(host);

            var bound = RelayStopBudget.Default.Budget;
            Assert.True(stop.Relay < bound, StopMessage(stop, bound, TimeSpan.Zero));
            Assert.Equal(10, await setup.CountAsync());
        }
        finally
        {
            await own.Container.UnpauseAsync(Ct);
        }
    }

    [Theory]
    [MemberData(nameof(StopBudgets))]
    public async Task Stop_with_paused_broker_ends_by_stop_budget_keeps_rows_and_second_relay_delivers_them(string budget, string shutdownTimeout)
    {
        var stopBudget = TimeSpan.Parse(budget, System.Globalization.CultureInfo.InvariantCulture);
        await using var own = await KafkaFixture.StartOwnContainerAsync();
        var setup = await DeliverySetup.CreateAsync(postgres, own);
        var recorder = new DestinationRecorder();
        var logs = new RelayLogCapture();
        await using var relay = RecordingDestinationFactory.Decorate(WithStopBudget(setup.Relay(), budget, shutdownTimeout), recorder)
            .WithServices(s => s.AddSingleton<ILoggerProvider>(logs));
        var host = StartedHost(relay, TimeSpan.Parse(shutdownTimeout, System.Globalization.CultureInfo.InvariantCulture));
        var status = relay.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TimeSpan.FromSeconds(10)), "no leader");

        await setup.InsertTagsAsync(1, 1);
        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout), "warm-up row not delivered");

        await own.Container.PauseAsync(Ct);
        try
        {
            await setup.InsertTagsAsync(2, 10);
            Assert.True(await LeadershipTests.EventuallyAsync(() => recorder.Destinations.Count > 0 && recorder.Destinations[^1].InFlight > 0, TimeSpan.FromSeconds(10)), "no send in flight");

            var stop = await RelayStopClock.StopAsync(host);

            Assert.True(stop.Relay < stopBudget, StopMessage(stop, stopBudget, TimeSpan.Zero));
            // 134 is unit-only (DeliveryTermStopBudgetTests): the real producer dispose finishes inside the final window.
            Assert.True(Logged(logs, StopAbandoned), "114 not logged");
            Assert.Equal(10, await setup.CountAsync());
        }
        finally
        {
            await own.Container.UnpauseAsync(Ct);
        }

        await using var second = setup.Relay();
        _ = second.Services.GetRequiredService<IHost>();
        Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, TakeoverTimeout), "second relay did not drain the rows");
        var onTopic = await setup.ConsumeDistinctTagsAsync(11, DeliveryTimeout);
        Assert.Equal(Enumerable.Range(1, 11).ToHashSet(), onTopic.ToHashSet());
    }

    [Theory]
    [MemberData(nameof(StopBudgets))]
    public async Task Stop_with_paused_postgresql_ends_within_shutdown_timeout_logs_release_pending_and_second_relay_delivers(string budget, string shutdownTimeout)
    {
        var stopBudget = TimeSpan.Parse(budget, System.Globalization.CultureInfo.InvariantCulture);
        var timeout = TimeSpan.Parse(shutdownTimeout, System.Globalization.CultureInfo.InvariantCulture);

        // Own container: pausing the shared fixture would break every other test.
        await using var container = TestContainer.PostgreSql("postgres:17.11").Build();
        await container.StartBoundedAsync(Ct);
        var schema = PostgreSqlFixture.NewSchema();
        await PostgreSqlFixture.CreateOutboxSchemaAsync(container.GetConnectionString(), schema);
        var topic = KafkaFixture.NewTopic();
        await kafka.CreateTopicAsync(topic, 1);
        var settings = RelayFactory.OutboxSettings(container.GetConnectionString(), kafka.BootstrapServers, (RelayFactory.NewOutboxName(), schema));
        settings["Destinations:0:Kafka:Topic"] = topic;

        var logs = new RelayLogCapture();
        await using var relay = WithStopBudget(new RelayFactory().WithRelaySettings(settings), budget, shutdownTimeout)
            .WithServices(s => s.AddSingleton<ILoggerProvider>(logs));
        var host = StartedHost(relay, timeout);
        var status = relay.Services.GetRequiredService<OutboxRuntimeState>().Outboxes.Single();
        Assert.True(await LeadershipTests.EventuallyAsync(() => status.IsLeader, TimeSpan.FromSeconds(10)), "no leader");

        await container.PauseAsync(Ct);
        try
        {
            var stop = await RelayStopClock.StopAsync(host);

            Assert.True(stop.Relay < stopBudget + CloseAbandonTolerance, StopMessage(stop, stopBudget, CloseAbandonTolerance));
            // Any reason: the session's own bounded close ends before T0 + budget, so the stop-deadline reason is unit-only (OutboxWorkerTests).
            Assert.True(Logged(logs, ReleasePending), "107 not logged");
        }
        finally
        {
            await container.UnpauseAsync(Ct);
        }

        await using (var connection = new Npgsql.NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync(Ct);
            await using var insert = new Npgsql.NpgsqlCommand(
                $"INSERT INTO {schema}.outbox (message_key, payload) SELECT convert_to('k' || g, 'UTF8'), convert_to(g::text, 'UTF8') FROM generate_series(1, 10) g ORDER BY g",
                connection);
            await insert.ExecuteNonQueryAsync(Ct);
        }

        await using var second = new RelayFactory().WithRelaySettings(settings);
        _ = second.Services.GetRequiredService<IHost>();
        Assert.True(
            await LeadershipTests.EventuallyAsync(
                async () =>
                {
                    await using var connection = new Npgsql.NpgsqlConnection(container.GetConnectionString());
                    await connection.OpenAsync(Ct);
                    await using var count = new Npgsql.NpgsqlCommand($"SELECT count(*) FROM {schema}.outbox", connection);
                    return (long)(await count.ExecuteScalarAsync(Ct))! == 0;
                },
                TakeoverTimeout),
            "second relay did not drain the rows");
        var tags = (await kafka.ConsumeAllAsync(topic, 10, DeliveryTimeout))
            .Select(r => int.Parse(System.Text.Encoding.UTF8.GetString(r.Message.Value), System.Globalization.CultureInfo.InvariantCulture))
            .ToHashSet();
        Assert.Equal(Enumerable.Range(1, 10).ToHashSet(), tags);
    }

    public static TheoryData<string, string> StopBudgets => new()
    {
        { "00:00:08", "00:00:09" },
        { "00:00:09", "00:00:10" },
    };

    // Event ids of the relay's own categories; framework categories reuse low ids.
    internal const int ReleasePending = 107;
    internal const int StopAbandoned = 114;

    internal static RelayFactory WithStopBudget(RelayFactory relay, string budget, string shutdownTimeout) =>
        relay.WithRootSettings(new Dictionary<string, string?>
        {
            ["OutboxRelay:StopBudget"] = budget,
            ["HostOptions:ShutdownTimeout"] = shutdownTimeout,
        });

    internal static bool IsRelay(LogEntry entry) => entry.Category.StartsWith("Pernix.OutboxRelay", StringComparison.Ordinal);

    internal static bool Logged(RelayLogCapture logs, int eventId) => logs.Entries.Any(e => IsRelay(e) && e.EventId == eventId);

    private static IHost StartedHost(RelayFactory relay) => StartedHost(relay, ShutdownTimeout);

    private static IHost StartedHost(RelayFactory relay, TimeSpan shutdownTimeout)
    {
        var host = relay.Services.GetRequiredService<IHost>();
        Assert.Equal(shutdownTimeout, relay.Services.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout);
        return host;
    }

    internal static string StopMessage(RelayStop stop, TimeSpan bound, TimeSpan tolerance) =>
        $"relay stop T0+{stop.Relay}, host stop {stop.Host}, bound {bound}, tolerance {tolerance}";
}
