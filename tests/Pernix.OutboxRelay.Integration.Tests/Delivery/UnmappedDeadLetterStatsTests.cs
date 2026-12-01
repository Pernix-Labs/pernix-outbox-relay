using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text;
using Pernix.OutboxRelay.Core.Diagnostics;
using Pernix.OutboxRelay.Destination.Kafka;
using Pernix.OutboxRelay.Integration.Tests.Kafka;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Delivery;

// Config drift: a dead-letter pending row whose route the dead-letter Routes map lacks. Main Routes {a}, dead-letter Routes {a}, row route b.
public sealed class UnmappedDeadLetterStatsTests(PostgreSqlFixture postgres, KafkaFixture kafka)
{
    private const string MappedRoute = "a";
    private const string DriftRoute = "b";
    private const string OriginalReason = "original failure reason";
    private const string UnmappedError = "dead-letter route not mapped: " + DriftRoute;
    private const string HoldPrefix = "route not mapped: ";

    private const string Retrying = "outbox.retrying";
    private const string Blocked = "outbox.blocked";

    private static readonly string[] FaultCounters = ["outbox.dead_lettered", "outbox.destination_faults", "outbox.message_faults"];

    private const string DeadLetterFailed = "DeadLetterFailed";
    private const string DeadLetterRetryScheduled = "DeadLetterRetryScheduled";

    private static readonly TimeSpan AttemptTimeout = TimeSpan.FromSeconds(30);

    // OutboxStatsLoop.Cadence plus slack.
    private static readonly TimeSpan CadenceTimeout = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan AbsenceWait = TimeSpan.FromSeconds(4);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Unmapped_dead_letter_stays_retrying_in_stats_without_fault_metric_and_dead_letters_after_fix_and_restart()
    {
        var setup = await DriftSetup.CreateAsync(postgres, kafka);
        var id = await setup.SeedDeadLetterPendingAsync();

        using var gauges = new MetricReader(setup.Outbox);
        var logs = new EventCapture();
        var recorder = new DestinationRecorder();

        await using (var relay = RecordingDestinationFactory.Decorate(setup.Relay(), recorder).WithServices(s => s.AddSingleton<ILoggerProvider>(logs)))
        {
            _ = relay.Services;

            Assert.True(
                await LeadershipTests.EventuallyAsync(() => logs.CompletedAttempts(id) >= 2, AttemptTimeout),
                $"fewer than two unmapped dead-letter attempts: {logs.Describe(id)}");
            Assert.All(logs.FailedErrors(id), error => Assert.Equal(UnmappedError, error));

            IReadOnlyDictionary<string, IReadOnlyList<double>> values = new Dictionary<string, IReadOnlyList<double>>();
            Assert.True(
                await LeadershipTests.EventuallyAsync(
                    () =>
                    {
                        values = gauges.Read();
                        return Single(values, Retrying) == 1 && Single(values, Blocked) == 0;
                    },
                    CadenceTimeout),
                $"gauges not retrying 1, blocked 0: {Describe(values)}");

            var state = await setup.StateAsync(id);
            Assert.NotNull(state);
            Assert.Equal(OriginalReason, state.LastError);
            Assert.False(state.LastError!.StartsWith(HoldPrefix, StringComparison.Ordinal));
            Assert.True(state.Finite, "next_attempt_at is infinity");
            Assert.True(state.RetryCount > DriftSetup.MaxRetryAttempts + 1, $"retry_count {state.RetryCount} not advanced");

            Assert.Empty(recorder.Destinations.SelectMany(d => d.Sends));
            Assert.All(FaultCounters, name => Assert.False(gauges.Counted(name), $"{name} recorded"));
        }

        // Req3 AC5: fix the dead-letter map and restart. The row is not touched.
        var fixedRecorder = new DestinationRecorder();
        await using (var relay = RecordingDestinationFactory.Decorate(setup.Relay(), fixedRecorder).WithRelaySettings(setup.FixedDeadLetterRoutes()))
        {
            _ = relay.Services;
            Assert.True(await LeadershipTests.EventuallyAsync(async () => await setup.StateAsync(id) is null, DeliveryTimeout), "row not dead-lettered after fix");

            var send = Assert.Single(fixedRecorder.Destinations.SelectMany(d => d.Sends));
            Assert.Equal(id, send.Id);
            Assert.Equal(DriftRoute, send.Route);
        }

        var dead = await KafkaFixture.ConsumeAllAsync(setup.BootstrapServers, setup.DeadLetterTopicB, 2, AbsenceWait);
        var record = Assert.Single(dead);
        Assert.Equal("k", Encoding.UTF8.GetString(record.Message.Key));
        Assert.Equal(DriftRoute, Header(record.Message.Headers, KafkaDeadLetterHeaders.OriginalRoute));
        Assert.Empty(await KafkaFixture.ConsumeAllAsync(setup.BootstrapServers, setup.DeadLetterTopicA, 1, AbsenceWait));
        Assert.Empty(await KafkaFixture.ConsumeAllAsync(setup.BootstrapServers, setup.MainTopicA, 1, AbsenceWait));
    }

    private static double? Single(IReadOnlyDictionary<string, IReadOnlyList<double>> values, string name) =>
        values.TryGetValue(name, out var series) && series.Count == 1 ? series[0] : null;

    private static string Describe(IReadOnlyDictionary<string, IReadOnlyList<double>> values) =>
        string.Join(", ", values.Select(v => $"{v.Key}=[{string.Join(", ", v.Value)}]"));

    private static string? Header(Headers headers, string name) =>
        headers.TryGetLastBytes(name, out var value) ? Encoding.UTF8.GetString(value) : null;

    private sealed record RowState(int RetryCount, string? LastError, bool Finite);

    private sealed class DriftSetup
    {
        public const int MaxRetryAttempts = 1;
        private const string DeadLetterName = "DeadLetters";

        private readonly string connectionString;
        private readonly Dictionary<string, string?> settings;

        private DriftSetup(string connectionString, string bootstrapServers, string table, string mainTopicA, string deadLetterTopicA, string deadLetterTopicB, Dictionary<string, string?> settings)
        {
            this.connectionString = connectionString;
            this.settings = settings;
            BootstrapServers = bootstrapServers;
            Table = table;
            MainTopicA = mainTopicA;
            DeadLetterTopicA = deadLetterTopicA;
            DeadLetterTopicB = deadLetterTopicB;
            Outbox = settings["Outboxes:0:Name"]!;
        }

        public string BootstrapServers { get; }

        public string Table { get; }

        public string MainTopicA { get; }

        public string DeadLetterTopicA { get; }

        public string DeadLetterTopicB { get; }

        public string Outbox { get; }

        public static async Task<DriftSetup> CreateAsync(PostgreSqlFixture postgres, KafkaFixture kafka)
        {
            var schema = await postgres.CreateOutboxAsync();
            var (mainA, deadA, deadB) = (KafkaFixture.NewTopic(), KafkaFixture.NewTopic(), KafkaFixture.NewTopic());
            await kafka.CreateTopicAsync(mainA, 1);
            await kafka.CreateTopicAsync(deadA, 1);
            await kafka.CreateTopicAsync(deadB, 1);

            var settings = RelayFactory.OutboxSettings(postgres.ConnectionString, kafka.BootstrapServers, (RelayFactory.NewOutboxName(), schema));
            settings.Remove("Destinations:0:Kafka:Topic");
            settings[$"Destinations:0:Kafka:Routes:{MappedRoute}"] = mainA;
            settings["Destinations:1:Name"] = DeadLetterName;
            settings["Destinations:1:Transport"] = "Kafka";
            settings["Destinations:1:Kafka:Cluster"] = "Main";
            settings[$"Destinations:1:Kafka:Routes:{MappedRoute}"] = deadA;
            settings["Outboxes:0:DeadLetter:Destination"] = DeadLetterName;
            settings["Outboxes:0:Ordering:Mode"] = "PerKey";
            settings["Outboxes:0:Retry:MaxRetryAttempts"] = MaxRetryAttempts.ToString(System.Globalization.CultureInfo.InvariantCulture);
            settings["Outboxes:0:Retry:InitialDelay"] = "00:00:01";
            settings["Outboxes:0:Retry:MaxDelay"] = "00:00:02";

            // 122 is Debug.
            settings["Logging:LogLevel:Default"] = "Debug";

            return new DriftSetup(postgres.ConnectionString, kafka.BootstrapServers, $"{schema}.outbox", mainA, deadA, deadB, settings);
        }

        public RelayFactory Relay() => new RelayFactory().WithRelaySettings(settings);

        public Dictionary<string, string?> FixedDeadLetterRoutes() => new() { [$"Destinations:1:Kafka:Routes:{DriftRoute}"] = DeadLetterTopicB };

        // Past MaxRetryAttempts with the original reason: dead-letter pending, due now.
        public async Task<long> SeedDeadLetterPendingAsync()
        {
            await using var connection = await OpenAsync();
            await using var command = new NpgsqlCommand(
                $"INSERT INTO {Table} (message_key, payload, route, retry_count, last_error, next_attempt_at) " +
                "VALUES (convert_to('k', 'UTF8'), convert_to('1', 'UTF8'), @route, @retries, @error, now()) RETURNING id",
                connection);
            command.Parameters.AddWithValue("route", DriftRoute);
            command.Parameters.AddWithValue("retries", MaxRetryAttempts + 1);
            command.Parameters.AddWithValue("error", OriginalReason);
            return (long)(await command.ExecuteScalarAsync(Ct))!;
        }

        public async Task<RowState?> StateAsync(long id)
        {
            await using var connection = await OpenAsync();
            await using var command = new NpgsqlCommand($"SELECT retry_count, last_error, next_attempt_at <> 'infinity' FROM {Table} WHERE id = @id", connection);
            command.Parameters.AddWithValue("id", id);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            return await reader.ReadAsync(Ct)
                ? new RowState(reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetBoolean(2))
                : null;
        }

        private async Task<NpgsqlConnection> OpenAsync()
        {
            var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(Ct);
            return connection;
        }
    }

    private sealed class MetricReader : IDisposable
    {
        private readonly MeterListener listener = new();
        private readonly string outbox;
        private readonly Lock gate = new();
        private readonly ConcurrentDictionary<string, int> counted = new();
        private Dictionary<string, List<double>> values = [];

        public MetricReader(string outbox)
        {
            this.outbox = outbox;
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == RelayDiagnostics.Name
                    && (instrument.Name is Retrying or Blocked || Array.IndexOf(FaultCounters, instrument.Name) >= 0))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<int>((i, v, tags, _) => Add(i, v, tags));
            listener.SetMeasurementEventCallback<long>((i, v, tags, _) => Add(i, v, tags));
            listener.SetMeasurementEventCallback<double>((i, v, tags, _) => Add(i, v, tags));
            listener.Start();
        }

        public bool Counted(string name) => counted.ContainsKey(name);

        public IReadOnlyDictionary<string, IReadOnlyList<double>> Read()
        {
            lock (gate)
            {
                values = [];
                listener.RecordObservableInstruments();
                return values.ToDictionary(v => v.Key, v => (IReadOnlyList<double>)v.Value);
            }
        }

        public void Dispose() => listener.Dispose();

        private void Add(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            foreach (var tag in tags)
            {
                if (tag.Key != "outbox" || !Equals(tag.Value, outbox))
                {
                    continue;
                }

                if (instrument.IsObservable)
                {
                    if (!values.TryGetValue(instrument.Name, out var series))
                    {
                        values[instrument.Name] = series = [];
                    }

                    series.Add(value);
                }
                else
                {
                    counted.AddOrUpdate(instrument.Name, 1, (_, n) => n + 1);
                }
            }
        }
    }

    // 119 and 122 of one row, in log order. Both are logged back to back on the term's thread.
    private sealed class EventCapture : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<(string Name, long Id, string? Error)> events = new();

        public int CompletedAttempts(long id)
        {
            var sequence = Of(id);
            var pairs = 0;
            for (var i = 0; i + 1 < sequence.Count; i += 2)
            {
                Assert.Equal(DeadLetterFailed, sequence[i].Name);
                Assert.Equal(DeadLetterRetryScheduled, sequence[i + 1].Name);
                pairs++;
            }

            return pairs;
        }

        public IReadOnlyList<string?> FailedErrors(long id) => [.. Of(id).Where(e => e.Name == DeadLetterFailed).Select(e => e.Error)];

        public string Describe(long id) => string.Join(", ", Of(id).Select(e => $"{e.Name}:{e.Error}"));

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (eventId.Name is not (DeadLetterFailed or DeadLetterRetryScheduled) || state is not IReadOnlyList<KeyValuePair<string, object?>> fields)
            {
                return;
            }

            var id = fields.FirstOrDefault(f => f.Key == "Id").Value is long value ? value : -1;
            var error = fields.FirstOrDefault(f => f.Key == "Error").Value as string;
            events.Enqueue((eventId.Name, id, error));
        }

        public void Dispose()
        {
        }

        private List<(string Name, long Id, string? Error)> Of(long id) => [.. events.Where(e => e.Id == id)];
    }
}
