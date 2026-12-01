using System.Collections.Frozen;
using System.Diagnostics.Metrics;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Core.Delivery;
using Pernix.OutboxRelay.Core.Diagnostics;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Delivery;

public sealed partial class DeliveryTermTests
{
    private const int MessageHeldEvent = 125;
    private static readonly TimeSpan HoldDelay = TimeSpan.FromSeconds(30);
    private static readonly FrozenSet<string> AcceptedRoutes = new[] { "orders", "payments" }.ToFrozenSet(StringComparer.Ordinal);

    public static TheoryData<OrderingMode> Modes => new(OrderingMode.None, OrderingMode.PerKey, OrderingMode.Strict);

    public static TheoryData<OrderingMode, OnPermanentFailure, string?> UnmappedDeadLetterCases
    {
        get
        {
            var data = new TheoryData<OrderingMode, OnPermanentFailure, string?>();
            (OrderingMode, OnPermanentFailure)[] policies =
            [
                (OrderingMode.None, OnPermanentFailure.Continue),
                (OrderingMode.PerKey, OnPermanentFailure.Continue),
                (OrderingMode.Strict, OnPermanentFailure.Continue),
                (OrderingMode.PerKey, OnPermanentFailure.Block),
                (OrderingMode.Strict, OnPermanentFailure.Block),
            ];
            foreach (var (ordered, onPermanent) in policies)
            {
                data.Add(ordered, onPermanent, null);
                data.Add(ordered, onPermanent, "x");
            }

            return data;
        }
    }

    public static TheoryData<OrderingMode, bool, string?, bool> AcceptanceMatrix
    {
        get
        {
            var data = new TheoryData<OrderingMode, bool, string?, bool>();
            foreach (var ordered in new[] { OrderingMode.None, OrderingMode.PerKey, OrderingMode.Strict })
            {
                data.Add(ordered, false, null, true);
                data.Add(ordered, false, "orders", false);
                data.Add(ordered, false, "billing", false);
                data.Add(ordered, true, null, false);
                data.Add(ordered, true, "orders", true);
                data.Add(ordered, true, "billing", false);
            }

            return data;
        }
    }

    public static TheoryData<OrderingMode, int, bool, OnPermanentFailure> HoldBudgetCases
    {
        get
        {
            var data = new TheoryData<OrderingMode, int, bool, OnPermanentFailure>();
            foreach (var ordered in new[] { OrderingMode.None, OrderingMode.PerKey, OrderingMode.Strict })
            {
                foreach (var max in new[] { 3, 0 })
                {
                    foreach (var dead in new[] { false, true })
                    {
                        data.Add(ordered, max, dead, OnPermanentFailure.Continue);

                        // Block is refused for Mode None at startup.
                        if (ordered != OrderingMode.None)
                        {
                            data.Add(ordered, max, dead, OnPermanentFailure.Block);
                        }
                    }
                }
            }

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(AcceptanceMatrix))]
    public async Task Term_sends_only_accepted_rows_with_the_row_route(OrderingMode ordered, bool routed, string? routeText, bool accepted)
    {
        UseMode(ordered);
        destination.Routes = routed ? AcceptedRoutes : null;
        // A fresh instance, so reference equality proves the copy.
        var route = routeText is null ? null : new string(routeText.AsSpan());
        session.Insert(RoutedRow(1, 0xA, route));

        await StartAsync();

        if (accepted)
        {
            var message = Assert.Single(destination.Messages);
            Assert.Same(route, message.Route);
            Assert.Empty(logger.WithEvent(MessageHeldEvent));
            Assert.Empty(session.TableIds);
            return;
        }

        Assert.Empty(destination.Sent);
        Assert.Equal(
            [new Outcome.Fail(1) { ReadRetryCount = 0, RetryCount = 1, Delay = HoldDelay, Error = FailurePolicy.HoldPrefix + (routeText ?? FailurePolicy.NoRoute) }],
            session.Commits.SelectMany(c => c.Outcomes));

        // Never in flight: stop finishes without the drain deadline.
        await ActAsync(stopping.Cancel);
        Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        Assert.Equal(TimeSpan.Zero, Now);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Hold_scope_follows_the_ordering_mode(OrderingMode ordered)
    {
        UseMode(ordered);
        destination.Routes = AcceptedRoutes;
        session.Insert(RoutedRow(1, 0xA, "billing"), RoutedRow(2, 0xA, "orders"), RoutedRow(3, 0xB, "orders"));

        await StartAsync();
        await AdvanceAsync(TimeSpan.FromSeconds(5));

        long[] expected = ordered switch
        {
            OrderingMode.None => [2L, 3L],
            OrderingMode.PerKey => [3L],
            _ => [],
        };
        Assert.Equal(expected, destination.Sent.Order());
        Assert.Single(logger.WithEvent(MessageHeldEvent));
        Assert.Contains(1L, session.TableIds);
    }

    [Theory]
    [MemberData(nameof(HoldBudgetCases))]
    public async Task Hold_spends_no_retry_and_never_dead_letters_drops_or_blocks(OrderingMode ordered, int max, bool dead, OnPermanentFailure onPermanent)
    {
        UseMode(ordered, onPermanent);
        options.Retry.MaxRetryAttempts = max;
        withDeadLetter = dead;
        destination.Routes = AcceptedRoutes;
        session.Insert(RoutedRow(1, 0xA, "billing"));

        await StartAsync();
        await AdvanceAsync(TimeSpan.FromSeconds(65));

        var outcomes = session.Commits.SelectMany(c => c.Outcomes).ToList();
        Assert.True(outcomes.Count >= 2, $"expected a re-hold, got {outcomes.Count} outcomes");
        Assert.All(outcomes, o =>
        {
            var fail = Assert.IsType<Outcome.Fail>(o);
            Assert.Equal(1, fail.RetryCount);
            Assert.Equal("route not mapped: billing", fail.Error);
        });
        Assert.Equal(outcomes.Count, logger.WithEvent(MessageHeldEvent).Count());
        Assert.Empty(deadLetter.Sent);
        Assert.Empty(destination.Sent);
        var row = session.Get(1)!;
        Assert.Equal(1, row.RetryCount);
        Assert.NotNull(row.NextAttemptAt);
        Assert.Empty(logger.WithEvent(118));
        Assert.Empty(logger.WithEvent(120));
        Assert.Empty(logger.WithEvent(123));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Hold_starts_no_pause_records_no_metric_and_logs_once(OrderingMode ordered)
    {
        using var measurements = new MeasurementRecorder(outbox);
        UseMode(ordered);
        session.Insert(RoutedRow(1, 0xA, null), RoutedRow(2, 0xB, "orders"), RoutedRow(3, 0xC, null));

        await StartAsync();

        long[] expected = ordered == OrderingMode.Strict ? [1L] : [1L, 3L];
        Assert.Equal(expected, destination.Sent.Order());
        Assert.Empty(measurements.Tagged);
        Assert.Equal(expected.Length, measurements.Delivered);
        Assert.Empty(logger.WithEvent(110));
        Assert.Empty(logger.WithEvent(117));
        var heldLog = Assert.Single(logger.WithEvent(MessageHeldEvent));
        Assert.Equal(LogLevel.Warning, heldLog.Level);
        Assert.Equal($"Message 2 of outbox {outbox} held: destination {Destination} does not accept route orders", heldLog.Message);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Hold_caps_the_route_text_in_the_log_and_the_error(OrderingMode ordered)
    {
        UseMode(ordered);
        var exact = new string('a', 63);
        var longer = new string('b', 63) + "cde";
        session.Insert(RoutedRow(1, 0xA, exact), RoutedRow(2, 0xB, longer));

        await StartAsync();

        var capped = new string('b', 63) + FailurePolicy.HoldRouteTruncated;
        var errors = session.Commits.SelectMany(c => c.Outcomes).OfType<Outcome.Fail>().ToDictionary(f => f.Id, f => f.Error);
        var logs = logger.WithEvent(MessageHeldEvent).Select(e => e.Message).ToList();
        if (ordered == OrderingMode.Strict)
        {
            Assert.Equal([1L], errors.Keys);
        }
        else
        {
            Assert.Equal(FailurePolicy.HoldPrefix + capped, errors[2]);
            Assert.Contains(logs, m => m.EndsWith($"does not accept route {capped}", StringComparison.Ordinal));
        }

        Assert.Equal(FailurePolicy.HoldPrefix + exact, errors[1]);
        Assert.Contains(logs, m => m.EndsWith($"does not accept route {exact}", StringComparison.Ordinal));
        Assert.DoesNotContain(logs, m => m.Contains(longer, StringComparison.Ordinal));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Still_unaccepted_held_row_is_held_again(OrderingMode ordered)
    {
        UseMode(ordered);
        destination.Routes = AcceptedRoutes;
        session.Insert(FakeOutboxSession.Row(1, retryCount: 2, lastError: "route not mapped: billing") with { Key = [0xA], Route = "billing" });

        await StartAsync();

        Assert.Equal(
            [new Outcome.Fail(1) { ReadRetryCount = 2, RetryCount = 2, Delay = HoldDelay, Error = "route not mapped: billing" }],
            session.Commits.SelectMany(c => c.Outcomes));
        Assert.Single(logger.WithEvent(MessageHeldEvent));
        Assert.Empty(destination.Sent);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Now_accepted_held_row_is_sent(OrderingMode ordered)
    {
        UseMode(ordered);
        destination.Routes = AcceptedRoutes;
        var route = new string("orders".AsSpan());
        session.Insert(FakeOutboxSession.Row(1, retryCount: 1, lastError: "route not mapped: orders") with { Key = [0xA], Route = route });

        await StartAsync();

        Assert.Same(route, Assert.Single(destination.Messages).Route);
        Assert.Empty(session.TableIds);
        Assert.Empty(logger.WithEvent(MessageHeldEvent));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Real_fault_after_release_counts_from_zero(OrderingMode ordered)
    {
        UseMode(ordered);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        destination.Routes = AcceptedRoutes;
        session.Insert(FakeOutboxSession.Row(1, retryCount: 5, lastError: "route not mapped: orders") with { Key = [0xA], Route = "orders" });
        destination.Respond = _ => new DeliveryResult.MessageFault("boom", Permanent: false);

        await StartAsync();

        Assert.Equal([1L], destination.Sent);
        Assert.Empty(deadLetter.Sent);
        Assert.Equal(
            [new Outcome.Fail(1) { ReadRetryCount = 5, RetryCount = 1, Delay = TimeSpan.FromSeconds(10), Error = "boom" }],
            session.Commits.SelectMany(c => c.Outcomes));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Dead_letter_pending_row_with_unaccepted_route_is_dead_lettered_with_its_route(OrderingMode ordered)
    {
        UseMode(ordered);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        destination.Routes = AcceptedRoutes;
        var route = new string("billing".AsSpan());
        session.Insert(FakeOutboxSession.Row(1, retryCount: 4, lastError: "boom") with { Key = [0xA], Route = route });

        await StartAsync();

        Assert.Same(route, Assert.Single(deadLetter.Messages).Route);
        Assert.Empty(destination.Sent);
        Assert.Empty(logger.WithEvent(MessageHeldEvent));
        Assert.Empty(session.TableIds);
        Assert.DoesNotContain(
            session.Commits.SelectMany(c => c.Outcomes),
            o => o is Outcome.Fail { Error: { } e } && e.StartsWith(FailurePolicy.HoldPrefix, StringComparison.Ordinal));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Mapped_routed_dead_letter_is_sent_once_and_removes_the_row(OrderingMode ordered)
    {
        using var tags = new DeadLetteredTags(outbox);
        UseMode(ordered);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        deadLetter.Routes = AcceptedRoutes;
        session.Insert(PendingDeadLetter(1, 0xA, "orders"));

        await StartAsync();

        Assert.Equal([1L], deadLetter.Sent);
        Assert.Equal("orders", deadLetter.Messages[0].Route);
        Assert.Empty(destination.Sent);
        Assert.Empty(session.TableIds);
        Assert.Single(logger.WithEvent(118));
        Assert.Empty(logger.WithEvent(119));
        var keys = Assert.Single(tags.KeySets);
        Assert.Equal(["destination", "outbox"], keys);
    }

    [Theory]
    [MemberData(nameof(UnmappedDeadLetterCases))]
    public async Task Unmapped_dead_letter_is_not_sent_and_stays_dead_letter_pending(OrderingMode ordered, OnPermanentFailure onPermanent, string? route)
    {
        using var measurements = new MeasurementRecorder(outbox);
        using var tags = new DeadLetteredTags(outbox);
        UseMode(ordered, onPermanent);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        deadLetter.Routes = AcceptedRoutes;
        session.Insert(PendingDeadLetter(1, 0xA, route));

        await StartAsync();

        Assert.Empty(deadLetter.Sent);
        Assert.Empty(destination.Sent);
        Assert.Equal(
            [new Outcome.Fail(1) { ReadRetryCount = 4, RetryCount = 5, Delay = TimeSpan.FromSeconds(20), Error = "boom" }],
            session.Commits.SelectMany(c => c.Outcomes));

        var row = session.Get(1)!;
        Assert.Equal(5, row.RetryCount);
        Assert.NotNull(row.NextAttemptAt);
        Assert.Equal("boom", row.LastError);
        Assert.False(row.LastError!.StartsWith(FailurePolicy.HoldPrefix, StringComparison.Ordinal));

        var failed = Assert.Single(logger.WithEvent(119));
        Assert.EndsWith(
            $"to destination {DeadLetterName} failed at retry count 4: dead-letter route not mapped: {route ?? "(none)"}",
            failed.Message,
            StringComparison.Ordinal);
        Assert.Single(logger.WithEvent(122));
        Assert.Empty(logger.WithEvent(110));
        Assert.Empty(logger.WithEvent(117));
        Assert.Empty(logger.WithEvent(118));
        Assert.Empty(logger.WithEvent(120));
        Assert.Empty(logger.WithEvent(123));
        Assert.Empty(logger.WithEvent(MessageHeldEvent));
        Assert.Empty(measurements.Tagged);
        Assert.Empty(tags.KeySets);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Unmapped_dead_letter_logs_119_at_each_attempt_and_records_no_metric(OrderingMode ordered)
    {
        using var measurements = new MeasurementRecorder(outbox);
        UseMode(ordered);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        deadLetter.Routes = AcceptedRoutes;
        session.Insert(PendingDeadLetter(1, 0xA, "x"));

        await StartAsync();
        await AdvanceAsync(TimeSpan.FromSeconds(65));

        var outcomes = session.Commits.SelectMany(c => c.Outcomes).ToList();
        Assert.True(outcomes.Count >= 2, $"expected a second attempt, got {outcomes.Count} outcomes");
        Assert.All(outcomes, o => Assert.Equal("boom", Assert.IsType<Outcome.Fail>(o).Error));
        Assert.Equal(outcomes.Count, logger.WithEvent(119).Count());
        Assert.All(logger.WithEvent(119), e => Assert.EndsWith(": dead-letter route not mapped: x", e.Message, StringComparison.Ordinal));
        Assert.Equal(outcomes.Count, logger.WithEvent(122).Count());
        Assert.Empty(deadLetter.Sent);
        Assert.Empty(measurements.Tagged);
        Assert.Empty(logger.WithEvent(110));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Unmapped_dead_letter_holds_its_scope_per_ordering_mode(OrderingMode ordered)
    {
        UseMode(ordered);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        deadLetter.Routes = AcceptedRoutes;
        session.Insert(PendingDeadLetter(1, 0xA, "x"), Keyed(2, 0xA), Keyed(3, 0xB));

        await StartAsync();
        await AdvanceAsync(TimeSpan.FromSeconds(5));

        long[] expected = ordered switch
        {
            OrderingMode.None => [2L, 3L],
            OrderingMode.PerKey => [3L],
            _ => [],
        };
        Assert.Equal(expected, destination.Sent.Order());
        Assert.Empty(deadLetter.Sent);
        Assert.Contains(1L, session.TableIds);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task Unmapped_dead_letter_caps_the_route_text_as_held_routes(OrderingMode ordered)
    {
        UseMode(ordered);
        withDeadLetter = true;
        options.Retry.MaxRetryAttempts = 3;
        deadLetter.Routes = AcceptedRoutes;
        var longer = new string('b', 63) + "cde";
        session.Insert(PendingDeadLetter(1, 0xA, longer));

        await StartAsync();

        var failed = Assert.Single(logger.WithEvent(119)).Message;
        Assert.EndsWith(
            FailurePolicy.UnmappedDeadLetterPrefix + new string('b', 63) + FailurePolicy.HoldRouteTruncated,
            failed,
            StringComparison.Ordinal);
        Assert.DoesNotContain(longer, failed, StringComparison.Ordinal);
    }

    private void UseMode(OrderingMode ordered, OnPermanentFailure onPermanent = OnPermanentFailure.Continue)
    {
        if (ordered != OrderingMode.None)
        {
            Ordered(ordered, onPermanent);
        }
    }

    private static OutboxMessage RoutedRow(long id, byte key, string? route) => Keyed(id, key) with { Route = route };

    private static OutboxMessage PendingDeadLetter(long id, byte key, string? route) =>
        FakeOutboxSession.Row(id, retryCount: 4, lastError: "boom") with { Key = [key], Route = route };

    private sealed class DeadLetteredTags : IDisposable
    {
        private readonly MeterListener listener = new();
        private readonly string outbox;
        private readonly System.Collections.Concurrent.ConcurrentQueue<string[]> keySets = new();

        public DeadLetteredTags(string outbox)
        {
            this.outbox = outbox;
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter == RelayDiagnostics.Meter && instrument.Name == DeliveryMetrics.DeadLetteredName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>(OnMeasurement);
            listener.Start();
        }

        public IReadOnlyList<string[]> KeySets => [.. keySets];

        public void Dispose() => listener.Dispose();

        private void OnMeasurement(Instrument instrument, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
        {
            var keys = new List<string>();
            var match = false;
            foreach (var tag in tags)
            {
                keys.Add(tag.Key);
                match |= tag.Key == "outbox" && Equals(tag.Value, outbox);
            }

            if (match)
            {
                keySets.Enqueue([.. keys.Order(StringComparer.Ordinal)]);
            }
        }
    }
}
