using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Core.Delivery;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Unit.Tests.Leadership;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Delivery;

public sealed partial class DeliveryTermTests
{
    private const int StopAbandonedEvent = 114;
    private const int StopCommitIncompleteEvent = 115;
    private const int WaitAbandonedEvent = 116;
    private const int StopDisposeIncompleteEvent = 134;
    private const string Redelivery = "rows stay in the table for redelivery";
    private static readonly TimeSpan Tick = TimeSpan.FromTicks(1);
    // Task.WaitAsync and CancelAfter round their delay down to whole milliseconds, so those cuts may land up to 1 ms early.
    private static readonly TimeSpan Millisecond = TimeSpan.FromMilliseconds(1);
    private static readonly TimeSpan StopAt = TimeSpan.FromSeconds(1);

    public static TheoryData<int, OrderingMode> BudgetsAndModes => Matrix(OrderingMode.None, OrderingMode.PerKey, OrderingMode.Strict);

    // Strict holds one send at a time, so no commit runs in the loop while its drain waits on a send.
    public static TheoryData<int, OrderingMode> BudgetsAndConcurrentModes => Matrix(OrderingMode.None, OrderingMode.PerKey);

    [Theory]
    [MemberData(nameof(BudgetsAndModes))]
    public async Task Drain_cut_at_drain_deadline_logs_114_with_budget_and_keeps_rows(int seconds, OrderingMode ordered)
    {
        var budget = UseBudget(seconds, ordered);
        session.Insert(1, 2);
        destination.Respond = null;
        await StartAsync();
        await AdvanceAsync(StopAt);
        var inFlight = destination.Pending.Count;

        await ActAsync(stopping.Cancel);
        await AdvanceToAsync(StopAt + budget.DrainDeadline - Tick);
        Assert.False(Term.IsCompleted);

        await AdvanceToAsync(StopAt + budget.DrainDeadline);
        var stopped = Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        Assert.Equal(origin + StopAt, stopped.StopSignalAt);
        var cut = Assert.Single(logger.WithEvent(StopAbandonedEvent));
        Assert.Equal(LogLevel.Warning, cut.Level);
        Assert.Contains($"abandoned {inFlight} in-flight sends for outbox {outbox}", cut.Message, StringComparison.Ordinal);
        AssertCut(cut, "drain", budget.DrainDeadline, budget);
        AssertRowsUntouched(1, 2);
    }

    [Theory]
    [MemberData(nameof(BudgetsAndModes))]
    public async Task Commit_cut_at_final_deadline_logs_115_with_budget_and_keeps_rows(int seconds, OrderingMode ordered)
    {
        var budget = UseBudget(seconds, ordered);
        session.Insert(1, 2, 3);
        destination.Respond = null;
        await StartAsync();
        await AdvanceAsync(StopAt);
        var delivered = destination.Pending.Count;
        await ActAsync(stopping.Cancel);
        await AdvanceAsync(TimeSpan.FromSeconds(1));

        await WhileCheckBlockedAsync(() =>
        {
            session.CommitGate = new TaskCompletionSource();
            destination.CompleteAll(new DeliveryResult.Delivered());
        });
        await WaitUntilAsync(() => session.Blocked && time.HasActiveTimerDueWithin(origin + StopAt + budget.FinalDeadline, Millisecond));
        await AdvanceToAsync(StopAt + budget.FinalDeadline - Millisecond);
        Assert.False(Term.IsCompleted);

        await AdvanceToAsync(StopAt + budget.FinalDeadline);
        Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        var cut = Assert.Single(logger.WithEvent(StopCommitIncompleteEvent));
        Assert.Equal(LogLevel.Warning, cut.Level);
        Assert.Contains($"left {delivered} delivered messages uncommitted for outbox {outbox}", cut.Message, StringComparison.Ordinal);
        AssertCut(cut, "final", budget.FinalDeadline, budget);
        Assert.Empty(logger.WithEvent(StopAbandonedEvent));
        Assert.Empty(logger.WithEvent(WaitAbandonedEvent));
        AssertRowsUntouched(1, 2, 3);
    }

    [Theory]
    [MemberData(nameof(BudgetsAndModes))]
    public async Task Hung_dispose_at_final_deadline_logs_134_per_destination(int seconds, OrderingMode ordered)
    {
        var budget = UseBudget(seconds, ordered);
        withDeadLetter = true;
        session.Insert(1);
        destination.Respond = null;
        destination.DisposeGate = new TaskCompletionSource();
        deadLetter.DisposeGate = new TaskCompletionSource();
        await StartAsync();
        await AdvanceAsync(StopAt);

        ExpectDisposeBound(origin + StopAt + budget.FinalDeadline);
        await ActAsync(stopping.Cancel);
        await AdvanceToAsync(StopAt + budget.DrainDeadline);
        await WaitUntilAsync(() => destination.DisposeBlocked && deadLetter.DisposeBlocked);
        await AdvanceToAsync(StopAt + budget.FinalDeadline - Millisecond);
        Assert.False(Term.IsCompleted);

        await AdvanceToAsync(StopAt + budget.FinalDeadline);
        Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        var cuts = logger.WithEvent(StopDisposeIncompleteEvent).ToList();
        Assert.Equal(2, cuts.Count);
        Assert.Contains(cuts, c => c.Message.StartsWith($"Stop left destination {Destination} of outbox {outbox} disposing", StringComparison.Ordinal));
        Assert.Contains(cuts, c => c.Message.StartsWith($"Stop left destination {DeadLetterName} of outbox {outbox} disposing", StringComparison.Ordinal));
        Assert.All(cuts, c =>
        {
            Assert.Equal(LogLevel.Warning, c.Level);
            Assert.Contains("unsent messages are discarded and their rows stay in the table for redelivery", c.Message, StringComparison.Ordinal);
            AssertCut(c, "final", budget.FinalDeadline, budget);
        });
        Assert.Empty(logger.WithEvent(WaitAbandonedEvent));
        AssertRowsUntouched(1);

        destination.DisposeGate.SetResult();
        deadLetter.DisposeGate.SetResult();
    }

    [Theory]
    [MemberData(nameof(BudgetsAndModes))]
    public async Task Completed_dispose_logs_no_134(int seconds, OrderingMode ordered)
    {
        UseBudget(seconds, ordered);
        withDeadLetter = true;
        session.Insert(1);
        destination.Respond = null;
        await StartAsync();

        await ActAsync(stopping.Cancel);
        await ActAsync(() => destination.CompleteAll(new DeliveryResult.Delivered()));

        Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        Assert.Empty(logger.WithEvent(StopDisposeIncompleteEvent));
        Assert.Empty(logger.WithEvent(StopCommitIncompleteEvent));
        Assert.Empty(session.TableIds);
    }

    [Theory]
    [MemberData(nameof(BudgetsAndConcurrentModes))]
    public async Task Hung_commit_started_during_drain_is_cancelled_at_final_deadline(int seconds, OrderingMode ordered)
    {
        var budget = UseBudget(seconds, ordered);
        runSession = new GuardedSession(session);
        session.Insert(1, 2, 3);
        destination.Respond = null;
        await StartAsync();
        await AdvanceAsync(StopAt);
        await ActAsync(stopping.Cancel);
        await AdvanceAsync(TimeSpan.FromSeconds(1));

        await WhileCheckBlockedAsync(() =>
        {
            session.CommitGate = new TaskCompletionSource();
            destination.Complete(1, new DeliveryResult.Delivered());
        });
        Assert.True(session.Blocked);
        await AdvanceToAsync(StopAt + budget.FinalDeadline - Millisecond);
        Assert.False(Term.IsCompleted);
        Assert.True(session.Blocked);

        await AdvanceToAsync(StopAt + budget.FinalDeadline);
        var stopped = Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        Assert.Equal(origin + StopAt, stopped.StopSignalAt);
        Assert.Contains("abandoned 2 in-flight", Assert.Single(logger.WithEvent(StopAbandonedEvent)).Message, StringComparison.Ordinal);
        var cut = Assert.Single(logger.WithEvent(StopCommitIncompleteEvent));
        Assert.Contains("left 1 delivered", cut.Message, StringComparison.Ordinal);
        AssertCut(cut, "final", budget.FinalDeadline, budget);
        AssertRowsUntouched(1, 2, 3);
    }

    [Theory]
    [MemberData(nameof(BudgetsAndModes))]
    public async Task Hung_check_started_during_drain_is_cancelled_at_final_deadline(int seconds, OrderingMode ordered)
    {
        var budget = UseBudget(seconds, ordered);
        runSession = new GuardedSession(session);
        session.Insert(1, 2);
        destination.Respond = null;
        await StartAsync();
        await AdvanceAsync(StopAt);
        var inFlight = destination.Pending.Count;
        await ActAsync(stopping.Cancel);

        session.CheckGate = new TaskCompletionSource();
        await AdvanceAsync(TimeSpan.FromSeconds(1));
        Assert.True(session.Blocked);
        await AdvanceToAsync(StopAt + budget.FinalDeadline - Millisecond);
        Assert.False(Term.IsCompleted);

        await AdvanceToAsync(StopAt + budget.FinalDeadline);
        Assert.IsType<DeliveryTermResult.Stopped>(await WaitForTermAsync());
        Assert.Contains($"abandoned {inFlight} in-flight", Assert.Single(logger.WithEvent(StopAbandonedEvent)).Message, StringComparison.Ordinal);
        Assert.Empty(logger.WithEvent(StopCommitIncompleteEvent));
        AssertRowsUntouched(1, 2);
    }

    [Theory]
    [MemberData(nameof(BudgetsAndModes))]
    public async Task Loss_during_stop_caps_dispose_at_final_deadline(int seconds, OrderingMode ordered)
    {
        var budget = UseBudget(seconds, ordered);
        session.Insert(1);
        destination.Respond = null;
        destination.DisposeGate = new TaskCompletionSource();
        await StartAsync();
        await AdvanceAsync(StopAt);
        await ActAsync(stopping.Cancel);

        var lostAt = StopAt + budget.DrainDeadline - TimeSpan.FromSeconds(0.5);
        var finalAt = StopAt + budget.FinalDeadline;
        var lossEnd = lostAt + DeliveryTerm.LossDisposeBound;
        var end = lossEnd < finalAt ? lossEnd : finalAt;
        await AdvanceToAsync(lostAt);
        ExpectDisposeBound(origin + end);
        await ActAsync(session.SignalLost);
        await WaitUntilAsync(() => destination.DisposeBlocked);
        await AdvanceToAsync(end - Millisecond);
        Assert.False(Term.IsCompleted);

        await AdvanceToAsync(end);
        Assert.IsType<DeliveryTermResult.Lost>(await WaitForTermAsync());
        Assert.Equal(end, Now);
        Assert.True(end <= finalAt);
        Assert.Contains("destination dispose", Assert.Single(logger.WithEvent(WaitAbandonedEvent)).Message, StringComparison.Ordinal);
        Assert.Empty(logger.WithEvent(StopDisposeIncompleteEvent));
        AssertRowsUntouched(1);

        destination.DisposeGate.SetResult();
    }

    private static TheoryData<int, OrderingMode> Matrix(params OrderingMode[] modes)
    {
        var data = new TheoryData<int, OrderingMode>();
        foreach (var seconds in new[] { 27, 9, 8 })
        {
            foreach (var ordered in modes)
            {
                data.Add(seconds, ordered);
            }
        }

        return data;
    }

    private RelayStopBudget UseBudget(int seconds, OrderingMode ordered)
    {
        if (ordered != OrderingMode.None)
        {
            Ordered(ordered);
        }

        var budget = new RelayStopBudget(TimeSpan.FromSeconds(seconds));
        stopBudget = budget.IsDefault ? null : budget;
        return budget;
    }

    private static void AssertCut(LogEntry entry, string phase, TimeSpan deadline, RelayStopBudget budget)
    {
        Assert.Contains($"at {phase} deadline T0 + {deadline} (stop budget {budget.Budget})", entry.Message, StringComparison.Ordinal);
        Assert.Contains(Redelivery, entry.Message, StringComparison.Ordinal);
    }

    private void AssertRowsUntouched(params long[] ids)
    {
        Assert.DoesNotContain(session.Commits.SelectMany(c => c.Ids), ids.Contains);
        foreach (var id in ids)
        {
            var row = session.Get(id);
            Assert.NotNull(row);
            Assert.Equal(0, row.RetryCount);
            Assert.Null(row.LastError);
        }
    }

    private async Task AdvanceToAsync(TimeSpan at)
    {
        while (Now < at)
        {
            var created = time.Created;
            var fired = time.Fired;
            var left = at - Now;
            time.Advance(left < Step ? left : Step);
            if (time.Fired != fired)
            {
                await WaitUntilAsync(() => (time.Created > created && time.Active > 0) || Settled());
            }
        }
    }

    // FakeOutboxSession gates ignore the token. This one ends a gated call when the term token cancels, as the provider does.
    private sealed class GuardedSession(FakeOutboxSession inner) : IOutboxSession
    {
        public CancellationToken Lost => inner.Lost;

        public bool ReleasePending => inner.ReleasePending;

        public Task<bool> TryLockAsync(CancellationToken ct) => inner.TryLockAsync(ct);

        public Task CheckAsync(CancellationToken ct) => GuardAsync(inner.CheckGate, () => inner.CheckAsync(ct), ct);

        public Task<IReadOnlyList<OutboxMessage>> ReadAsync(ReadRequest request, CancellationToken ct) => inner.ReadAsync(request, ct);

        public Task CommitAsync(IReadOnlyList<Outcome> outcomes, CancellationToken ct) => GuardAsync(inner.CommitGate, () => inner.CommitAsync(outcomes, ct), ct);

        public Task<FailedRowsSummary> ReadFailedSummaryAsync(CancellationToken ct) => inner.ReadFailedSummaryAsync(ct);

        public ValueTask DisposeAsync() => inner.DisposeAsync();

        private static async Task GuardAsync(TaskCompletionSource? gate, Func<Task> call, CancellationToken ct)
        {
            using var registration = gate is null ? default : ct.Register(() => gate.TrySetCanceled(ct));
            await call().ConfigureAwait(false);
        }
    }
}
