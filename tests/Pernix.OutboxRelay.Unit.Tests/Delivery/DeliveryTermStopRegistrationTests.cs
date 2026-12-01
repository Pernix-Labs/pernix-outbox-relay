using System.Runtime.ExceptionServices;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Core.Delivery;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Unit.Tests.Leadership;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Delivery;

// A stop signal still running OnStopping while the term ends must not meet a disposed termCts.
public sealed class DeliveryTermStopRegistrationTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Hold = TimeSpan.FromMilliseconds(200);

    [Fact]
    public async Task Stop_callback_held_across_the_lost_term_end_never_meets_a_disposed_term_source()
    {
        var ct = TestContext.Current.CancellationToken;
        const string outbox = "stop-registration";
        var options = new OutboxOptions { Name = outbox };
        var clock = new GatedClock();
        await using var session = new FakeOutboxSession(clock);
        session.Insert(1, 2, 3);
        var destination = new FakeDestination();
        using var stopping = new CancellationTokenSource();
        var sut = new DeliveryTerm(
            outbox,
            options,
            "events",
            () => destination,
            new UnorderedDelivery(options.Polling.BatchSize),
            new OutboxRuntimeStatus(outbox),
            clock,
            new RecordingLogger<DeliveryTerm>());

        // The loop parks in its first session check, so it cannot see stopping before Lost.
        session.CheckGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var term = sut.RunAsync(session, stopping.Token);
        await WaitUntilAsync(() => session.Blocked, ct);

        var disposedOnStopThread = new List<Exception>();
        Exception? cancelFailure = null;
        var stopThread = new Thread(() =>
        {
            clock.Arm();
            try
            {
                stopping.Cancel();
            }
            catch (Exception ex)
            {
                cancelFailure = ex;
            }
        })
        { IsBackground = true, Name = "stop signaller" };

        void OnFirstChance(object? sender, FirstChanceExceptionEventArgs e)
        {
            if (e.Exception is ObjectDisposedException && Environment.CurrentManagedThreadId == stopThread.ManagedThreadId)
            {
                lock (disposedOnStopThread)
                {
                    disposedOnStopThread.Add(new ObjectDisposedException($"{e.Exception.Message}{Environment.NewLine}{Environment.StackTrace}"));
                }
            }
        }

        AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;
        try
        {
            stopThread.Start();
            Assert.True(clock.Entered.Wait(Bound, ct), "OnStopping never reached the clock");

            session.SignalLost();
            session.CheckGate.TrySetResult();
            await WaitUntilAsync(() => destination.DisposeCalls > 0, ct);
            await Task.Delay(Hold, ct);
            clock.Release();

            Assert.True(stopThread.Join(Bound), "stopping.Cancel() did not return");
            Assert.IsType<DeliveryTermResult.Lost>(await term.WaitAsync(Bound, ct));
        }
        finally
        {
            clock.Release();
            AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
        }

        Assert.Null(cancelFailure);
        lock (disposedOnStopThread)
        {
            Assert.True(
                disposedOnStopThread.Count == 0,
                $"{disposedOnStopThread.Count} first-chance ObjectDisposedException(s) on the stop thread:{Environment.NewLine}{string.Join(Environment.NewLine, disposedOnStopThread)}");
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "condition not reached");
            await Task.Delay(5, ct);
        }
    }

    // System time, except GetUtcNow on the armed thread blocks until released. OnStopping reads the clock first.
    private sealed class GatedClock : TimeProvider
    {
        private readonly ManualResetEventSlim release = new();
        private int armedThread;

        public ManualResetEventSlim Entered { get; } = new();

        public void Arm() => Volatile.Write(ref armedThread, Environment.CurrentManagedThreadId);

        public void Release() => release.Set();

        public override DateTimeOffset GetUtcNow()
        {
            if (Volatile.Read(ref armedThread) == Environment.CurrentManagedThreadId)
            {
                Entered.Set();
                release.Wait();
            }

            return System.GetUtcNow();
        }
    }
}
