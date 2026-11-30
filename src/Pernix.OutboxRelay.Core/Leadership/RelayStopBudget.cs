namespace Pernix.OutboxRelay.Core.Leadership;

// Offsets from T0 in proportion 20:25:27, so the default gives 20, 25 and 27 s exactly.
internal readonly record struct RelayStopBudget(TimeSpan Budget)
{
    public static readonly TimeSpan DefaultBudget = TimeSpan.FromSeconds(27);

    /// <summary>Session close share 2/27 must be at least 250 ms: 250 ms × 27/2 = 3.375 s, rounded up to whole seconds = 4 s.</summary>
    public static readonly TimeSpan MinimumBudget = TimeSpan.FromSeconds(4);

    /// <summary>Upper bound keeps derived deadlines and CancelAfter in range.</summary>
    public static readonly TimeSpan MaximumBudget = TimeSpan.FromDays(1);

    public static readonly TimeSpan HostTeardownMargin = TimeSpan.FromSeconds(1);

    public static RelayStopBudget Default => new(DefaultBudget);

    public TimeSpan DrainDeadline => TimeSpan.FromTicks(Budget.Ticks * 20 / 27);

    public TimeSpan FinalDeadline => TimeSpan.FromTicks(Budget.Ticks * 25 / 27);

    public TimeSpan CloseDeadline => Budget;

    public TimeSpan MinShutdownTimeout => Budget + HostTeardownMargin;

    public bool IsDefault => Budget == DefaultBudget;
}
