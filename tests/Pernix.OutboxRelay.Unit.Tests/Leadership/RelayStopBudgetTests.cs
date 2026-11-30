using Pernix.OutboxRelay.Core.Leadership;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Leadership;

public sealed class RelayStopBudgetTests
{
    [Theory]
    [InlineData(27, 200_000_000L, 250_000_000L, 280_000_000L)]
    [InlineData(9, 66_666_666L, 83_333_333L, 100_000_000L)]
    [InlineData(8, 59_259_259L, 74_074_074L, 90_000_000L)]
    [InlineData(4, 29_629_629L, 37_037_037L, 50_000_000L)]
    public void Deadlines_match_the_derived_values_table_to_the_tick(int seconds, long drainTicks, long finalTicks, long minShutdownTicks)
    {
        var budget = new RelayStopBudget(TimeSpan.FromSeconds(seconds));

        Assert.Equal(drainTicks, budget.DrainDeadline.Ticks);
        Assert.Equal(finalTicks, budget.FinalDeadline.Ticks);
        Assert.Equal(TimeSpan.FromSeconds(seconds), budget.CloseDeadline);
        Assert.Equal(minShutdownTicks, budget.MinShutdownTimeout.Ticks);
    }

    [Fact]
    public void Default_reproduces_20_25_27_seconds_exactly()
    {
        var budget = RelayStopBudget.Default;

        Assert.True(budget.IsDefault);
        Assert.Equal(TimeSpan.FromSeconds(27), budget.Budget);
        Assert.Equal(TimeSpan.FromSeconds(20), budget.DrainDeadline);
        Assert.Equal(TimeSpan.FromSeconds(25), budget.FinalDeadline);
        Assert.Equal(TimeSpan.FromSeconds(27), budget.CloseDeadline);
        Assert.Equal(TimeSpan.FromSeconds(28), budget.MinShutdownTimeout);
    }

    [Fact]
    public void Constants_match_the_design()
    {
        Assert.Equal(TimeSpan.FromSeconds(27), RelayStopBudget.DefaultBudget);
        Assert.Equal(TimeSpan.FromSeconds(4), RelayStopBudget.MinimumBudget);
        Assert.Equal(TimeSpan.FromSeconds(1), RelayStopBudget.HostTeardownMargin);
        Assert.False(new RelayStopBudget(TimeSpan.FromSeconds(8)).IsDefault);
    }
}
