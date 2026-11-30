namespace Pernix.OutboxRelay.Core.Configuration;

public sealed class RelayOptions
{
    public List<DestinationOptions> Destinations { get; set; } = [];
    public List<OutboxOptions> Outboxes { get; set; } = [];

    // Null means the default, 00:00:27.
    public TimeSpan? StopBudget { get; set; }

    internal List<string> BindingFailures { get; } = [];
}
