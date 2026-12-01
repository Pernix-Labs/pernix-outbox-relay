namespace Pernix.OutboxRelay.Core.Abstractions;

// Dispose discards unsent messages.
public interface IDestination : IAsyncDisposable
{
    // Longest a SendAsync call stays incomplete; the transport returns a result by then. Null: unbounded, liveness does not track the send.
    TimeSpan? SendBound { get; }

    // Null: single address. Otherwise the ordinal, non-empty set of routes it maps, fixed for the instance's lifetime. Core calls SendAsync only for a row the destination resolves.
    IReadOnlySet<string>? Routes { get; }

    Task ValidateAsync(CancellationToken ct);

    // Never throws for delivery failures. Routes null: send to the single address; main sends carry NULL-route rows only, dead letters (DeadLetter set) any row, Route as data.
    // Routes set: only a row whose Route is a key, sent to its mapped address. Same rule for main and dead letter.
    ValueTask<DeliveryResult> SendAsync(OutgoingMessage message, CancellationToken ct);
}
