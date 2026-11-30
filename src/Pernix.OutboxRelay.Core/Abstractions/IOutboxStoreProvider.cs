using Pernix.OutboxRelay.Core.Configuration;

namespace Pernix.OutboxRelay.Core.Abstractions;

public interface IOutboxStoreProvider
{
    string Name { get; }
    IReadOnlySet<OrderingMode> SupportedModes { get; }
    IOutboxStore CreateStore(OutboxOptions options);

    // Config-stage checks on Database settings. Default refuses PasswordTokenProvider so providers without token support fail fast.
    IReadOnlyList<string> ValidateDatabase(OutboxOptions outbox, string path, string? connectionString) =>
        string.IsNullOrWhiteSpace(outbox.Database?.PasswordTokenProvider)
            ? []
            : [$"{path}.PasswordTokenProvider: provider '{Name}' does not support PasswordTokenProvider"];
}
