namespace Pernix.OutboxRelay.Core.Abstractions;

public readonly record struct AccessToken(string Value, DateTimeOffset ExpiresAt, string? Principal)
{
    // The record default would print Value.
    public override string ToString() => "AccessToken";
}
