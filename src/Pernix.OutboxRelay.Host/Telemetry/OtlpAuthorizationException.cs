namespace Pernix.OutboxRelay.Host.Telemetry;

// No inner exception: the OTel EventSource logs ex.ToString(), and third-party text may carry a token.
internal sealed class OtlpAuthorizationException(string tokenProvider, string reason)
    : Exception($"token provider '{tokenProvider}' failed ({reason})")
{
    public string TokenProvider { get; } = tokenProvider;

    public string Reason { get; } = reason;
}
