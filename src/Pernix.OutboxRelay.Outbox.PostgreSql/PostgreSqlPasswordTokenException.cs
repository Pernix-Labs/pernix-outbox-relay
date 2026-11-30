using Pernix.OutboxRelay.Core.Configuration;

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

// Message names the provider and TokenFailure.Describe only. Never the token or the inner Message.
internal sealed class PostgreSqlPasswordTokenException : Exception
{
    public PostgreSqlPasswordTokenException(string tokenProvider, Exception inner)
        : base($"token provider '{tokenProvider}' failed ({TokenFailure.Describe(inner)})", inner)
    {
        TokenProvider = tokenProvider;
    }

    public PostgreSqlPasswordTokenException(string tokenProvider, string reason)
        : base($"token provider '{tokenProvider}' {reason}")
    {
        TokenProvider = tokenProvider;
    }

    public string TokenProvider { get; }
}
