namespace Pernix.OutboxRelay.Core.Abstractions;

// Fetch failure throws. Consumers log only TokenFailure.Describe(exception), never Message.
public interface ITokenProvider
{
    ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken);
}
