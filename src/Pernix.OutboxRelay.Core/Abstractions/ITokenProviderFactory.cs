using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Core.Abstractions;

public interface ITokenProviderFactory
{
    string Kind { get; }

    // settings = OutboxRelay:TokenProviders:<name>:<Kind> (may not exist). path = "TokenProviders[<name>].<Kind>".
    IReadOnlyList<string> Validate(IConfigurationSection settings, string path);

    ITokenProvider Create(string name, IConfigurationSection settings);
}
