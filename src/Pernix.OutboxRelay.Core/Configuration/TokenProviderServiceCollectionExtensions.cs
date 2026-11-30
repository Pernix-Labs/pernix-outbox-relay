using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Pernix.OutboxRelay.Core.Configuration;

public static class TokenProviderServiceCollectionExtensions
{
    public static IServiceCollection AddTokenProviders(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton(sp => new TokenProviderSection(
            sp.GetRequiredService<RelayConfiguration>(),
            sp.GetServices<ITokenProviderFactory>(),
            sp.GetService<TimeProvider>() ?? TimeProvider.System));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IRelaySectionValidator, TokenProviderSection>(
            sp => sp.GetRequiredService<TokenProviderSection>()));
        return services;
    }
}
