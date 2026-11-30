using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

public static class PostgreSqlOutboxServiceCollectionExtensions
{
    public static IServiceCollection AddPostgreSqlOutbox(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddTokenProviders();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IOutboxStoreProvider, PostgreSqlOutboxStoreProvider>(
            sp => new PostgreSqlOutboxStoreProvider(sp.GetRequiredService<RelayConfiguration>(), sp.GetRequiredService<TokenProviderSection>())));
        return services;
    }

    public static TBuilder AddPostgreSqlOutbox<TBuilder>(this TBuilder builder)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.AddPostgreSqlOutbox();
        return builder;
    }
}
