using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Credentials.Google;

public static class GoogleCredentialsServiceCollectionExtensions
{
    public static IServiceCollection AddGoogleCredentials(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddTokenProviders();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ITokenProviderFactory, GoogleManagedKafkaTokenProviderFactory>(
            sp => new GoogleManagedKafkaTokenProviderFactory(
                sp.GetRequiredService<ILoggerFactory>(), sp.GetService<TimeProvider>() ?? TimeProvider.System)));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ITokenProviderFactory, GoogleCloudSqlTokenProviderFactory>(
            sp => new GoogleCloudSqlTokenProviderFactory(
                sp.GetRequiredService<ILoggerFactory>(), sp.GetService<TimeProvider>() ?? TimeProvider.System)));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ITokenProviderFactory, GoogleCloudTelemetryTokenProviderFactory>(
            sp => new GoogleCloudTelemetryTokenProviderFactory(
                sp.GetRequiredService<ILoggerFactory>(), sp.GetService<TimeProvider>() ?? TimeProvider.System)));
        return services;
    }

    public static TBuilder AddGoogleCredentials<TBuilder>(this TBuilder builder)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.AddGoogleCredentials();
        return builder;
    }
}
