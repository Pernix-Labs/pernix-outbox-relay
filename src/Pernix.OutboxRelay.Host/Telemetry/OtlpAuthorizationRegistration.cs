using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OpenTelemetry.Exporter;

namespace Pernix.OutboxRelay.Host.Telemetry;

internal static class OtlpAuthorizationRegistration
{
    private const string LoggerCategory = "Pernix.OutboxRelay.Host.Telemetry";

    internal static IServiceCollection AddOtlpAuthorization(this IServiceCollection services, string tokenProviderName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(tokenProviderName);

        // The provider is resolved on the first request, never at registration or provider build.
        services.TryAddSingleton(sp => new OtlpBearerHeader(
            tokenProviderName,
            () => sp.GetRequiredService<TokenProviderSection>().Get(tokenProviderName),
            sp.GetRequiredService<ILoggerFactory>().CreateLogger(LoggerCategory)));
        services.TryAddSingleton<OtlpAuthorizedHttpClientFactory>();

        services.AddOptions<OtlpExporterOptions>()
            .Configure<OtlpAuthorizedHttpClientFactory>((o, f) => o.HttpClientFactory = () => f.Create(o));
        return services;
    }
}
