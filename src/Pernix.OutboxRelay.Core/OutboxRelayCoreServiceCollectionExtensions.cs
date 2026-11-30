using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Core.Diagnostics;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Core.Stats;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Core;

public static class OutboxRelayCoreServiceCollectionExtensions
{
    public static IServiceCollection AddOutboxRelayCore(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton(sp =>
            new RelayConfiguration(sp.GetRequiredService<IConfiguration>().GetSection(RelayConfiguration.SectionName)));
        services.AddSingleton<ValidatedOutboxes>();
        services.AddSingleton<OutboxRuntimeState>();
        services.TryAddSingleton<ILeadershipJitter, RandomLeadershipJitter>();
        services.TryAddSingleton(TimeProvider.System);
        services.AddTokenProviders();

        services.AddHostedService<RelayStartupValidator>();
        services.AddHostedService(sp => new OutboxWorkerService(
            sp.GetRequiredService<ValidatedOutboxes>(),
            sp.GetRequiredService<OutboxRuntimeState>(),
            sp.GetRequiredService<ILeadershipJitter>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<OutboxWorkerService>>())
        {
            Lifetime = sp.GetService<IHostApplicationLifetime>(),
        });
        services.AddHostedService<OutboxStatsService>();
        services.AddHostedService<LeaderGaugeRegistration>();
        return services;
    }
}
