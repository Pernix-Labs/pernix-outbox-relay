using System.Diagnostics;
using Pernix.OutboxRelay.Core.Leadership;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Pernix.OutboxRelay.Integration.Tests.Delivery;

internal readonly record struct RelayStop(TimeSpan Relay, TimeSpan Host);

internal static class RelayStopClock
{
    // Call after start: every OutboxRuntimeStatus.Loop is set.
    // Relay = ApplicationStopping (product T0) -> last Loop end. Host = host.StopAsync wall time.
    public static async Task<RelayStop> StopAsync(IHost host)
    {
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        var loops = host.Services.GetRequiredService<OutboxRuntimeState>().Outboxes
            .Select(o => o.Loop ?? throw new InvalidOperationException("call after start"))
            .ToArray();

        var clock = Stopwatch.StartNew();
        var t0 = TimeSpan.MinValue;
        var end = TimeSpan.MinValue;
        using var stopping = lifetime.ApplicationStopping.Register(() => t0 = clock.Elapsed);
        var relayEnded = Task.WhenAll(loops).ContinueWith(_ => end = clock.Elapsed, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

        await host.StopAsync(CancellationToken.None);
        var hostStop = clock.Elapsed;
        await relayEnded.WaitAsync(TimeSpan.FromSeconds(1));

        return new RelayStop(end - t0, hostStop);
    }
}
