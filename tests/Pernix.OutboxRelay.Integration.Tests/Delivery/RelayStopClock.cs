using System.Diagnostics;
using Pernix.OutboxRelay.Core.Leadership;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Pernix.OutboxRelay.Integration.Tests.Delivery;

internal readonly record struct RelayStop(TimeSpan Relay, TimeSpan Host);

internal static class RelayStopClock
{
    // Call after start: every OutboxRuntimeStatus.Loop is set and still running.
    // Relay = ApplicationStopping (product T0) -> last Loop end. Host = host.StopAsync wall time.
    // If loops are still running 1 s after host.StopAsync returns, Relay is measured to that moment (a lower bound),
    // so the caller's bound assert fails with its own message instead of a TimeoutException.
    public static async Task<RelayStop> StopAsync(IHost host)
    {
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        var loops = host.Services.GetRequiredService<OutboxRuntimeState>().Outboxes
            .Select(o => o.Loop is { IsCompleted: false } loop ? loop : throw new InvalidOperationException("call after start"))
            .ToArray();

        var clock = Stopwatch.StartNew();
        var t0 = TimeSpan.MinValue;
        var end = TimeSpan.MinValue;
        using var stopping = lifetime.ApplicationStopping.Register(() => t0 = clock.Elapsed);
        var relayEnded = Task.WhenAll(loops).ContinueWith(_ => end = clock.Elapsed, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

        await host.StopAsync(CancellationToken.None);
        var hostStop = clock.Elapsed;
        var ended = await Task.WhenAny(relayEnded, Task.Delay(TimeSpan.FromSeconds(1))) == relayEnded;
        var relayEnd = ended ? end : clock.Elapsed;

        return new RelayStop(relayEnd - t0, hostStop);
    }
}
