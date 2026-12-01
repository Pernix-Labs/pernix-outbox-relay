using System.Collections.Concurrent;
using System.Diagnostics;
using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Integration.Tests.Telemetry;

internal sealed class TestOtlpTokenProvider : ITokenProviderFactory
{
    public const string KindName = "TestOtlp";

    private readonly ConcurrentQueue<string> issued = new();
    private readonly ConcurrentQueue<long> callStarts = new();
    private volatile string value = NewValue();
    private volatile bool failing;
    private volatile TaskCompletionSource? hold;
    private long lifetimeTicks = TimeSpan.FromHours(1).Ticks;
    private int calls;

    public string Kind => KindName;

    // Part of the failure message. It must never reach a log or SDK diagnostic.
    public string FailureSentinel { get; } = $"otlp-failure-sentinel-{Guid.NewGuid():N}";

    public string Value
    {
        get => value;
        set => this.value = value;
    }

    public bool Failing
    {
        get => failing;
        set => failing = value;
    }

    public TimeSpan Lifetime
    {
        get => TimeSpan.FromTicks(Interlocked.Read(ref lifetimeTicks));
        set => Interlocked.Exchange(ref lifetimeTicks, value.Ticks);
    }

    public int Calls => Volatile.Read(ref calls);

    public IReadOnlyCollection<string> Issued => issued;

    public IReadOnlyCollection<long> CallStarts => callStarts;

    public static string NewValue() => $"otlp-token-{Guid.NewGuid():N}";

    public void Hold() => hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Release() => Interlocked.Exchange(ref hold, null)?.TrySetResult();

    public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) =>
        [.. settings.GetChildren().Select(child => $"{path}: unknown setting '{child.Key}'")];

    public ITokenProvider Create(string name, IConfigurationSection settings) => new Provider(this);

    private sealed class Provider(TestOtlpTokenProvider owner) : ITokenProvider
    {
        public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref owner.calls);
            owner.callStarts.Enqueue(Stopwatch.GetTimestamp());
            await Task.Yield();
            if (owner.hold is { } gate)
            {
                await gate.Task.WaitAsync(cancellationToken);
            }

            var current = owner.value;
            if (owner.failing)
            {
                throw new HttpRequestException($"{owner.FailureSentinel} {current}");
            }

            owner.issued.Enqueue(current);
            return new AccessToken(current, DateTimeOffset.UtcNow + owner.Lifetime, Principal: null);
        }
    }
}
