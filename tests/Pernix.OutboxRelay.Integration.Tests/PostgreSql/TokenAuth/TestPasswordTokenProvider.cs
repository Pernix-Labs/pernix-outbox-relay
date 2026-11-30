using System.Collections.Concurrent;
using System.Diagnostics;
using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth;

internal sealed class TestPasswordTokenProvider : ITokenProviderFactory
{
    public const string KindName = "TestPassword";

    public static readonly TimeSpan ShortLifetime = TimeSpan.FromSeconds(2);

    private readonly ConcurrentQueue<string> issued = new();
    private readonly ConcurrentQueue<long> fetchStarts = new();
    private volatile string value;
    private volatile string? principal;
    private volatile bool failing;
    private long delayTicks;
    private long lifetimeTicks = ShortLifetime.Ticks;
    private int fetches;
    private int pending;

    public TestPasswordTokenProvider(string value, string? principal)
    {
        this.value = value;
        this.principal = principal;
    }

    public string Kind => KindName;

    public string Value
    {
        get => value;
        set => this.value = value;
    }

    public string? Principal
    {
        get => principal;
        set => principal = value;
    }

    public bool Failing
    {
        get => failing;
        set => failing = value;
    }

    public TimeSpan Delay
    {
        get => TimeSpan.FromTicks(Interlocked.Read(ref delayTicks));
        set => Interlocked.Exchange(ref delayTicks, value.Ticks);
    }

    public TimeSpan Lifetime
    {
        get => TimeSpan.FromTicks(Interlocked.Read(ref lifetimeTicks));
        set => Interlocked.Exchange(ref lifetimeTicks, value.Ticks);
    }

    public int Fetches => Volatile.Read(ref fetches);

    public int Pending => Volatile.Read(ref pending);

    public IReadOnlyCollection<string> Issued => issued;

    public IReadOnlyCollection<long> FetchStarts => fetchStarts;

    public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) =>
        [.. settings.GetChildren().Select(child => $"{path}: unknown setting '{child.Key}'")];

    public ITokenProvider Create(string name, IConfigurationSection settings) => new Provider(this);

    private sealed class Provider(TestPasswordTokenProvider owner) : ITokenProvider
    {
        public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref owner.fetches);
            Interlocked.Increment(ref owner.pending);
            owner.fetchStarts.Enqueue(Stopwatch.GetTimestamp());
            try
            {
                await Task.Yield();
                if (owner.Delay is { } delay && delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, CancellationToken.None);
                }

                var current = owner.value;
                if (owner.failing)
                {
                    // The token in the message proves the relay never logs exception text.
                    throw new InvalidOperationException($"token endpoint refused {current}");
                }

                owner.issued.Enqueue(current);
                return new AccessToken(current, DateTimeOffset.UtcNow + owner.Lifetime, owner.principal);
            }
            finally
            {
                Interlocked.Decrement(ref owner.pending);
            }
        }
    }
}
