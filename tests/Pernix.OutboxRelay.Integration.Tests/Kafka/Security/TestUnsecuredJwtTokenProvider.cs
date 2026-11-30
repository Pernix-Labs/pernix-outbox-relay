using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Pernix.OutboxRelay.Core.Abstractions;
using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

internal sealed class TestUnsecuredJwtTokenProvider : ITokenProviderFactory
{
    public const string KindName = "TestUnsecuredJwt";
    public const string Subject = "relay";

    private static readonly TimeSpan DefaultLifetime = TimeSpan.FromMinutes(5);

    private readonly ConcurrentQueue<string> issued = new();
    private int fetches;
    private volatile bool failing;

    public string Kind => KindName;

    public string Marker { get; } = $"fake-token-{Guid.NewGuid():N}";

    public int Fetches => Volatile.Read(ref fetches);

    public IReadOnlyCollection<string> Issued => issued;

    public bool Failing
    {
        get => failing;
        set => failing = value;
    }

    public IReadOnlyList<string> Validate(IConfigurationSection settings, string path)
    {
        var failures = new List<string>();
        foreach (var child in settings.GetChildren())
        {
            if (child.Key != "Lifetime")
            {
                failures.Add($"{path}: unknown setting '{child.Key}'");
            }
            else if (!TimeSpan.TryParse(child.Value, CultureInfo.InvariantCulture, out var lifetime) || lifetime <= TimeSpan.Zero)
            {
                failures.Add($"{path}.Lifetime: must be a positive time span");
            }
        }

        return failures;
    }

    public ITokenProvider Create(string name, IConfigurationSection settings)
    {
        var lifetime = settings["Lifetime"] is { } value ? TimeSpan.Parse(value, CultureInfo.InvariantCulture) : DefaultLifetime;
        return new Provider(this, lifetime);
    }

    private sealed class Provider(TestUnsecuredJwtTokenProvider owner, TimeSpan lifetime) : ITokenProvider
    {
        public async ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref owner.fetches);

            await Task.Yield();
            if (owner.failing)
            {
                // The marker in the message proves the relay never logs exception text.
                throw new InvalidOperationException($"token endpoint refused {owner.Marker}");
            }

            var now = DateTimeOffset.UtcNow;
            var expiresAt = now + lifetime;
            var header = Encode("{\"alg\":\"none\"}");
            var claims = Encode(string.Create(
                CultureInfo.InvariantCulture,
                $"{{\"sub\":\"{Subject}\",\"iat\":{now.ToUnixTimeSeconds()},\"exp\":{expiresAt.ToUnixTimeSeconds()},\"jti\":\"{owner.Marker}-{Guid.NewGuid():N}\"}}"));
            var token = $"{header}.{claims}.";
            owner.issued.Enqueue(token);
            return new AccessToken(token, expiresAt, Subject);
        }

        private static string Encode(string json) =>
            Convert.ToBase64String(Encoding.UTF8.GetBytes(json)).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }
}
