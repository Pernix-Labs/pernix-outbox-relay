using System.Collections.Concurrent;
using Pernix.OutboxRelay.Integration.Tests.Leadership;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Kafka.Security;

[Collection(SecureKafkaCollection.Name)]
public sealed class KafkaSecurityLogSecrecyTests(PostgreSqlFixture postgres, SecureKafkaFixture kafka)
{
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task Oauthbearer_refresh_failure_and_plain_runs_never_log_tokens_or_password()
    {
        var oauth = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.OAuth, tokenLifetime: TimeSpan.FromSeconds(15));
        var plain = await SecureRelaySetup.CreateAsync(postgres, kafka, SecureListener.Plain);
        await using var oauthRelay = oauth.Relay();
        await using var plainRelay = plain.Relay();
        _ = oauthRelay.Services;
        _ = plainRelay.Services;

        await oauth.InsertTagAsync(1);
        await plain.InsertTagAsync(1);
        Assert.True(await EmptyAsync(oauth), "OAUTHBEARER row not delivered");
        Assert.True(await EmptyAsync(plain), "PLAIN row not delivered");

        Assert.True(await LeadershipTests.EventuallyAsync(() => oauth.Tokens.Issued.Count >= 2, DeliveryTimeout), "token never refreshed");
        oauth.Tokens.Failing = true;
        Assert.True(await LeadershipTests.EventuallyAsync(() => oauth.Logs.Has(KafkaTokenRefreshFailed), DeliveryTimeout), "event 205 not logged");
        var issued = oauth.Tokens.Issued.Count;
        oauth.Tokens.Failing = false;
        Assert.True(await LeadershipTests.EventuallyAsync(() => oauth.Tokens.Issued.Count > issued, DeliveryTimeout), "no token after recovery");

        await oauth.InsertTagAsync(2);
        Assert.True(await EmptyAsync(oauth), "OAUTHBEARER row not delivered after recovery");

        AssertSecretFree(kafka, oauth, plain);
    }

    internal const int KafkaTokenRefreshFailed = 205;

    internal static void AssertSecretFree(SecureKafkaFixture kafka, params SecureRelaySetup[] setups)
    {
        var secrets = new List<string> { kafka.PlainPassword };
        foreach (var tokens in setups.Select(s => s.Tokens))
        {
            secrets.Add(tokens.Marker);
            foreach (var token in tokens.Issued)
            {
                secrets.Add(token);
                secrets.Add(token.Split('.')[1]);
            }
        }

        var entries = setups.SelectMany(s => s.Logs.Entries).ToList();
        Assert.NotEmpty(entries);
        Assert.All(entries, e => Assert.All(secrets, secret =>
        {
            Assert.DoesNotContain(secret, e.Message, StringComparison.Ordinal);
            Assert.All(e.StateValues, v => Assert.DoesNotContain(secret, v, StringComparison.Ordinal));
        }));
    }

    private static Task<bool> EmptyAsync(SecureRelaySetup setup) =>
        LeadershipTests.EventuallyAsync(async () => await setup.CountAsync() == 0, DeliveryTimeout);
}

internal sealed record SecureLogEntry(string Category, LogLevel Level, EventId EventId, string Message, IReadOnlyList<string> StateValues);

internal sealed class SecureLogCapture : ILoggerProvider
{
    private readonly ConcurrentQueue<SecureLogEntry> entries = new();

    public IReadOnlyCollection<SecureLogEntry> Entries => entries;

    public bool Has(int eventId) => entries.Any(e => e.EventId.Id == eventId);

    public bool Has(string eventName) => entries.Any(e => e.EventId.Name == eventName);

    public ILogger CreateLogger(string categoryName) => new Logger(categoryName, entries);

    public void Dispose()
    {
    }

    private sealed class Logger(string category, ConcurrentQueue<SecureLogEntry> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var values = state as IEnumerable<KeyValuePair<string, object?>> ?? [];
            entries.Enqueue(new SecureLogEntry(
                category,
                logLevel,
                eventId,
                formatter(state, exception) + exception,
                [.. values.Select(kv => kv.Value?.ToString() ?? string.Empty)]));
        }
    }
}
