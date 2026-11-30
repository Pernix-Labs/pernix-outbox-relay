using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleManagedKafkaTokenProviderTests
{
    private const string AccessTokenValue = "fake-access-token-for-provider";
    private static readonly DateTimeOffset Now = DateTimeOffset.FromUnixTimeSeconds(1764496800);
    private static readonly DateTimeOffset ExpiresAt = Now.AddMinutes(60);

    private sealed class FakeSource(string? accountEmail) : IGoogleAccessTokenSource, IDisposable
    {
        public int Calls { get; private set; }
        public bool Disposed { get; private set; }

        public ValueTask<GoogleAccessToken> GetAsync(CancellationToken cancellationToken)
        {
            Calls++;
            return ValueTask.FromResult(new GoogleAccessToken(AccessTokenValue, ExpiresAt, accountEmail, "ComputeCredential"));
        }

        public void Dispose() => Disposed = true;
    }

    private sealed class CapturingLogger : ILogger
    {
        public List<(EventId Id, LogLevel Level, string Message)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((eventId, logLevel, formatter(state, exception)));
    }

    private static GoogleManagedKafkaTokenProvider Create(string? principal, FakeSource source, CapturingLogger logger) =>
        new("gcp", principal, source, new FakeTimeProvider(Now), logger);

    [Fact]
    public async Task Account_email_is_the_default_principal()
    {
        var provider = Create(null, new FakeSource("sa@p.iam.gserviceaccount.com"), new CapturingLogger());

        var token = await provider.GetTokenAsync(CancellationToken.None);

        Assert.Equal("sa@p.iam.gserviceaccount.com", token.Principal);
        Assert.Equal(GoogleManagedKafkaToken.Encode(AccessTokenValue, "sa@p.iam.gserviceaccount.com", Now, ExpiresAt), token.Value);
    }

    [Fact]
    public async Task Principal_setting_wins_over_account_email()
    {
        var provider = Create("override@p.iam.gserviceaccount.com", new FakeSource("sa@p.iam.gserviceaccount.com"), new CapturingLogger());

        var token = await provider.GetTokenAsync(CancellationToken.None);

        Assert.Equal("override@p.iam.gserviceaccount.com", token.Principal);
        Assert.Equal(GoogleManagedKafkaToken.Encode(AccessTokenValue, "override@p.iam.gserviceaccount.com", Now, ExpiresAt), token.Value);
    }

    [Fact]
    public async Task Principal_setting_covers_credential_without_email()
    {
        var provider = Create("user@example.com", new FakeSource(null), new CapturingLogger());

        Assert.Equal("user@example.com", (await provider.GetTokenAsync(CancellationToken.None)).Principal);
    }

    [Fact]
    public async Task Missing_principal_fails_naming_the_setting()
    {
        var logger = new CapturingLogger();
        var provider = Create(null, new FakeSource(null), logger);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => provider.GetTokenAsync(CancellationToken.None).AsTask());

        Assert.Equal(
            "GoogleManagedKafka: principal unknown for this credential; set TokenProviders.gcp.GoogleManagedKafka.Principal", ex.Message);
        Assert.DoesNotContain(AccessTokenValue, ex.Message, StringComparison.Ordinal);
        Assert.Empty(logger.Entries);
    }

    [Fact]
    public async Task Expiry_is_the_access_token_expiry()
    {
        var provider = Create(null, new FakeSource("sa@p.iam.gserviceaccount.com"), new CapturingLogger());

        Assert.Equal(ExpiresAt, (await provider.GetTokenAsync(CancellationToken.None)).ExpiresAt);
    }

    [Fact]
    public async Task First_success_logs_400_once_without_token()
    {
        var logger = new CapturingLogger();
        var source = new FakeSource("sa@p.iam.gserviceaccount.com");
        var provider = Create(null, source, logger);

        var first = await provider.GetTokenAsync(CancellationToken.None);
        await provider.GetTokenAsync(CancellationToken.None);

        var entry = Assert.Single(logger.Entries);
        Assert.Equal(400, entry.Id.Id);
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal("Google token provider gcp uses ComputeCredential as sa@p.iam.gserviceaccount.com", entry.Message);
        Assert.DoesNotContain(AccessTokenValue, entry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(first.Value, entry.Message, StringComparison.Ordinal);
        Assert.Equal(2, source.Calls);
    }

    [Fact]
    public void Dispose_disposes_the_source()
    {
        var source = new FakeSource(null);

        Create(null, source, new CapturingLogger()).Dispose();

        Assert.True(source.Disposed);
    }
}
