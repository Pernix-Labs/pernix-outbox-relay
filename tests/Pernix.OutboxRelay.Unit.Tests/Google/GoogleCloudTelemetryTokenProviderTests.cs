using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleCloudTelemetryTokenProviderTests
{
    private const string AccessTokenValue = "fake-access-token-for-telemetry";
    private static readonly DateTimeOffset ExpiresAt = DateTimeOffset.FromUnixTimeSeconds(1764496800).AddMinutes(60);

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

    private static GoogleCloudTelemetryTokenProvider Create(FakeSource source, CapturingLogger? logger = null) =>
        new("otel", source, logger ?? new CapturingLogger());

    [Fact]
    public async Task Value_is_the_raw_access_token()
    {
        Assert.Equal(AccessTokenValue, (await Create(new FakeSource("relay@p.iam.gserviceaccount.com")).GetTokenAsync(CancellationToken.None)).Value);
    }

    [Fact]
    public async Task Expiry_is_the_access_token_expiry()
    {
        Assert.Equal(ExpiresAt, (await Create(new FakeSource("relay@p.iam.gserviceaccount.com")).GetTokenAsync(CancellationToken.None)).ExpiresAt);
    }

    [Fact]
    public async Task Principal_is_the_account_email_unchanged()
    {
        Assert.Equal(
            "relay@p.iam.gserviceaccount.com",
            (await Create(new FakeSource("relay@p.iam.gserviceaccount.com")).GetTokenAsync(CancellationToken.None)).Principal);
    }

    [Fact]
    public async Task Missing_email_yields_null_principal_without_failing()
    {
        var token = await Create(new FakeSource(null)).GetTokenAsync(CancellationToken.None);

        Assert.Equal(AccessTokenValue, token.Value);
        Assert.Null(token.Principal);
    }

    [Fact]
    public async Task First_success_logs_400_once_without_token()
    {
        var logger = new CapturingLogger();
        var source = new FakeSource("relay@p.iam.gserviceaccount.com");
        var provider = Create(source, logger);

        await provider.GetTokenAsync(CancellationToken.None);
        await provider.GetTokenAsync(CancellationToken.None);

        var entry = Assert.Single(logger.Entries);
        Assert.Equal(400, entry.Id.Id);
        Assert.Equal("GoogleTokenProviderReady", entry.Id.Name);
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal("Google token provider otel uses ComputeCredential as relay@p.iam.gserviceaccount.com", entry.Message);
        Assert.DoesNotContain(AccessTokenValue, entry.Message, StringComparison.Ordinal);
        Assert.Equal(2, source.Calls);
    }

    [Fact]
    public async Task Log_names_the_credential_type_when_email_is_unknown()
    {
        var logger = new CapturingLogger();

        await Create(new FakeSource(null), logger).GetTokenAsync(CancellationToken.None);

        Assert.Equal("Google token provider otel uses ComputeCredential as ComputeCredential", Assert.Single(logger.Entries).Message);
    }

    [Fact]
    public void Dispose_disposes_the_source()
    {
        var source = new FakeSource(null);

        Create(source).Dispose();

        Assert.True(source.Disposed);
    }
}
