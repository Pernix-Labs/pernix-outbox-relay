using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleCloudSqlTokenProviderTests
{
    private const string AccessTokenValue = "fake-access-token-for-cloud-sql";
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

    private static GoogleCloudSqlTokenProvider Create(string? principal, FakeSource source, CapturingLogger? logger = null) =>
        new("sql", principal, source, logger ?? new CapturingLogger());

    [Fact]
    public async Task Value_is_the_raw_access_token_and_user_is_the_trimmed_account_email()
    {
        var token = await Create(null, new FakeSource("relay@p.iam.gserviceaccount.com")).GetTokenAsync(CancellationToken.None);

        Assert.Equal(AccessTokenValue, token.Value);
        Assert.Equal("relay@p.iam", token.Principal);
    }

    [Fact]
    public async Task Expiry_is_the_access_token_expiry()
    {
        Assert.Equal(ExpiresAt, (await Create(null, new FakeSource("relay@p.iam.gserviceaccount.com")).GetTokenAsync(CancellationToken.None)).ExpiresAt);
    }

    [Fact]
    public async Task Principal_setting_wins_and_is_trimmed()
    {
        var token = await Create("override@p.iam.gserviceaccount.com", new FakeSource("relay@p.iam.gserviceaccount.com"))
            .GetTokenAsync(CancellationToken.None);

        Assert.Equal("override@p.iam", token.Principal);
    }

    [Fact]
    public async Task Principal_setting_with_surrounding_whitespace_is_trimmed_before_the_suffix_rule()
    {
        var token = await Create(" sa@p.iam.gserviceaccount.com ", new FakeSource("relay@p.iam.gserviceaccount.com"))
            .GetTokenAsync(CancellationToken.None);

        Assert.Equal("sa@p.iam", token.Principal);
    }

    [Fact]
    public async Task User_email_is_kept_unchanged()
    {
        Assert.Equal("dev@example.com", (await Create(null, new FakeSource("dev@example.com")).GetTokenAsync(CancellationToken.None)).Principal);
    }

    [Fact]
    public async Task Missing_email_yields_null_principal_without_failing()
    {
        var token = await Create(null, new FakeSource(null)).GetTokenAsync(CancellationToken.None);

        Assert.Equal(AccessTokenValue, token.Value);
        Assert.Null(token.Principal);
    }

    [Fact]
    public async Task First_success_logs_402_once_without_token()
    {
        var logger = new CapturingLogger();
        var source = new FakeSource("relay@p.iam.gserviceaccount.com");
        var provider = Create(null, source, logger);

        await provider.GetTokenAsync(CancellationToken.None);
        await provider.GetTokenAsync(CancellationToken.None);

        var entry = Assert.Single(logger.Entries);
        Assert.Equal(402, entry.Id.Id);
        Assert.Equal("GoogleCloudSqlTokenProviderReady", entry.Id.Name);
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal(
            "Google token provider sql uses ComputeCredential as relay@p.iam.gserviceaccount.com, Cloud SQL user relay@p.iam", entry.Message);
        Assert.DoesNotContain(AccessTokenValue, entry.Message, StringComparison.Ordinal);
        Assert.Equal(2, source.Calls);
    }

    [Fact]
    public void Dispose_disposes_the_source()
    {
        var source = new FakeSource(null);

        Create(null, source).Dispose();

        Assert.True(source.Disposed);
    }
}
