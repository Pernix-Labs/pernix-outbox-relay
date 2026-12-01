using System.Collections.Concurrent;
using System.Reflection;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Host.Telemetry;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Telemetry;

public sealed class OtlpBearerHeaderTests
{
    private const string Name = "telemetry";
    private const string Secret = "otlp-secret-4b1e";
    private static readonly CancellationToken None = CancellationToken.None;

    [Fact]
    public async Task Fresh_token_returns_same_header_instance()
    {
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());

        var first = await header.GetAsync(None);
        var second = await header.GetAsync(None);

        Assert.Equal($"Bearer {Secret}", first);
        Assert.Same(first, second);
    }

    [Fact]
    public async Task Rotation_rebuilds_header_once()
    {
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());
        var before = await header.GetAsync(None);

        provider.Next = Token(new string("rotated-2".AsSpan()));
        var rotated = await header.GetAsync(None);
        var again = await header.GetAsync(None);

        Assert.NotSame(before, rotated);
        Assert.Equal("Bearer rotated-2", rotated);
        Assert.Same(rotated, again);
    }

    [Fact]
    public async Task Equal_text_in_new_instance_rebuilds_with_same_value()
    {
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());
        var before = await header.GetAsync(None);

        provider.Next = Token(new string(Secret.AsSpan()));

        Assert.Equal(before, await header.GetAsync(None));
    }

    [Fact]
    public async Task Resolves_provider_lazily_once()
    {
        var resolves = 0;
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(Name, () => { resolves++; return provider; }, new TelemetryCapturingLogger());
        Assert.Equal(0, resolves);

        await header.GetAsync(None);
        await header.GetAsync(None);

        Assert.Equal(1, resolves);
    }

    [Fact]
    public async Task Failure_names_provider_and_reason_without_inner_or_message()
    {
        var provider = new SwitchProvider(Token(Secret)) { Failure = new InvalidOperationException(Secret) };
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());

        var ex = await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await header.GetAsync(None));

        Assert.Equal("token provider 'telemetry' failed (InvalidOperationException)", ex.Message);
        Assert.Null(ex.InnerException);
        Assert.Equal(Name, ex.TokenProvider);
        Assert.Equal("InvalidOperationException", ex.Reason);
        Assert.DoesNotContain(Secret, ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Pending_failure_uses_TokenFailure_reason()
    {
        var provider = new PendingProvider();
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());

        var pending = header.GetAsync(None);
        Assert.False(pending.IsCompleted);
        provider.Source.SetException(new HttpRequestException(Secret, null, System.Net.HttpStatusCode.ServiceUnavailable));

        var ex = await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await pending);
        Assert.Equal("token provider 'telemetry' failed (HttpRequestException: 503)", ex.Message);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public async Task Cancellation_reports_timeout()
    {
        var provider = new PendingProvider();
        var logger = new TelemetryCapturingLogger();
        var header = new OtlpBearerHeader(Name, () => provider, logger);
        using var cts = new CancellationTokenSource();

        var pending = header.GetAsync(cts.Token);
        await cts.CancelAsync();

        var ex = await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await pending);
        Assert.Equal("token provider 'telemetry' failed (timeout)", ex.Message);
        Assert.Equal("OTLP export authorization failed: token provider telemetry (timeout). Telemetry export is failing until it recovers.", Assert.Single(logger.Entries).Message);
    }

    [Fact]
    public async Task Resolve_failure_is_reported_and_retried()
    {
        var resolves = 0;
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(
            Name,
            () => ++resolves == 1 ? throw new InvalidOperationException(Secret) : provider,
            new TelemetryCapturingLogger());

        var ex = await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await header.GetAsync(None));
        Assert.Equal("InvalidOperationException", ex.Reason);

        Assert.Equal($"Bearer {Secret}", await header.GetAsync(None));
        Assert.Equal(2, resolves);
    }

    [Fact]
    public async Task Disposed_provider_is_reported_as_failure()
    {
        var root = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["OutboxRelay:TokenProviders:telemetry:Kind"] = "Fixed" })
            .Build();
        var section = new TokenProviderSection(new RelayConfiguration(root.GetSection(RelayConfiguration.SectionName)), [new FixedFactory()], TimeProvider.System);
        var header = new OtlpBearerHeader(Name, () => section.Get(Name), new TelemetryCapturingLogger());
        Assert.Equal($"Bearer {Secret}", await header.GetAsync(None));

        await section.DisposeAsync();

        var ex = await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await header.GetAsync(None));
        Assert.Equal("ObjectDisposedException", ex.Reason);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public async Task Streak_logs_failure_once_and_recovery_once()
    {
        var provider = new SwitchProvider(Token(Secret)) { Failure = new InvalidOperationException(Secret) };
        var logger = new TelemetryCapturingLogger();
        var header = new OtlpBearerHeader(Name, () => provider, logger);

        for (var i = 0; i < 3; i++)
        {
            await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await header.GetAsync(None));
        }

        provider.Failure = null;
        await header.GetAsync(None);
        await header.GetAsync(None);

        provider.Failure = new InvalidOperationException(Secret);
        await Assert.ThrowsAsync<OtlpAuthorizationException>(async () => await header.GetAsync(None));

        Assert.Equal(
            [
                (10, LogLevel.Warning, "OTLP export authorization failed: token provider telemetry (InvalidOperationException). Telemetry export is failing until it recovers."),
                (11, LogLevel.Information, "OTLP export authorization recovered: token provider telemetry"),
                (10, LogLevel.Warning, "OTLP export authorization failed: token provider telemetry (InvalidOperationException). Telemetry export is failing until it recovers."),
            ],
            logger.Entries.Select(e => (e.EventId, e.Level, e.Message)));
        Assert.All(logger.Entries, e => Assert.DoesNotContain(Secret, e.Message, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Cached_entry_hides_value()
    {
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());
        await header.GetAsync(None);

        var entry = typeof(OtlpBearerHeader).GetField("current", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(header)!;

        Assert.Equal("OtlpBearerHeader", entry.ToString());
    }

    [Fact]
    public async Task Fresh_path_does_not_allocate()
    {
        var provider = new SwitchProvider(Token(Secret));
        var header = new OtlpBearerHeader(Name, () => provider, new TelemetryCapturingLogger());
        await header.GetAsync(None);
        ReadFresh(header, 1);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var completed = ReadFresh(header, 1000);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.True(completed);
        Assert.Equal(0, allocated);
    }

    private static bool ReadFresh(OtlpBearerHeader header, int count)
    {
        var completed = true;
        for (var i = 0; i < count; i++)
        {
            var value = header.GetAsync(None);
            completed &= value.IsCompletedSuccessfully;
            _ = value.Result;
        }

        return completed;
    }

    private static AccessToken Token(string value) => new(value, DateTimeOffset.UtcNow.AddHours(1), null);

    private sealed class SwitchProvider(AccessToken token) : ITokenProvider
    {
        public AccessToken Next { get; set; } = token;

        public Exception? Failure { get; set; }

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            Failure is null ? new ValueTask<AccessToken>(Next) : throw Failure;
    }

    private sealed class PendingProvider : ITokenProvider
    {
        public TaskCompletionSource<AccessToken> Source { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            new(Source.Task.WaitAsync(cancellationToken));
    }

    private sealed class FixedFactory : ITokenProviderFactory
    {
        public string Kind => "Fixed";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => new SwitchProvider(Token(Secret));
    }
}

internal sealed class TelemetryCapturingLogger : ILogger
{
    private readonly ConcurrentQueue<(int EventId, LogLevel Level, string Message)> entries = new();

    public IReadOnlyList<(int EventId, LogLevel Level, string Message)> Entries => [.. entries];

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
        entries.Enqueue((eventId.Id, logLevel, formatter(state, exception)));
}
