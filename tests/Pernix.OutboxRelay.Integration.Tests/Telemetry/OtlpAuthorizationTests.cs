using System.Collections.Concurrent;
using System.Diagnostics;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Host.Telemetry;
using Pernix.OutboxRelay.Integration.Tests.Delivery;
using Pernix.OutboxRelay.Integration.Tests.Kafka;
using Pernix.OutboxRelay.Integration.Tests.PostgreSql;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Logs;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Telemetry;

public sealed class OtlpAuthorizationTests(PostgreSqlFixture postgres, KafkaFixture kafka)
{
    [Theory]
    [InlineData(OtlpTestRelay.Grpc)]
    [InlineData(OtlpTestRelay.HttpProtobuf)]
    public async Task Trace_and_metric_requests_carry_bearer_and_static_header(string protocol)
    {
        await using var relay = await OtlpTestRelay.StartAsync(postgres, kafka, protocol);

        Assert.True(await relay.BothSignalsAsync(r => r.Authorization.Count > 0), $"no authorized trace and metric export: {relay.Describe()}");

        var requests = relay.Receiver.Requests;
        var bearer = $"Bearer {relay.Tokens.Value}";
        var (traces, metrics, version) = protocol == OtlpTestRelay.Grpc
            ? (FakeOtlpReceiver.TracesGrpcPath, FakeOtlpReceiver.MetricsGrpcPath, "HTTP/2")
            : (FakeOtlpReceiver.TracesHttpPath, FakeOtlpReceiver.MetricsHttpPath, "HTTP/1.1");
        Assert.Contains(requests, r => r.Path == traces);
        Assert.Contains(requests, r => r.Path == metrics);
        Assert.All(requests, r =>
        {
            Assert.Contains(r.Path, (string[])[traces, metrics]);
            Assert.Equal(version, r.Protocol);
            Assert.Equal([bearer], r.Authorization);
            Assert.Equal(["keep"], r.Values(OtlpTestRelay.StaticHeader));
        });
        Assert.Equal(1, relay.Tokens.Calls);
    }

    [Fact]
    public async Task Rotated_token_reaches_later_requests_without_restart()
    {
        await using var relay = await OtlpTestRelay.StartAsync(postgres, kafka, OtlpTestRelay.Grpc, tokens => tokens.Lifetime = TimeSpan.FromSeconds(2));
        var first = relay.Tokens.Value;
        Assert.True(await relay.BothSignalsAsync(r => r.Authorization is [var a] && a == $"Bearer {first}"), "first token not exported");

        var second = TestOtlpTokenProvider.NewValue();
        relay.Tokens.Value = second;

        Assert.True(await relay.BothSignalsAsync(r => r.Authorization is [var a] && a == $"Bearer {second}"), "rotated token not exported");
        var firstSeenAt = relay.Receiver.Requests.First(r => r.Authorization is [var a] && a == $"Bearer {second}").Sequence;
        await relay.GenerateTrafficAsync(TimeSpan.FromSeconds(1.5));

        var later = relay.Receiver.Requests.Where(r => r.Sequence > firstSeenAt + 2).ToList();
        Assert.NotEmpty(later);
        Assert.All(later, r => Assert.Equal([$"Bearer {second}"], r.Authorization));
        Assert.All(relay.Receiver.Requests, r => Assert.Contains(r.Authorization.Single(), (string[])[$"Bearer {first}", $"Bearer {second}"]));
    }

    [Fact]
    public async Task Absent_reference_sends_no_authorization_and_never_calls_the_provider()
    {
        await using var relay = await OtlpTestRelay.StartAsync(postgres, kafka, OtlpTestRelay.Grpc, authorize: false);

        Assert.True(await relay.BothSignalsAsync(_ => true), "no trace and metric export");

        Assert.All(relay.Receiver.Requests, r =>
        {
            Assert.Empty(r.Authorization);
            Assert.Equal(["keep"], r.Values(OtlpTestRelay.StaticHeader));
        });
        Assert.Null(relay.Factory.Services.GetService<OtlpBearerHeader>());
        Assert.Null(relay.Factory.Services.GetService<OtlpAuthorizedHttpClientFactory>());
        Assert.Equal(0, relay.Tokens.Calls);
    }

    [Fact]
    public async Task Logs_are_never_exported()
    {
        await using var relay = await OtlpTestRelay.StartAsync(postgres, kafka, OtlpTestRelay.Grpc);

        // Two metric intervals after both signals arrived: a logs exporter would have exported by now.
        Assert.True(await relay.BothSignalsAsync(_ => true), "no trace and metric export");
        await relay.GenerateTrafficAsync(TimeSpan.FromSeconds(1));

        Assert.NotEmpty(relay.Logs.Entries);
        Assert.DoesNotContain(relay.Receiver.Requests, r => r.Signal is OtlpRequestSignal.Logs or OtlpRequestSignal.Other);
        Assert.Null(relay.Factory.Services.GetService<LoggerProvider>());
        Assert.DoesNotContain(
            relay.Factory.Services.GetServices<ILoggerProvider>(),
            p => p.GetType().FullName!.StartsWith("OpenTelemetry", StringComparison.Ordinal));
    }
}

internal sealed record CapturedLog(long Timestamp, string Category, LogLevel Level, int EventId, string Message, IReadOnlyDictionary<string, string> State);

internal sealed class CapturingLoggerProvider : ILoggerProvider
{
    private readonly ConcurrentQueue<CapturedLog> entries = new();

    public IReadOnlyList<CapturedLog> Entries => [.. entries];

    public IReadOnlyList<CapturedLog> Events(int eventId) =>
        [.. entries.Where(e => e.EventId == eventId && e.Category == OtlpTestRelay.TelemetryCategory)];

    public ILogger CreateLogger(string categoryName) => new Logger(categoryName, entries);

    public void Dispose()
    {
    }

    private sealed class Logger(string category, ConcurrentQueue<CapturedLog> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var values = state as IEnumerable<KeyValuePair<string, object?>> ?? [];
            var stateValues = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var (key, value) in values)
            {
                stateValues[key] = value?.ToString() ?? string.Empty;
            }

            entries.Enqueue(new CapturedLog(Stopwatch.GetTimestamp(), category, logLevel, eventId.Id, formatter(state, exception) + exception, stateValues));
        }
    }
}

internal sealed class OtlpTestRelay : IAsyncDisposable
{
    public const string Grpc = "grpc";
    public const string HttpProtobuf = "http/protobuf";
    public const string TokenProviderName = "otlp";
    public const string StaticHeader = "x-test";
    public const string TelemetryCategory = "Pernix.OutboxRelay.Host.Telemetry";
    public const int AuthorizationFailed = 10;
    public const int AuthorizationRecovered = 11;

    public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private const string ProbePath = "/otlp-probe";

    private readonly RelayFactory root;

    private OtlpTestRelay(FakeOtlpReceiver receiver, TestOtlpTokenProvider tokens, CapturingLoggerProvider logs, DeliverySetup setup, RelayFactory root, WebApplicationFactory<Program> factory, HttpClient client)
    {
        this.root = root;
        Receiver = receiver;
        Tokens = tokens;
        Logs = logs;
        Setup = setup;
        Factory = factory;
        Client = client;
    }

    public FakeOtlpReceiver Receiver { get; }

    public TestOtlpTokenProvider Tokens { get; }

    public CapturingLoggerProvider Logs { get; }

    public DeliverySetup Setup { get; }

    public WebApplicationFactory<Program> Factory { get; }

    public HttpClient Client { get; }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static async Task<OtlpTestRelay> StartAsync(
        PostgreSqlFixture postgres,
        KafkaFixture kafka,
        string protocol,
        Action<TestOtlpTokenProvider>? arrange = null,
        bool authorize = true,
        IReadOnlyDictionary<string, string?>? rootSettings = null,
        CapturingLoggerProvider? logs = null)
    {
        var receiver = await FakeOtlpReceiver.StartAsync();
        var tokens = new TestOtlpTokenProvider();
        arrange?.Invoke(tokens);
        logs ??= new CapturingLoggerProvider();
        var setup = await DeliverySetup.CreateAsync(postgres, kafka);

        var settings = new Dictionary<string, string?>
        {
            ["OTEL_EXPORTER_OTLP_ENDPOINT"] = receiver.EndpointFor(protocol),
            ["OTEL_EXPORTER_OTLP_PROTOCOL"] = protocol,
            ["OTEL_EXPORTER_OTLP_HEADERS"] = $"{StaticHeader}=keep",
            ["OTEL_BSP_SCHEDULE_DELAY"] = "200",
            ["OTEL_METRIC_EXPORT_INTERVAL"] = "500",
            [$"OutboxRelay:TokenProviders:{TokenProviderName}:Kind"] = TestOtlpTokenProvider.KindName,
            ["Logging:LogLevel:Default"] = "Information",
        };
        foreach (var (key, value) in rootSettings ?? new Dictionary<string, string?>())
        {
            settings[key] = value;
        }

        var root = setup.Relay()
            .WithRootSettings(settings)
            .WithServices(s =>
            {
                s.AddSingleton<ITokenProviderFactory>(tokens);
                s.AddSingleton<ILoggerProvider>(logs);
            });
        WebApplicationFactory<Program> factory = root;
        if (authorize)
        {
            // AddRelayTelemetry reads the reference before Build. Factory settings arrive at Build, host settings arrive as args.
            factory = root.WithWebHostBuilder(b => b.UseSetting(OtlpAuthorizationValidator.ReferenceKey, TokenProviderName));
        }

        var client = factory.CreateClient();
        return new OtlpTestRelay(receiver, tokens, logs, setup, root, factory, client);
    }

    public async Task GenerateTrafficAsync(TimeSpan duration)
    {
        var elapsed = Stopwatch.StartNew();
        while (elapsed.Elapsed < duration)
        {
            await ProbeAsync();
            await Task.Delay(100, Ct);
        }
    }

    public Task<bool> EventuallyAsync(Func<bool> condition, TimeSpan? timeout = null) =>
        EventuallyAsync(() => Task.FromResult(condition()), timeout);

    public async Task<bool> EventuallyAsync(Func<Task<bool>> condition, TimeSpan? timeout = null)
    {
        var elapsed = Stopwatch.StartNew();
        while (!await condition())
        {
            if (elapsed.Elapsed >= (timeout ?? Timeout))
            {
                return false;
            }

            await ProbeAsync();
            await Task.Delay(50, Ct);
        }

        return true;
    }

    public Task<bool> BothSignalsAsync(Func<OtlpRequest, bool> match, long after = 0) =>
        EventuallyAsync(() =>
        {
            var requests = Receiver.Requests.Where(r => r.Sequence > after && match(r)).ToList();
            return requests.Any(r => r.Signal == OtlpRequestSignal.Traces) && requests.Any(r => r.Signal == OtlpRequestSignal.Metrics);
        });

    public string Describe() =>
        $"provider calls {Tokens.Calls}, requests [{string.Join(", ", Receiver.Requests.Select(r => $"{r.Signal} {r.Protocol} auth={r.Authorization.Count}"))}]";

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await Factory.DisposeAsync();
        await root.DisposeAsync();
        await Receiver.DisposeAsync();
    }

    private async Task ProbeAsync() => (await Client.GetAsync(ProbePath, Ct)).Dispose();
}
