using System.Diagnostics;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Host.Telemetry;
using Microsoft.Extensions.Configuration;
using OpenTelemetry.Exporter;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Telemetry;

public sealed class OtlpAuthorizationHandlerTests
{
    private const string Value = "handler-token-6a2f";

    [Fact]
    public void Sync_send_adds_one_authorization_and_keeps_existing_headers()
    {
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(new FixedProvider()), inner));

        using var response = invoker.Send(Request(), CancellationToken.None);

        AssertForwarded(inner);
    }

    [Fact]
    public async Task Async_send_adds_one_authorization_and_keeps_existing_headers()
    {
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(new FixedProvider()), inner));

        using var response = await invoker.SendAsync(Request(), TestContext.Current.CancellationToken);

        AssertForwarded(inner);
    }

    [Fact]
    public async Task Sync_send_waits_for_pending_token()
    {
        var provider = new DelayedProvider();
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(provider), inner));

        var send = Task.Factory.StartNew(() => invoker.Send(Request(), CancellationToken.None), TaskCreationOptions.LongRunning);
        await Task.Delay(50, TestContext.Current.CancellationToken);
        provider.Source.SetResult(new AccessToken(Value, DateTimeOffset.UtcNow.AddHours(1), null));
        using var response = await send.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        AssertForwarded(inner);
    }

    [Fact]
    public void Sync_failing_header_does_not_call_inner()
    {
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(new FailingProvider()), inner));

        Assert.Throws<OtlpAuthorizationException>(() => invoker.Send(Request(), CancellationToken.None));
        Assert.Equal(0, inner.Calls);
    }

    [Fact]
    public async Task Async_failing_header_does_not_call_inner()
    {
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(new FailingProvider()), inner));

        await Assert.ThrowsAsync<OtlpAuthorizationException>(() => invoker.SendAsync(Request(), TestContext.Current.CancellationToken));
        Assert.Equal(0, inner.Calls);
    }

    [Fact]
    public void Factory_sets_timeout_from_exporter_options()
    {
        var factory = new OtlpAuthorizedHttpClientFactory(Header(new FixedProvider()));

        using var client = factory.Create(new OtlpExporterOptions { TimeoutMilliseconds = 1234 });

        Assert.Equal(TimeSpan.FromMilliseconds(1234), client.Timeout);
    }

    private static OtlpBearerHeader Header(ITokenProvider provider) => new("telemetry", () => provider, new TelemetryCapturingLogger());

    private static HttpRequestMessage Request()
    {
        var request = new HttpRequestMessage(HttpMethod.Post, "http://127.0.0.1:4318/v1/traces");
        request.Headers.TryAddWithoutValidation("x-test", "kept");
        return request;
    }

    private static void AssertForwarded(RecordingHandler inner)
    {
        Assert.Equal(1, inner.Calls);
        Assert.Equal([$"Bearer {Value}"], inner.Authorization);
        Assert.Equal(["kept"], inner.Custom);
    }

    private sealed class RecordingHandler : HttpMessageHandler
    {
        public int Calls { get; private set; }

        public string[] Authorization { get; private set; } = [];

        public string[] Custom { get; private set; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Calls++;
            Authorization = request.Headers.TryGetValues("Authorization", out var a) ? [.. a] : [];
            Custom = request.Headers.TryGetValues("x-test", out var c) ? [.. c] : [];
            return new HttpResponseMessage(System.Net.HttpStatusCode.OK);
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }

    private sealed class FixedProvider : ITokenProvider
    {
        private readonly AccessToken token = new(Value, DateTimeOffset.UtcNow.AddHours(1), null);

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) => new(token);
    }

    private sealed class DelayedProvider : ITokenProvider
    {
        public TaskCompletionSource<AccessToken> Source { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) => new(Source.Task.WaitAsync(cancellationToken));
    }

    private sealed class FailingProvider : ITokenProvider
    {
        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            ValueTask.FromException<AccessToken>(new InvalidOperationException("fetch failed"));
    }
}

[CollectionDefinition(nameof(OtlpHangingProviderTests), DisableParallelization = true)]
public sealed class OtlpHangingProviderCollection;

[Collection(nameof(OtlpHangingProviderTests))]
public sealed class OtlpHangingProviderTests
{
    private const int TimeoutMilliseconds = 500;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(2);

    [Fact]
    public void Sync_send_with_hanging_provider_fails_within_timeout()
    {
        using var section = HangingSection();
        using var client = Client(section);

        var (elapsed, error) = SendSync(client);

        AssertBoundedFailure(elapsed, error);
    }

    [Fact]
    public async Task Async_send_with_hanging_provider_fails_within_timeout()
    {
        using var section = HangingSection();
        using var client = Client(section);

        var watch = Stopwatch.StartNew();
        var error = await Record.ExceptionAsync(() => client.SendAsync(Request(), TestContext.Current.CancellationToken));

        AssertBoundedFailure(watch.Elapsed, error);
    }

    [Fact]
    public void Concurrent_sync_sends_do_not_block_thread_pool()
    {
        using var section = HangingSection();
        using var client = Client(section);
        ThreadPool.GetMinThreads(out var minWorkers, out _);
        var baseline = ThreadPool.ThreadCount;
        var count = minWorkers + 4;
        var results = new (TimeSpan Elapsed, Exception? Error)[count];

        var threads = Enumerable.Range(0, count)
            .Select(i => new Thread(() => results[i] = SendSync(client)) { IsBackground = true })
            .ToArray();
        foreach (var thread in threads)
        {
            thread.Start();
        }

        foreach (var thread in threads)
        {
            Assert.True(thread.Join(Bound + Bound), "a sync send did not return");
        }

        Assert.All(results, r => AssertBoundedFailure(r.Elapsed, r.Error));

        var slack = Math.Max(4, Environment.ProcessorCount / 2);
        var settle = Stopwatch.StartNew();
        while (ThreadPool.ThreadCount > baseline + slack && settle.Elapsed < Bound)
        {
            Thread.Sleep(20);
        }

        Assert.True(ThreadPool.ThreadCount <= baseline + slack, $"thread pool grew from {baseline} to {ThreadPool.ThreadCount}");

        using var ran = new ManualResetEventSlim();
        ThreadPool.UnsafeQueueUserWorkItem(static e => e.Set(), ran, preferLocal: false);
        Assert.True(ran.Wait(TimeSpan.FromMilliseconds(100), TestContext.Current.CancellationToken), "queued thread-pool work item did not run within 100 ms");
    }

    private static (TimeSpan Elapsed, Exception? Error) SendSync(HttpClient client)
    {
        var watch = Stopwatch.StartNew();
        var error = Record.Exception(() => client.Send(Request(), TestContext.Current.CancellationToken));
        return (watch.Elapsed, error);
    }

    private static void AssertBoundedFailure(TimeSpan elapsed, Exception? error)
    {
        Assert.NotNull(error);
        Assert.True(error is OtlpAuthorizationException or TaskCanceledException, $"unexpected {error.GetType().Name}");
        Assert.True(elapsed <= Bound, $"send took {elapsed.TotalMilliseconds} ms");
    }

    private static HttpClient Client(TokenProviderSection section) =>
        new OtlpAuthorizedHttpClientFactory(new OtlpBearerHeader("telemetry", () => section.Get("telemetry"), new TelemetryCapturingLogger()))
            .Create(new OtlpExporterOptions { TimeoutMilliseconds = TimeoutMilliseconds });

    private static HttpRequestMessage Request() => new(HttpMethod.Post, "http://127.0.0.1:9/v1/traces");

    private static TokenProviderSection HangingSection()
    {
        var root = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["OutboxRelay:TokenProviders:telemetry:Kind"] = "Hanging" })
            .Build();
        return new TokenProviderSection(new RelayConfiguration(root.GetSection(RelayConfiguration.SectionName)), [new HangingFactory()], TimeProvider.System);
    }

    private sealed class HangingFactory : ITokenProviderFactory
    {
        public string Kind => "Hanging";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => new HangingProvider();
    }

    private sealed class HangingProvider : ITokenProvider
    {
        private readonly TaskCompletionSource<AccessToken> never = new();

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) => new(never.Task);
    }
}
