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

    [Theory]
    [InlineData("http://localhost:4318", false)]
    [InlineData("http://127.0.0.1:4317", false)]
    [InlineData("https://telemetry.googleapis.com", true)]
    public void Transport_skips_proxy_for_http_endpoint_and_never_redirects(string endpoint, bool useProxy)
    {
        using var transport = OtlpAuthorizedHttpClientFactory.Transport(new Uri(endpoint));

        Assert.Equal(useProxy, transport.UseProxy);
        Assert.False(transport.AllowAutoRedirect);
    }

    [Theory]
    [InlineData("http://localhost:4318", false)]
    [InlineData("https://telemetry.googleapis.com", true)]
    public void Factory_handler_uses_transport_for_exporter_endpoint(string endpoint, bool useProxy)
    {
        var factory = new OtlpAuthorizedHttpClientFactory(Header(new FixedProvider()));

        using var handler = factory.Handler(new OtlpExporterOptions { Endpoint = new Uri(endpoint) });

        var transport = Assert.IsType<SocketsHttpHandler>(handler.InnerHandler);
        Assert.Equal(useProxy, transport.UseProxy);
        Assert.False(transport.AllowAutoRedirect);
    }

    [Fact]
    public async Task Insecure_request_after_approved_request_is_refused_by_same_handler()
    {
        var provider = new CountingProvider();
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(provider), inner));
        using var approved = Request("https://telemetry.googleapis.com/v1/traces");
        using var insecure = Request("http://example.com/v1/traces");

        using var response = await invoker.SendAsync(approved, TestContext.Current.CancellationToken);
        Assert.Equal(1, inner.Calls);
        Assert.Equal(1, provider.Calls);

        await Assert.ThrowsAsync<OtlpAuthorizationException>(() => invoker.SendAsync(insecure, TestContext.Current.CancellationToken));

        Assert.Equal(1, inner.Calls);
        Assert.Equal(1, provider.Calls);
        Assert.False(insecure.Headers.Contains("Authorization"));
    }

    [Theory]
    [InlineData("http://example.com/v1/traces")]
    [InlineData("http://10.0.0.5:4318/v1/traces")]
    [InlineData("http://[::ffff:127.0.0.1]:4318/v1/traces")]
    [InlineData("ftp://localhost/v1/traces")]
    public async Task Insecure_request_uri_is_refused_without_header_token_or_inner(string uri)
    {
        var provider = new CountingProvider();
        var inner = new RecordingHandler();
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(Header(provider), inner));
        using var syncRequest = Request(uri);
        using var asyncRequest = Request(uri);

        var sync = Assert.Throws<OtlpAuthorizationException>(() => invoker.Send(syncRequest, CancellationToken.None));
        var async = await Assert.ThrowsAsync<OtlpAuthorizationException>(() => invoker.SendAsync(asyncRequest, TestContext.Current.CancellationToken));

        Assert.Equal("token provider 'telemetry' failed (endpoint is not https or loopback)", sync.Message);
        Assert.Equal(sync.Message, async.Message);
        Assert.Equal(0, inner.Calls);
        Assert.Equal(0, provider.Calls);
        Assert.False(syncRequest.Headers.Contains("Authorization"));
        Assert.False(asyncRequest.Headers.Contains("Authorization"));
    }

    [Theory]
    [InlineData("https://telemetry.googleapis.com/v1/traces")]
    [InlineData("http://localhost:4318/v1/traces")]
    [InlineData("http://127.0.0.1:4317/")]
    [InlineData("http://[::1]:4318/v1/metrics")]
    public void Allowed_request_uri_check_does_not_allocate(string value)
    {
        using var handler = new OtlpAuthorizationHandler(Header(new FixedProvider()), new RecordingHandler());
        using var request = Request(value);
        Assert.True(OtlpAuthorizationHandler.IsSecure(request.RequestUri));
        handler.EnsureSecure(request);

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            handler.EnsureSecure(request);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.Equal(0, allocated);
    }

    [Fact]
    public async Task Sync_cancelled_wait_leaves_no_unobserved_header_fault()
    {
        var unobserved = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, e) =>
        {
            if (e.Exception.InnerExceptions.Any(x => x is OtlpAuthorizationException { TokenProvider: UnobservedProbe }))
            {
                Interlocked.Increment(ref unobserved);
            }
        };

        TaskScheduler.UnobservedTaskException += handler;
        try
        {
            for (var i = 0; i < 200; i++)
            {
                SendAndCancel();
            }

            for (var i = 0; i < 3; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }

            await Task.Yield();
            Assert.Equal(0, Volatile.Read(ref unobserved));
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= handler;
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void SendAndCancel()
    {
        var header = new OtlpBearerHeader(UnobservedProbe, () => new FaultOnCancelProvider(), new TelemetryCapturingLogger());
        using var invoker = new HttpMessageInvoker(new OtlpAuthorizationHandler(header, new RecordingHandler()));
        using var cts = new CancellationTokenSource();
        using var request = Request();
        var send = new Thread(() => Record.Exception(() => invoker.Send(request, cts.Token))) { IsBackground = true };
        send.Start();
        Thread.Sleep(1);
        cts.Cancel();
        Assert.True(send.Join(TimeSpan.FromSeconds(5)));
    }

    private const string UnobservedProbe = "unobserved-probe";

    private static OtlpBearerHeader Header(ITokenProvider provider) => new("telemetry", () => provider, new TelemetryCapturingLogger());

    private static HttpRequestMessage Request(string uri = "http://127.0.0.1:4318/v1/traces")
    {
        var request = new HttpRequestMessage(HttpMethod.Post, uri);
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

    private sealed class CountingProvider : ITokenProvider
    {
        public int Calls { get; private set; }

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            Calls++;
            return new(new AccessToken(Value, DateTimeOffset.UtcNow.AddHours(1), null));
        }
    }

    private sealed class FaultOnCancelProvider : ITokenProvider
    {
        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken)
        {
            var source = new TaskCompletionSource<AccessToken>();
            cancellationToken.Register(() => source.TrySetException(new InvalidOperationException("fetch failed")));
            return new(source.Task);
        }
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
