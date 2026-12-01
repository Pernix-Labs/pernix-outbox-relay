using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Integration.Tests.Telemetry;

internal enum OtlpRequestSignal
{
    Other,
    Traces,
    Metrics,
    Logs,
}

internal sealed record OtlpRequest(
    long Sequence,
    long Timestamp,
    string Method,
    string Path,
    string Protocol,
    string? ContentType,
    IReadOnlyList<KeyValuePair<string, string>> Headers)
{
    public OtlpRequestSignal Signal => FakeOtlpReceiver.SignalOf(Path);

    public IReadOnlyList<string> Values(string name) =>
        [.. Headers.Where(h => string.Equals(h.Key, name, StringComparison.OrdinalIgnoreCase)).Select(h => h.Value)];

    public IReadOnlyList<string> Authorization => Values("Authorization");
}

// OTLP receiver on 127.0.0.1: one HTTP/1.1 listener (http/protobuf) and one h2c listener (grpc, prior knowledge).
internal sealed class FakeOtlpReceiver : IAsyncDisposable
{
    public const string TracesHttpPath = "/v1/traces";
    public const string MetricsHttpPath = "/v1/metrics";
    public const string LogsHttpPath = "/v1/logs";
    public const string TracesGrpcPath = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";
    public const string MetricsGrpcPath = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";
    public const string LogsGrpcPath = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

    private static readonly byte[] EmptyGrpcMessage = new byte[5];

    private readonly WebApplication app;
    private readonly ConcurrentQueue<OtlpRequest> requests = new();
    private long sequence;

    private FakeOtlpReceiver(WebApplication app, Uri httpEndpoint, Uri grpcEndpoint)
    {
        this.app = app;
        HttpEndpoint = httpEndpoint;
        GrpcEndpoint = grpcEndpoint;
    }

    public Uri HttpEndpoint { get; }

    public Uri GrpcEndpoint { get; }

    public IReadOnlyList<OtlpRequest> Requests => [.. requests.OrderBy(r => r.Sequence)];

    public long Count => Interlocked.Read(ref sequence);

    public string EndpointFor(string protocol) => (protocol switch
    {
        "grpc" => GrpcEndpoint,
        "http/protobuf" => HttpEndpoint,
        _ => throw new ArgumentOutOfRangeException(nameof(protocol), protocol, "unknown OTLP protocol"),
    }).GetLeftPart(UriPartial.Authority);

    public static OtlpRequestSignal SignalOf(string path) => path switch
    {
        TracesHttpPath or TracesGrpcPath => OtlpRequestSignal.Traces,
        MetricsHttpPath or MetricsGrpcPath => OtlpRequestSignal.Metrics,
        _ when path.Contains("logs", StringComparison.OrdinalIgnoreCase) => OtlpRequestSignal.Logs,
        _ => OtlpRequestSignal.Other,
    };

    public static async Task<FakeOtlpReceiver> StartAsync()
    {
        FakeOtlpReceiver? receiver = null;
        ListenOptions? http = null;
        ListenOptions? grpc = null;
        var builder = WebApplication.CreateSlimBuilder();
        // The output folder holds the relay image's appsettings.json, whose Kestrel endpoint would bind here too.
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http1;
                http = listen;
            });
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
                grpc = listen;
            });
        });

        var app = builder.Build();
        app.Run(context => receiver!.HandleAsync(context));
        await app.StartAsync();

        receiver = new FakeOtlpReceiver(app, Bound(http), Bound(grpc));
        return receiver;
    }

    public async ValueTask DisposeAsync()
    {
        await app.StopAsync();
        await app.DisposeAsync();
    }

    private static Uri Bound(ListenOptions? listen)
    {
        var port = listen?.IPEndPoint?.Port ?? 0;
        if (port == 0)
        {
            throw new InvalidOperationException("Fake OTLP receiver listener has no bound port.");
        }

        return new Uri($"http://127.0.0.1:{port}");
    }

    private async Task HandleAsync(HttpContext context)
    {
        using var body = new MemoryStream();
        await context.Request.Body.CopyToAsync(body, context.RequestAborted);

        requests.Enqueue(new OtlpRequest(
            Interlocked.Increment(ref sequence),
            Stopwatch.GetTimestamp(),
            context.Request.Method,
            context.Request.Path.Value ?? string.Empty,
            context.Request.Protocol,
            context.Request.ContentType,
            [.. context.Request.Headers.SelectMany(h => h.Value.Select(v => KeyValuePair.Create(h.Key, v ?? string.Empty)))]));

        context.Response.StatusCode = StatusCodes.Status200OK;
        if (context.Request.ContentType?.StartsWith("application/grpc", StringComparison.Ordinal) == true)
        {
            context.Response.ContentType = "application/grpc";
            await context.Response.Body.WriteAsync(EmptyGrpcMessage, context.RequestAborted);
            context.Response.AppendTrailer("grpc-status", "0");
            return;
        }

        context.Response.ContentType = "application/x-protobuf";
        context.Response.ContentLength = 0;
    }
}
