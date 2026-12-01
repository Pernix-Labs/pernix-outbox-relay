using Pernix.OutboxRelay.Host.Configuration;
using Pernix.OutboxRelay.Host.Telemetry;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Xunit;

namespace Pernix.OutboxRelay.Integration.Tests.Telemetry;

public sealed class OtlpExporterEnvironmentParityTests
{
    public static TheoryData<string, Dictionary<string, string?>> Matrix => new()
    {
        { "no environment", [] },
        { "http/protobuf default endpoint", new() { ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "http/protobuf" } },
        {
            "signal variables never affect endpoint or protocol",
            new()
            {
                ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "grpc",
                ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "https://generic.example",
                ["OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"] = "http/protobuf",
                ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = "https://traces.example",
                ["OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"] = "grpc",
                ["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] = "https://metrics.example",
            }
        },
        {
            "generic variables win over default",
            new()
            {
                ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "http/protobuf",
                ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "https://generic.example",
            }
        },
        { "signal protocol is ignored", new() { ["OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"] = "http/protobuf" } },
        {
            "empty variable counts as unset",
            new()
            {
                ["OTEL_EXPORTER_OTLP_PROTOCOL"] = " ",
                ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "",
            }
        },
    };

    [Theory]
    [MemberData(nameof(Matrix))]
    public async Task Sdk_resolves_the_endpoint_and_protocol_the_validator_checks(string name, Dictionary<string, string?> environment)
    {
        var (traces, metrics) = await SdkResolvedAsync(environment);
        var root = new ConfigurationBuilder().AddInMemoryCollection(environment).Build();

        AssertParity(name, OtlpExporterEnvironment.Resolve(root, OtlpSignal.Traces), traces);
        AssertParity(name, OtlpExporterEnvironment.Resolve(root, OtlpSignal.Metrics), metrics);
    }

    private static void AssertParity(string name, OtlpExporterSettings expected, Resolved actual)
    {
        Assert.True(
            expected.Protocol == actual.Protocol && new Uri(expected.Endpoint!) == actual.Endpoint,
            $"{name}, {expected.Signal}: C1 resolves {expected.Protocol} {expected.Endpoint} ({expected.ProtocolSource}, {expected.EndpointSource}), SDK uses {actual.Protocol} {actual.Endpoint}");
    }

    private static async Task<(Resolved Traces, Resolved Metrics)> SdkResolvedAsync(Dictionary<string, string?> environment)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(environment);
        builder.AddRelayTelemetry(new RelayIdentity("outbox-relay", "outbox-relay", "0.0.0", "unknown", "Testing"));

        var captured = new List<Resolved>();
        builder.Services.PostConfigure<OtlpExporterOptions>(o => o.HttpClientFactory = () =>
        {
            lock (captured)
            {
                captured.Add(new Resolved(ProtocolName(o.Protocol), o.Endpoint));
            }

            return new HttpClient(new RefusingHandler());
        });

        await using var app = builder.Build();
        _ = app.Services.GetRequiredService<TracerProvider>();
        var traces = Assert.Single(captured);
        _ = app.Services.GetRequiredService<MeterProvider>();
        Assert.Equal(2, captured.Count);
        return (traces, captured[1]);
    }

    private static string ProtocolName(OtlpExportProtocol protocol) => protocol switch
    {
        OtlpExportProtocol.Grpc => OtlpExporterEnvironment.Grpc,
        OtlpExportProtocol.HttpProtobuf => OtlpExporterEnvironment.HttpProtobuf,
        _ => protocol.ToString(),
    };

    private sealed record Resolved(string Protocol, Uri Endpoint);

    private sealed class RefusingHandler : HttpMessageHandler
    {
        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken) =>
            throw new HttpRequestException("refused");

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromException<HttpResponseMessage>(new HttpRequestException("refused"));
    }
}
