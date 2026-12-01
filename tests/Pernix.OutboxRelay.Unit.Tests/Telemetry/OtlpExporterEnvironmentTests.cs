using Pernix.OutboxRelay.Host.Telemetry;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Telemetry;

public sealed class OtlpExporterEnvironmentTests
{
    private const string SentinelValue = "sentinel-header-value-5b1e";

    private static IConfiguration Root(Dictionary<string, string?> settings) =>
        new ConfigurationBuilder().AddInMemoryCollection(settings).Build();

    [Theory]
    [InlineData("Traces")]
    [InlineData("Metrics")]
    public void No_environment_resolves_grpc_defaults(string signalName)
    {
        var signal = Enum.Parse<OtlpSignal>(signalName);
        var settings = OtlpExporterEnvironment.Resolve(Root([]), signal);

        Assert.Equal(signal, settings.Signal);
        Assert.Equal("default", settings.ProtocolSource);
        Assert.Equal("grpc", settings.Protocol);
        Assert.Equal("default", settings.EndpointSource);
        Assert.Equal("http://localhost:4317", settings.Endpoint);
        Assert.Empty(settings.HeaderNames);
    }

    [Fact]
    public void Http_protobuf_default_endpoint_is_4318()
    {
        var settings = OtlpExporterEnvironment.Resolve(Root(new() { ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "http/protobuf" }), OtlpSignal.Traces);

        Assert.Equal("OTEL_EXPORTER_OTLP_PROTOCOL", settings.ProtocolSource);
        Assert.Equal("http/protobuf", settings.Protocol);
        Assert.Equal("default", settings.EndpointSource);
        Assert.Equal("http://localhost:4318", settings.Endpoint);
    }

    [Theory]
    [InlineData("Traces", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/protobuf", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://traces.example")]
    [InlineData("Metrics", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "https://metrics.example")]
    public void Signal_variables_win_over_generic(string signalName, string protocolSource, string protocol, string endpointSource, string endpoint)
    {
        var root = Root(new()
        {
            ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "grpc",
            ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "https://generic.example",
            ["OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"] = "http/protobuf",
            ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = "https://traces.example",
            ["OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"] = "grpc",
            ["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] = "https://metrics.example",
        });

        var settings = OtlpExporterEnvironment.Resolve(root, Enum.Parse<OtlpSignal>(signalName));

        Assert.Equal(protocolSource, settings.ProtocolSource);
        Assert.Equal(protocol, settings.Protocol);
        Assert.Equal(endpointSource, settings.EndpointSource);
        Assert.Equal(endpoint, settings.Endpoint);
    }

    [Theory]
    [InlineData("Traces")]
    [InlineData("Metrics")]
    public void Generic_variables_win_over_default(string signalName)
    {
        var root = Root(new()
        {
            ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "http/protobuf",
            ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "https://generic.example",
        });

        var settings = OtlpExporterEnvironment.Resolve(root, Enum.Parse<OtlpSignal>(signalName));

        Assert.Equal("OTEL_EXPORTER_OTLP_PROTOCOL", settings.ProtocolSource);
        Assert.Equal("http/protobuf", settings.Protocol);
        Assert.Equal("OTEL_EXPORTER_OTLP_ENDPOINT", settings.EndpointSource);
        Assert.Equal("https://generic.example", settings.Endpoint);
    }

    [Fact]
    public void Signal_protocol_picks_the_default_endpoint_for_that_signal_only()
    {
        var root = Root(new() { ["OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"] = "http/protobuf" });

        Assert.Equal("http://localhost:4317", OtlpExporterEnvironment.Resolve(root, OtlpSignal.Traces).Endpoint);
        Assert.Equal("http://localhost:4318", OtlpExporterEnvironment.Resolve(root, OtlpSignal.Metrics).Endpoint);
    }

    [Fact]
    public void Empty_variable_counts_as_unset()
    {
        var root = Root(new()
        {
            ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = "",
            ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "https://generic.example",
        });

        var settings = OtlpExporterEnvironment.Resolve(root, OtlpSignal.Traces);

        Assert.Equal("OTEL_EXPORTER_OTLP_ENDPOINT", settings.EndpointSource);
    }

    [Fact]
    public void Header_names_come_from_generic_and_signal_variables_without_values()
    {
        var root = Root(new()
        {
            ["OTEL_EXPORTER_OTLP_HEADERS"] = $" x-goog-user-project = {SentinelValue},Authorization=Bearer {SentinelValue}",
            ["OTEL_EXPORTER_OTLP_TRACES_HEADERS"] = $"x-trace={SentinelValue},,flag",
            ["OTEL_EXPORTER_OTLP_METRICS_HEADERS"] = $"x-metric={SentinelValue}",
        });

        var settings = OtlpExporterEnvironment.Resolve(root, OtlpSignal.Traces);

        Assert.Equal(
            [
                ("OTEL_EXPORTER_OTLP_HEADERS", "x-goog-user-project"),
                ("OTEL_EXPORTER_OTLP_HEADERS", "Authorization"),
                ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "x-trace"),
                ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "flag"),
            ],
            settings.HeaderNames);
        Assert.DoesNotContain(SentinelValue, settings.ToString(), StringComparison.Ordinal);
        Assert.All(settings.HeaderNames, h => Assert.DoesNotContain(SentinelValue, h.Name, StringComparison.Ordinal));
    }

    [Fact]
    public void Metrics_header_names_exclude_traces_variable()
    {
        var root = Root(new()
        {
            ["OTEL_EXPORTER_OTLP_TRACES_HEADERS"] = "x-trace=1",
            ["OTEL_EXPORTER_OTLP_METRICS_HEADERS"] = "x-metric=1",
        });

        var settings = OtlpExporterEnvironment.Resolve(root, OtlpSignal.Metrics);

        Assert.Equal([("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "x-metric")], settings.HeaderNames);
    }
}
