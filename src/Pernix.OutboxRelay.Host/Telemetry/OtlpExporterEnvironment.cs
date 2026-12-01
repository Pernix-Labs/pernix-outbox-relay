using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Host.Telemetry;

internal enum OtlpSignal
{
    Traces,
    Metrics,
}

internal readonly record struct OtlpExporterSettings(
    OtlpSignal Signal,
    string ProtocolSource,
    string Protocol,
    string EndpointSource,
    string? Endpoint,
    IReadOnlyList<(string Variable, string Name)> HeaderNames);

// AddOtlpExporter() reads endpoint and protocol from generic variables only (SDK 1.20.1). Header values are never read.
internal static class OtlpExporterEnvironment
{
    public const string DefaultSource = "default";
    public const string Grpc = "grpc";
    public const string HttpProtobuf = "http/protobuf";
    private const string Prefix = "OTEL_EXPORTER_OTLP_";

    public static OtlpExporterSettings Resolve(IConfiguration root, OtlpSignal signal)
    {
        ArgumentNullException.ThrowIfNull(root);

        var signalPrefix = Prefix + (signal == OtlpSignal.Traces ? "TRACES_" : "METRICS_");

        var (protocolSource, protocol) = Read(root, Prefix + "PROTOCOL") ?? (DefaultSource, Grpc);
        var (endpointSource, endpoint) = Read(root, Prefix + "ENDPOINT")
            ?? (DefaultSource, string.Equals(protocol, HttpProtobuf, StringComparison.OrdinalIgnoreCase) ? "http://localhost:4318" : "http://localhost:4317");

        var headerNames = new List<(string Variable, string Name)>();
        AddHeaderNames(root, Prefix + "HEADERS", headerNames);
        AddHeaderNames(root, signalPrefix + "HEADERS", headerNames);

        return new OtlpExporterSettings(signal, protocolSource, protocol, endpointSource, endpoint, headerNames);
    }

    private static (string Source, string Value)? Read(IConfiguration root, string variable)
    {
        var value = root[variable];
        return string.IsNullOrWhiteSpace(value) ? null : (variable, value.Trim());
    }

    private static void AddHeaderNames(IConfiguration root, string variable, List<(string Variable, string Name)> names)
    {
        var value = root[variable];
        if (string.IsNullOrEmpty(value))
        {
            return;
        }

        foreach (var item in value.Split(','))
        {
            var separator = item.IndexOf('=', StringComparison.Ordinal);
            var name = (separator < 0 ? item : item[..separator]).Trim();
            if (name.Length > 0)
            {
                names.Add((variable, name));
            }
        }
    }
}
