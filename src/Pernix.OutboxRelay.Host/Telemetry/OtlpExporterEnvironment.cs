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

// Same precedence as the SDK. Header values are never read into the result.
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

        var (protocolSource, protocol) = First(root, signalPrefix + "PROTOCOL", Prefix + "PROTOCOL") ?? (DefaultSource, Grpc);
        var (endpointSource, endpoint) = First(root, signalPrefix + "ENDPOINT", Prefix + "ENDPOINT")
            ?? (DefaultSource, string.Equals(protocol, HttpProtobuf, StringComparison.OrdinalIgnoreCase) ? "http://localhost:4318" : "http://localhost:4317");

        var headerNames = new List<(string Variable, string Name)>();
        AddHeaderNames(root, Prefix + "HEADERS", headerNames);
        AddHeaderNames(root, signalPrefix + "HEADERS", headerNames);

        return new OtlpExporterSettings(signal, protocolSource, protocol, endpointSource, endpoint, headerNames);
    }

    private static (string Source, string Value)? First(IConfiguration root, string signalVariable, string genericVariable)
    {
        foreach (var variable in (ReadOnlySpan<string>)[signalVariable, genericVariable])
        {
            var value = root[variable];
            if (!string.IsNullOrWhiteSpace(value))
            {
                return (variable, value.Trim());
            }
        }

        return null;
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
