using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;

namespace Pernix.OutboxRelay.Host.Telemetry;

// Failure texts never carry a header value or URL parts beyond scheme and host.
internal sealed class OtlpAuthorizationValidator(IConfiguration root, TokenProviderSection tokenProviders) : IRelaySectionValidator
{
    public const string ReferenceKey = "OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider";
    private const string SectionKey = "Telemetry";
    private const string ReferencePath = "Telemetry.Otlp.AuthorizationTokenProvider";

    private readonly IConfiguration root = root ?? throw new ArgumentNullException(nameof(root));
    private readonly TokenProviderSection tokenProviders = tokenProviders ?? throw new ArgumentNullException(nameof(tokenProviders));

    public IReadOnlyList<string> Validate(IConfiguration section)
    {
        ArgumentNullException.ThrowIfNull(section);

        var failures = new List<string>();
        var options = RelayOptionsBinder.BindSection<OtlpTelemetryOptions>(section.GetSection(SectionKey), SectionKey, failures);

        var name = options.Otlp?.AuthorizationTokenProvider;
        if (name is null)
        {
            return Distinct(failures);
        }

        if (string.IsNullOrWhiteSpace(name))
        {
            failures.Add($"{ReferencePath}: must not be empty");
            return Distinct(failures);
        }

        name = name.Trim();
        if (!tokenProviders.Contains(name))
        {
            failures.Add($"{ReferencePath}: token provider '{name}' is not defined in TokenProviders");
        }

        foreach (var signal in (ReadOnlySpan<OtlpSignal>)[OtlpSignal.Traces, OtlpSignal.Metrics])
        {
            CheckExporter(OtlpExporterEnvironment.Resolve(root, signal), failures);
        }

        return Distinct(failures);
    }

    private static void CheckExporter(OtlpExporterSettings settings, List<string> failures)
    {
        foreach (var (variable, header) in settings.HeaderNames)
        {
            if (string.Equals(header, "Authorization", StringComparison.OrdinalIgnoreCase))
            {
                failures.Add($"{ReferencePath}: {variable} must not set header 'Authorization'");
            }
        }

        if (!Uri.TryCreate(settings.Endpoint, UriKind.Absolute, out var endpoint))
        {
            failures.Add($"{ReferencePath}: {settings.EndpointSource} must be an absolute URI");
            return;
        }

        var secure = endpoint.Scheme == Uri.UriSchemeHttps
            || (endpoint.Scheme == Uri.UriSchemeHttp && OtlpEndpointRule.IsLoopback(endpoint));
        if (!secure)
        {
            failures.Add($"{ReferencePath}: {settings.EndpointSource} must use https, or http to a loopback host (host '{endpoint.Host}')");
        }
    }

    private static List<string> Distinct(List<string> failures) => failures.Distinct(StringComparer.Ordinal).ToList();
}
