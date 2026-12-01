using OpenTelemetry.Exporter;

namespace Pernix.OutboxRelay.Host.Telemetry;

internal sealed class OtlpAuthorizedHttpClientFactory(OtlpBearerHeader header)
{
    private readonly OtlpBearerHeader header = header ?? throw new ArgumentNullException(nameof(header));

    // HttpClient.Timeout bounds token wait + send. The exporter passes no deadline of its own.
    public HttpClient Create(OtlpExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new HttpClient(new OtlpAuthorizationHandler(header, new SocketsHttpHandler { AllowAutoRedirect = false }))
        {
            Timeout = TimeSpan.FromMilliseconds(options.TimeoutMilliseconds),
        };
    }
}
