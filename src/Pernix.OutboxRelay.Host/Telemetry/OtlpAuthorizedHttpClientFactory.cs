using OpenTelemetry.Exporter;

namespace Pernix.OutboxRelay.Host.Telemetry;

internal sealed class OtlpAuthorizedHttpClientFactory(OtlpBearerHeader header)
{
    private readonly OtlpBearerHeader header = header ?? throw new ArgumentNullException(nameof(header));

    // HttpClient.Timeout bounds token wait + send. The exporter passes no deadline of its own.
    public HttpClient Create(OtlpExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new HttpClient(Handler(options))
        {
            Timeout = TimeSpan.FromMilliseconds(options.TimeoutMilliseconds),
        };
    }

    internal OtlpAuthorizationHandler Handler(OtlpExporterOptions options) => new(header, Transport(options.Endpoint));

    // The environment proxy (HTTP_PROXY) does not bypass loopback, so an http endpoint (loopback by validation) never
    // uses a proxy: the bearer would reach it in cleartext. An https endpoint keeps the default proxy behaviour.
    internal static SocketsHttpHandler Transport(Uri endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return new SocketsHttpHandler { AllowAutoRedirect = false, UseProxy = endpoint.Scheme != Uri.UriSchemeHttp };
    }
}
