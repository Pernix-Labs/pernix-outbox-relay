using System.Net;

namespace Pernix.OutboxRelay.Host.Telemetry;

// Text only, no DNS. Same loopback rule as ADR 0018 D3: localhost, 127.0.0.0/8, ::1. IPv4-mapped IPv6 is refused.
internal static class OtlpEndpointRule
{
    public static bool IsLoopback(Uri endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        var host = endpoint.IdnHost;
        if (string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        return IPAddress.TryParse(host, out var address) && !address.IsIPv4MappedToIPv6 && IPAddress.IsLoopback(address);
    }
}
