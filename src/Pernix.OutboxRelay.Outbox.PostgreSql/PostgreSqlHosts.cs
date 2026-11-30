using System.Net;

namespace Pernix.OutboxRelay.Outbox.PostgreSql;

// Classifies the configured Host text only. No DNS.
internal static class PostgreSqlHosts
{
    public static bool AreLocal(string? hostList)
    {
        if (string.IsNullOrWhiteSpace(hostList))
        {
            return false;
        }

        foreach (var raw in hostList.Split(','))
        {
            if (!IsLocal(raw.Trim()))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsLocal(string entry)
    {
        if (entry.Length == 0)
        {
            return false;
        }

        if (entry.StartsWith('/'))
        {
            return true;
        }

        var host = WithoutPort(entry);
        if (string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        // IPv4-mapped loopback (::ffff:127.0.0.1) stays remote by design, though IsLoopback accepts it.
        return IPAddress.TryParse(host, out var address) && !address.IsIPv4MappedToIPv6 && IPAddress.IsLoopback(address);
    }

    private static string WithoutPort(string entry)
    {
        if (entry.StartsWith('['))
        {
            var close = entry.IndexOf(']', StringComparison.Ordinal);
            return close < 0 ? entry : entry[1..close];
        }

        var first = entry.IndexOf(':', StringComparison.Ordinal);
        if (first < 0 || entry.IndexOf(':', first + 1) >= 0)
        {
            return entry;
        }

        return entry[..first];
    }
}
