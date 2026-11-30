using System.Net.Http;
using System.Net.Sockets;

namespace Pernix.OutboxRelay.Core.Configuration;

public static class TokenFailure
{
    // Never uses Message: third-party exception text may carry a token or a response body.
    public static string Describe(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        var name = exception.GetType().Name;
        for (var inner = exception.InnerException; inner is not null; inner = inner.InnerException)
        {
            if (inner is SocketException socket)
            {
                return $"{name}: {socket.SocketErrorCode}";
            }
        }

        return exception switch
        {
            HttpRequestException { HttpRequestError: not HttpRequestError.Unknown } http => $"{name}: {http.HttpRequestError}",
            HttpRequestException { StatusCode: { } status } => $"{name}: {(int)status}",
            _ => name,
        };
    }
}
