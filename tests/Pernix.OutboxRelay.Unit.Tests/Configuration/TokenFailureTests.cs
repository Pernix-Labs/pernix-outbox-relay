using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using Pernix.OutboxRelay.Core.Configuration;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Configuration;

public sealed class TokenFailureTests
{
    private const string Secret = "sentinel-token-value";

    [Fact]
    public void Plain_exception_is_type_only()
    {
        Assert.Equal("InvalidOperationException", TokenFailure.Describe(new InvalidOperationException(Secret)));
    }

    [Fact]
    public void Socket_error_is_kept()
    {
        var exception = new HttpRequestException(Secret, new IOException(Secret, new SocketException((int)SocketError.ConnectionRefused)));

        Assert.Equal("HttpRequestException: ConnectionRefused", TokenFailure.Describe(exception));
    }

    [Fact]
    public void Http_request_error_is_kept()
    {
        var exception = new HttpRequestException(HttpRequestError.NameResolutionError, Secret);

        Assert.Equal("HttpRequestException: NameResolutionError", TokenFailure.Describe(exception));
    }

    [Fact]
    public void Http_status_is_kept()
    {
        var exception = new HttpRequestException(Secret, null, HttpStatusCode.Unauthorized);

        Assert.Equal("HttpRequestException: 401", TokenFailure.Describe(exception));
    }

    [Fact]
    public void Message_text_never_appears()
    {
        Exception[] exceptions =
        [
            new InvalidOperationException(Secret),
            new HttpRequestException(Secret, new SocketException((int)SocketError.TimedOut)),
            new HttpRequestException(HttpRequestError.ConnectionError, Secret),
            new HttpRequestException(Secret, null, HttpStatusCode.BadRequest),
            new AggregateException(Secret, new Exception(Secret)),
        ];

        Assert.All(exceptions, e => Assert.DoesNotContain("sentinel", TokenFailure.Describe(e), StringComparison.Ordinal));
    }
}
