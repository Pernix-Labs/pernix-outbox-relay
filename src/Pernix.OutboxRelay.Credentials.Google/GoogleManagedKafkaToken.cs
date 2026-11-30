using System.Buffers;
using System.Buffers.Text;
using System.Text;
using System.Text.Json;

namespace Pernix.OutboxRelay.Credentials.Google;

// Layout from Google's Managed Kafka Python quickstart token_provider.py.
internal static class GoogleManagedKafkaToken
{
    private static readonly byte[] Header = """{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}"""u8.ToArray();

    public static string Encode(string accessToken, string principal, DateTimeOffset issuedAt, DateTimeOffset expiresAt)
    {
        ArgumentException.ThrowIfNullOrEmpty(accessToken);
        ArgumentException.ThrowIfNullOrEmpty(principal);

        var claims = new ArrayBufferWriter<byte>(128);
        using (var writer = new Utf8JsonWriter(claims))
        {
            writer.WriteStartObject();
            writer.WriteNumber("exp", expiresAt.ToUnixTimeSeconds());
            writer.WriteNumber("iat", issuedAt.ToUnixTimeSeconds());
            writer.WriteString("iss", "Google");
            writer.WriteString("scope", "kafka");
            writer.WriteString("sub", principal);
            writer.WriteEndObject();
        }

        var token = Encoding.UTF8.GetBytes(accessToken);
        var builder = new StringBuilder(
            Base64Url.GetEncodedLength(Header.Length) + Base64Url.GetEncodedLength(claims.WrittenCount) + Base64Url.GetEncodedLength(token.Length) + 2);
        return builder
            .Append(Base64Url.EncodeToString(Header)).Append('.')
            .Append(Base64Url.EncodeToString(claims.WrittenSpan)).Append('.')
            .Append(Base64Url.EncodeToString(token))
            .ToString();
    }
}
