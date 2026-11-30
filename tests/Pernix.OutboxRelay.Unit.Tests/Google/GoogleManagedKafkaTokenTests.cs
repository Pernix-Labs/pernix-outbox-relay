using System.Buffers.Text;
using System.Text;
using System.Text.Json;
using Pernix.OutboxRelay.Credentials.Google;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleManagedKafkaTokenTests
{
    // Layout reference: Google's Managed Kafka Python quickstart token_provider.py
    // https://cloud.google.com/managed-service-for-apache-kafka/docs/quickstart-python
    // https://cloud.google.com/managed-service-for-apache-kafka/docs/authentication-kafka
    private const string VectorAccessToken = "fake-access-token-for-vector";
    private const string VectorPrincipal = "relay@example-project.iam.gserviceaccount.com";
    private static readonly DateTimeOffset VectorIssuedAt = DateTimeOffset.FromUnixTimeSeconds(1764496800);
    private static readonly DateTimeOffset VectorExpiresAt = DateTimeOffset.FromUnixTimeSeconds(1764500400);

    private const string VectorToken =
        "eyJ0eXAiOiJKV1QiLCJhbGciOiJHT09HX09BVVRIMl9UT0tFTiJ9"
        + ".eyJleHAiOjE3NjQ1MDA0MDAsImlhdCI6MTc2NDQ5NjgwMCwiaXNzIjoiR29vZ2xlIiwic2NvcGUiOiJrYWZrYSIsInN1YiI6InJlbGF5QGV4YW1wbGUtcHJvamVjdC5pYW0uZ3NlcnZpY2VhY2NvdW50LmNvbSJ9"
        + ".ZmFrZS1hY2Nlc3MtdG9rZW4tZm9yLXZlY3Rvcg";

    [Fact]
    public void Encode_matches_fixed_vector()
    {
        Assert.Equal(VectorToken, GoogleManagedKafkaToken.Encode(VectorAccessToken, VectorPrincipal, VectorIssuedAt, VectorExpiresAt));
    }

    [Fact]
    public void Encode_round_trips()
    {
        var parts = GoogleManagedKafkaToken.Encode(VectorAccessToken, VectorPrincipal, VectorIssuedAt, VectorExpiresAt).Split('.');

        Assert.Equal(3, parts.Length);
        Assert.All(parts, part => Assert.DoesNotContain('=', part));

        using var header = JsonDocument.Parse(Base64Url.DecodeFromChars(parts[0]));
        Assert.Equal(["typ", "alg"], header.RootElement.EnumerateObject().Select(p => p.Name));
        Assert.Equal("JWT", header.RootElement.GetProperty("typ").GetString());
        Assert.Equal("GOOG_OAUTH2_TOKEN", header.RootElement.GetProperty("alg").GetString());

        using var claims = JsonDocument.Parse(Base64Url.DecodeFromChars(parts[1]));
        Assert.Equal(["exp", "iat", "iss", "scope", "sub"], claims.RootElement.EnumerateObject().Select(p => p.Name));
        Assert.Equal(1764500400, claims.RootElement.GetProperty("exp").GetInt64());
        Assert.Equal(1764496800, claims.RootElement.GetProperty("iat").GetInt64());
        Assert.Equal("Google", claims.RootElement.GetProperty("iss").GetString());
        Assert.Equal("kafka", claims.RootElement.GetProperty("scope").GetString());
        Assert.Equal(VectorPrincipal, claims.RootElement.GetProperty("sub").GetString());

        Assert.Equal(VectorAccessToken, Encoding.UTF8.GetString(Base64Url.DecodeFromChars(parts[2])));
    }

    [Fact]
    public void Encode_writes_integer_seconds()
    {
        var token = GoogleManagedKafkaToken.Encode(
            VectorAccessToken, VectorPrincipal, VectorIssuedAt.AddMilliseconds(999), VectorExpiresAt.AddMilliseconds(999));

        Assert.Equal(VectorToken, token);
    }
}
