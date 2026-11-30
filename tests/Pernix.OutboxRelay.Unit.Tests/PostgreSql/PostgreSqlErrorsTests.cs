using Pernix.OutboxRelay.Outbox.PostgreSql;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.PostgreSql;

public sealed class PostgreSqlErrorsTests
{
    private const string Sentinel = "secret-body-91d0";

    [Fact]
    public void Token_failure_is_described_by_its_reason()
    {
        var token = new PostgreSqlPasswordTokenException("gcp", new HttpRequestException(Sentinel));

        Assert.Equal("token provider 'gcp' failed (HttpRequestException)", PostgreSqlErrors.Describe(token));
    }

    [Fact]
    public void Token_failure_is_found_through_an_npgsql_wrapper()
    {
        var wrapped = new NpgsqlException("Exception while connecting " + Sentinel, new PostgreSqlPasswordTokenException("gcp", new InvalidOperationException(Sentinel)));

        var described = PostgreSqlErrors.Describe(wrapped);

        Assert.Equal("token provider 'gcp' failed (InvalidOperationException)", described);
        Assert.DoesNotContain(Sentinel, described, StringComparison.Ordinal);
    }

    [Fact]
    public void Missing_principal_reason_names_username()
    {
        var token = new PostgreSqlPasswordTokenException("gcp", "reported no principal; set Username in the connection string");

        Assert.Equal("token provider 'gcp' reported no principal; set Username in the connection string", PostgreSqlErrors.Describe(token));
    }

    [Fact]
    public void Token_failure_is_not_a_server_refusal()
    {
        var token = new PostgreSqlPasswordTokenException("gcp", new TimeoutException());

        Assert.False(PostgreSqlErrors.IsServerRefusal(token));
        Assert.False(PostgreSqlErrors.IsServerRefusal(new NpgsqlException("x", token)));
    }

    [Fact]
    public void Other_failures_keep_type_and_detail_only()
    {
        Assert.Equal("TimeoutException timeout", PostgreSqlErrors.Describe(new TimeoutException(Sentinel)));
        Assert.Equal("NpgsqlException", PostgreSqlErrors.Describe(new NpgsqlException(Sentinel)));
    }
}
