using Pernix.OutboxRelay.Credentials.Google;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleCloudSqlUserTests
{
    [Theory]
    [InlineData("a@p.iam.gserviceaccount.com", "a@p.iam")]
    [InlineData("outbox-relay@proj.iam.gserviceaccount.com", "outbox-relay@proj.iam")]
    [InlineData("A@P.IAM.GSERVICEACCOUNT.COM", "A@P.IAM")]
    [InlineData("dev@example.com", "dev@example.com")]
    [InlineData("gserviceaccount.com@example.com", "gserviceaccount.com@example.com")]
    public void Service_account_suffix_is_trimmed_only_at_the_end(string email, string expected)
    {
        Assert.Equal(expected, GoogleCloudSqlUser.FromEmail(email));
    }

    [Fact]
    public void Null_email_has_no_user()
    {
        Assert.Null(GoogleCloudSqlUser.FromEmail(null));
    }
}
