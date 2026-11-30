using Pernix.OutboxRelay.Outbox.PostgreSql;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.PostgreSql;

public sealed class PostgreSqlHostsTests
{
    [Theory]
    [InlineData("/cloudsql/p:r:i")]
    [InlineData("/var/run/postgresql")]
    [InlineData("localhost")]
    [InlineData("LOCALHOST")]
    [InlineData("127.0.0.1")]
    [InlineData("127.1.2.3")]
    [InlineData("::1")]
    [InlineData("[::1]")]
    [InlineData("[::1]:5432")]
    [InlineData("[::1]:0")]
    [InlineData("localhost:5433")]
    [InlineData("/tmp,localhost")]
    [InlineData(" 127.0.0.1 , localhost ")]
    public void Local_hosts(string host) => Assert.True(PostgreSqlHosts.AreLocal(host));

    [Theory]
    [InlineData("10.0.0.5")]
    [InlineData("db.internal")]
    [InlineData("128.0.0.1")]
    [InlineData("::2")]
    [InlineData("::ffff:127.0.0.1")]
    [InlineData("")]
    [InlineData(null)]
    [InlineData("127.0.0.1,10.0.0.5")]
    [InlineData("localhost,")]
    [InlineData("[::1]garbage")]
    [InlineData("[::1]:")]
    [InlineData("[::1]:54x2")]
    [InlineData("[::1]:5432:1")]
    [InlineData("[::1]]")]
    [InlineData("[::1")]
    public void Remote_hosts(string? host) => Assert.False(PostgreSqlHosts.AreLocal(host));
}
