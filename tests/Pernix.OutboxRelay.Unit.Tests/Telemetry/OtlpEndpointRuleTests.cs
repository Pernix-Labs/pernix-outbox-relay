using Pernix.OutboxRelay.Host.Telemetry;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Telemetry;

public sealed class OtlpEndpointRuleTests
{
    [Theory]
    [InlineData("http://localhost:4318")]
    [InlineData("http://LOCALHOST:4318")]
    [InlineData("http://127.0.0.1:4318")]
    [InlineData("http://127.1.2.3:4318")]
    [InlineData("http://[::1]:4318")]
    [InlineData("http://[::1]")]
    public void Loopback_hosts_are_loopback(string endpoint) =>
        Assert.True(OtlpEndpointRule.IsLoopback(new Uri(endpoint)));

    [Theory]
    [InlineData("http://10.0.0.5:4318")]
    [InlineData("http://collector.internal:4318")]
    [InlineData("http://128.0.0.1:4318")]
    [InlineData("http://[::2]:4318")]
    [InlineData("http://[::ffff:127.0.0.1]:4318")]
    [InlineData("http://localhost.example.com:4318")]
    public void Other_hosts_are_not_loopback(string endpoint) =>
        Assert.False(OtlpEndpointRule.IsLoopback(new Uri(endpoint)));
}
