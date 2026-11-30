using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Destination.Kafka;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Kafka.Security;

public sealed class KafkaCredentialSectionTests
{
    private static (KafkaCredentialSection Section, IConfiguration Config) Bind(Dictionary<string, string?> settings)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        return (new KafkaCredentialSection(new RelayConfiguration(config)), config);
    }

    [Fact]
    public void Absent_section_binds_empty()
    {
        var (section, config) = Bind([]);

        Assert.Empty(section.Validate(config));
        Assert.False(section.TryGet("Main", out _));
    }

    [Fact]
    public void Credentials_bind_case_insensitively()
    {
        var (section, config) = Bind(new()
        {
            ["KafkaCredentials:Main:Username"] = "relay",
            ["KafkaCredentials:Main:Password"] = "sentinel-password",
        });

        Assert.Empty(section.Validate(config));
        Assert.True(section.TryGet("MAIN", out var credential));
        Assert.Equal("relay", credential.Username);
        Assert.Equal("sentinel-password", credential.Password);
    }

    [Fact]
    public void Unknown_key_fails_naming_the_key_and_not_the_value()
    {
        var (section, config) = Bind(new()
        {
            ["KafkaCredentials:Main:Token"] = "sentinel-token",
        });

        var failures = section.Validate(config);

        Assert.Equal(["KafkaCredentials[Main]: unknown setting 'Token'"], failures);
        Assert.All(failures, f => Assert.DoesNotContain("sentinel", f));
    }

    [Fact]
    public void Repeat_validate_returns_same_failures()
    {
        var (section, config) = Bind(new()
        {
            ["KafkaCredentials:Main:User"] = "x",
        });

        Assert.Same(section.Validate(config), section.Validate(config));
    }
}
