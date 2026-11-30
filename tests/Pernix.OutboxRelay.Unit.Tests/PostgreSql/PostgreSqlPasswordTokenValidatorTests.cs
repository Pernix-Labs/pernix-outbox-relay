using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.PostgreSql;

public sealed class PostgreSqlPasswordTokenValidatorTests : IDisposable
{
    private const string Path = "Outboxes[Orders].Database";
    private const string Sentinel = "sentinel-7f3a";
    private const string Secure = "Host=10.0.0.5;Database=orders;SSL Mode=VerifyFull";
    private const string SslFloor = $"{Path}.Connection: SSL Mode must be VerifyCA or VerifyFull when PasswordTokenProvider is set and Host is not local";

    private readonly string temp = Directory.CreateTempSubdirectory("pg-token-validator-").FullName;

    public void Dispose() => Directory.Delete(temp, recursive: true);

    [Fact]
    public void Secure_remote_string_with_defined_provider_passes() => Assert.Empty(Failures(Secure));

    [Fact]
    public void Undefined_provider_fails()
    {
        var failures = Failures(Secure, tokenProvider: "missing");

        Assert.Equal([$"{Path}.PasswordTokenProvider: token provider 'missing' is not defined in TokenProviders"], failures);
    }

    [Fact]
    public void Password_fails_without_its_value()
    {
        var failures = Failures($"{Secure};Password={Sentinel}");

        Assert.Equal([$"{Path}.Connection: connection string sets Password; remove it when PasswordTokenProvider is set"], failures);
    }

    [Fact]
    public void Passfile_fails_without_its_value()
    {
        var failures = Failures($"{Secure};Passfile=/{Sentinel}");

        Assert.Equal([$"{Path}.Connection: connection string sets Passfile; remove it when PasswordTokenProvider is set"], failures);
    }

    [Theory]
    [InlineData(";SSL Mode=Disable")]
    [InlineData(";SSL Mode=Allow")]
    [InlineData(";SSL Mode=Prefer")]
    [InlineData(";SSL Mode=Require")]
    [InlineData("")]
    public void Weak_ssl_mode_on_remote_host_fails(string sslMode)
    {
        var failures = Failures($"Host=10.0.0.5;Database={Sentinel}{sslMode}");

        Assert.Equal([SslFloor], failures);
    }

    [Fact]
    public void Trust_server_certificate_on_remote_host_fails()
    {
        var failures = Failures($"{Secure};Trust Server Certificate=true");

        Assert.Equal([$"{Path}.Connection: Trust Server Certificate is not allowed when PasswordTokenProvider is set and Host is not local"], failures);
    }

    [Fact]
    public void Missing_root_certificate_fails_without_its_path()
    {
        var failures = Failures($"{Secure};Root Certificate={System.IO.Path.Combine(temp, Sentinel)}.pem");

        Assert.Equal([$"{Path}.Connection: Root Certificate file does not exist or cannot be read"], failures);
    }

    [Fact]
    public void Unreadable_root_certificate_fails_without_its_path()
    {
        var unreadable = Directory.CreateDirectory(System.IO.Path.Combine(temp, Sentinel)).FullName;

        var failures = Failures($"{Secure};Root Certificate={unreadable}");

        Assert.Equal([$"{Path}.Connection: Root Certificate file does not exist or cannot be read"], failures);
    }

    [Fact]
    public void Readable_root_certificate_passes()
    {
        var file = System.IO.Path.Combine(temp, "ca.pem");
        File.WriteAllText(file, Sentinel);

        Assert.Empty(Failures($"Host=10.0.0.5;SSL Mode=VerifyCA;Root Certificate={file}"));
    }

    [Fact]
    public void Root_certificate_is_checked_on_local_host()
    {
        var failures = Failures($"Host=127.0.0.1;Root Certificate={System.IO.Path.Combine(temp, Sentinel)}.pem");

        Assert.Equal([$"{Path}.Connection: Root Certificate file does not exist or cannot be read"], failures);
    }

    [Theory]
    [InlineData("Host=/cloudsql/p:r:i;SSL Mode=Disable")]
    [InlineData("Host=127.0.0.1;SSL Mode=Disable;Trust Server Certificate=true")]
    public void Local_host_skips_tls_floor(string connectionString) => Assert.Empty(Failures(connectionString));

    [Theory]
    [InlineData(null)]
    [InlineData("Host=db;Port=abc")]
    public void Null_or_unparsable_string_stops_silently(string? connectionString) => Assert.Empty(Failures(connectionString));

    private static List<string> Failures(string? connectionString, string tokenProvider = "gcp")
    {
        var relay = new RelayConfiguration(new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["TokenProviders:gcp:Kind"] = "Fake" })
            .Build());
        using var section = new TokenProviderSection(relay, [], TimeProvider.System);
        var failures = new List<string>();

        PostgreSqlPasswordTokenValidator.Validate(Path, tokenProvider, connectionString, section, failures);

        Assert.All(failures, f =>
        {
            Assert.StartsWith($"{Path}.", f, StringComparison.Ordinal);
            Assert.DoesNotContain(Sentinel, f, StringComparison.Ordinal);
        });
        return failures;
    }
}
