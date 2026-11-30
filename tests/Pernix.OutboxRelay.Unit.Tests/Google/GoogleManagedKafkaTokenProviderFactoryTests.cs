using Pernix.OutboxRelay.Core;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleManagedKafkaTokenProviderFactoryTests
{
    private const string Path = "TokenProviders[gcp].GoogleManagedKafka";

    private static readonly GoogleManagedKafkaTokenProviderFactory Factory = new(NullLoggerFactory.Instance, TimeProvider.System);

    private static IConfigurationSection Settings(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build().GetSection("GoogleManagedKafka");

    [Fact]
    public void Kind_is_google_managed_kafka()
    {
        Assert.Equal("GoogleManagedKafka", Factory.Kind);
    }

    [Fact]
    public void Absent_settings_are_valid()
    {
        Assert.Empty(Factory.Validate(Settings([]), Path));
    }

    [Fact]
    public void Principal_and_scopes_are_valid()
    {
        var failures = Factory.Validate(
            Settings(new()
            {
                ["GoogleManagedKafka:Principal"] = "relay@p.iam.gserviceaccount.com",
                ["GoogleManagedKafka:Scopes:0"] = "https://www.googleapis.com/auth/cloud-platform",
                ["GoogleManagedKafka:Scopes:1"] = "https://www.googleapis.com/auth/userinfo.email",
            }),
            Path);

        Assert.Empty(failures);
    }

    [Fact]
    public void Unknown_setting_fails_without_value()
    {
        var failures = Factory.Validate(Settings(new() { ["GoogleManagedKafka:KeyFile"] = "secret-sentinel" }), Path);

        Assert.Equal([$"{Path}: unknown setting 'KeyFile'"], failures);
        Assert.DoesNotContain(failures, f => f.Contains("secret-sentinel", StringComparison.Ordinal));
    }

    [Fact]
    public void Empty_principal_fails()
    {
        var failures = Factory.Validate(Settings(new() { ["GoogleManagedKafka:Principal"] = " " }), Path);

        Assert.Equal([$"{Path}.Principal: must not be empty"], failures);
    }

    [Theory]
    [InlineData("cloud-platform")]
    [InlineData("http://www.googleapis.com/auth/cloud-platform")]
    [InlineData("")]
    public void Bad_scope_fails_without_value(string scope)
    {
        var failures = Factory.Validate(
            Settings(new()
            {
                ["GoogleManagedKafka:Scopes:0"] = "https://www.googleapis.com/auth/cloud-platform",
                ["GoogleManagedKafka:Scopes:1"] = scope,
            }),
            Path);

        Assert.Equal([$"{Path}.Scopes[1]: must be an absolute https URI"], failures);
    }

    [Fact]
    public void Create_does_no_io_and_returns_provider()
    {
        var provider = Factory.Create("gcp", Settings(new() { ["GoogleManagedKafka:Principal"] = "relay@p.iam.gserviceaccount.com" }));

        Assert.IsType<GoogleManagedKafkaTokenProvider>(provider);
        ((IDisposable)provider).Dispose();
    }

    [Fact]
    public void Registration_adds_kind_once_on_both_surfaces()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(new RelayConfiguration(new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["TokenProviders:gcp:Kind"] = "GoogleManagedKafka",
        }).Build()));

        services.AddGoogleCredentials().AddGoogleCredentials();
        var builder = Microsoft.Extensions.Hosting.Host.CreateEmptyApplicationBuilder(new());
        builder.AddGoogleCredentials().AddGoogleCredentials();

        Assert.Single(services, d => d.ServiceType == typeof(ITokenProviderFactory) && d.ImplementationFactory?.Method.ReturnType == typeof(GoogleManagedKafkaTokenProviderFactory));
        Assert.Single(services, d => d.ServiceType == typeof(TokenProviderSection));
        Assert.Single(services, d => d.ServiceType == typeof(IRelaySectionValidator));
        Assert.Single(builder.Services, d => d.ServiceType == typeof(ITokenProviderFactory) && d.ImplementationFactory?.Method.ReturnType == typeof(GoogleManagedKafkaTokenProviderFactory));

        using var provider = services.BuildServiceProvider();
        var section = provider.GetRequiredService<TokenProviderSection>();
        Assert.Empty(section.Validate(new ConfigurationBuilder().Build()));
        Assert.True(section.Contains("gcp"));
    }
}
