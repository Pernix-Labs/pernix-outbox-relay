using Pernix.OutboxRelay.Core;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleCloudTelemetryTokenProviderFactoryTests
{
    private const string Path = "TokenProviders[otel].Settings";

    private static readonly GoogleCloudTelemetryTokenProviderFactory Factory = new(NullLoggerFactory.Instance, TimeProvider.System);

    private static IConfigurationSection Settings(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build().GetSection("Settings");

    [Fact]
    public void Kind_is_google_cloud_telemetry()
    {
        Assert.Equal("GoogleCloudTelemetry", Factory.Kind);
    }

    [Fact]
    public void Default_scopes_are_trace_append_then_monitoring_write()
    {
        Assert.Equal(
            ["https://www.googleapis.com/auth/trace.append", "https://www.googleapis.com/auth/monitoring.write"],
            GoogleCloudTelemetryOptions.DefaultScopes);
    }

    [Fact]
    public void Absent_settings_are_valid()
    {
        Assert.Empty(Factory.Validate(Settings([]), Path));
    }

    [Fact]
    public void Scopes_are_valid()
    {
        var failures = Factory.Validate(
            Settings(new()
            {
                ["Settings:Scopes:0"] = "https://www.googleapis.com/auth/trace.append",
                ["Settings:Scopes:1"] = "https://www.googleapis.com/auth/cloud-platform",
            }),
            Path);

        Assert.Empty(failures);
    }

    [Theory]
    [InlineData("KeyFile")]
    [InlineData("Principal")]
    public void Unknown_setting_fails_without_value(string key)
    {
        var failures = Factory.Validate(Settings(new() { [$"Settings:{key}"] = "secret-sentinel" }), Path);

        Assert.Equal([$"{Path}: unknown setting '{key}'"], failures);
        Assert.DoesNotContain(failures, f => f.Contains("secret-sentinel", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("trace.append")]
    [InlineData("http://www.googleapis.com/auth/trace.append")]
    [InlineData("")]
    public void Bad_scope_fails_with_path(string scope)
    {
        var failures = Factory.Validate(
            Settings(new()
            {
                ["Settings:Scopes:0"] = "https://www.googleapis.com/auth/trace.append",
                ["Settings:Scopes:1"] = scope,
            }),
            Path);

        Assert.Equal([$"{Path}.Scopes[1]: must be an absolute https URI"], failures);
    }

    [Fact]
    public void Create_does_no_io_and_returns_provider()
    {
        var provider = Factory.Create("otel", Settings([]));

        Assert.IsType<GoogleCloudTelemetryTokenProvider>(provider);
        ((IDisposable)provider).Dispose();
    }

    [Fact]
    public void Registration_adds_telemetry_kind_once_beside_the_other_google_kinds()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(new RelayConfiguration(new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["TokenProviders:otel:Kind"] = "GoogleCloudTelemetry",
        }).Build()));

        services.AddGoogleCredentials().AddGoogleCredentials();

        Assert.Equal(3, services.Count(d => d.ServiceType == typeof(ITokenProviderFactory)));
        Assert.Single(services, d => d.ServiceType == typeof(ITokenProviderFactory) && d.ImplementationFactory?.Method.ReturnType == typeof(GoogleCloudTelemetryTokenProviderFactory));

        using var provider = services.BuildServiceProvider();
        Assert.Equal(
            ["GoogleCloudSql", "GoogleCloudTelemetry", "GoogleManagedKafka"],
            provider.GetServices<ITokenProviderFactory>().Select(f => f.Kind).Order(StringComparer.Ordinal));
        var section = provider.GetRequiredService<TokenProviderSection>();
        Assert.Empty(section.Validate(new ConfigurationBuilder().Build()));
        Assert.True(section.Contains("otel"));
    }
}
