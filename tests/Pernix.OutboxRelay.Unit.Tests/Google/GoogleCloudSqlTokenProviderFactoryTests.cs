using Pernix.OutboxRelay.Core;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Credentials.Google;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Google;

public sealed class GoogleCloudSqlTokenProviderFactoryTests
{
    private const string Path = "TokenProviders[sql].Settings";

    private static readonly GoogleCloudSqlTokenProviderFactory Factory = new(NullLoggerFactory.Instance, TimeProvider.System);
    private static readonly GoogleManagedKafkaTokenProviderFactory KafkaFactory = new(NullLoggerFactory.Instance, TimeProvider.System);

    private static IConfigurationSection Settings(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build().GetSection("Settings");

    [Fact]
    public void Kind_is_google_cloud_sql()
    {
        Assert.Equal("GoogleCloudSql", Factory.Kind);
    }

    [Fact]
    public void Default_scope_is_sqlservice_login()
    {
        Assert.Equal("https://www.googleapis.com/auth/sqlservice.login", GoogleCloudSqlOptions.DefaultScope);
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
                ["Settings:Principal"] = "relay@p.iam.gserviceaccount.com",
                ["Settings:Scopes:0"] = "https://www.googleapis.com/auth/sqlservice.login",
            }),
            Path);

        Assert.Empty(failures);
    }

    public static TheoryData<Dictionary<string, string?>> InvalidSettings => new()
    {
        new Dictionary<string, string?> { ["Settings:KeyFile"] = "secret-sentinel" },
        new Dictionary<string, string?> { ["Settings:Principal"] = " " },
        new Dictionary<string, string?> { ["Settings:Scopes:0"] = "https://www.googleapis.com/auth/sqlservice.login", ["Settings:Scopes:1"] = "sqlservice.login" },
        new Dictionary<string, string?> { ["Settings:Scopes:0"] = "http://www.googleapis.com/auth/sqlservice.login" },
        new Dictionary<string, string?> { ["Settings:Scopes:0"] = "" },
    };

    [Theory]
    [MemberData(nameof(InvalidSettings))]
    public void Failure_texts_match_google_managed_kafka(Dictionary<string, string?> values)
    {
        var failures = Factory.Validate(Settings(values), Path);

        Assert.NotEmpty(failures);
        Assert.Equal(KafkaFactory.Validate(Settings(values), Path), failures);
        Assert.DoesNotContain(failures, f => f.Contains("secret-sentinel", StringComparison.Ordinal));
    }

    [Fact]
    public void Shared_failure_texts_are_pinned()
    {
        Assert.Equal([$"{Path}: unknown setting 'KeyFile'"], Factory.Validate(Settings(new() { ["Settings:KeyFile"] = "x" }), Path));
        Assert.Equal([$"{Path}.Principal: must not be empty"], Factory.Validate(Settings(new() { ["Settings:Principal"] = " " }), Path));
        Assert.Equal(
            [$"{Path}.Scopes[0]: must be an absolute https URI"], Factory.Validate(Settings(new() { ["Settings:Scopes:0"] = "sqlservice.login" }), Path));
    }

    [Fact]
    public void Create_does_no_io_and_returns_provider()
    {
        var provider = Factory.Create("sql", Settings(new() { ["Settings:Principal"] = "relay@p.iam.gserviceaccount.com" }));

        Assert.IsType<GoogleCloudSqlTokenProvider>(provider);
        ((IDisposable)provider).Dispose();
    }

    [Fact]
    public void Registration_adds_cloud_sql_kind_once_beside_managed_kafka()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(new RelayConfiguration(new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["TokenProviders:sql:Kind"] = "GoogleCloudSql",
            ["TokenProviders:gcp:Kind"] = "GoogleManagedKafka",
        }).Build()));

        services.AddGoogleCredentials().AddGoogleCredentials();

        Assert.Single(services, d => d.ServiceType == typeof(ITokenProviderFactory) && d.ImplementationFactory?.Method.ReturnType == typeof(GoogleCloudSqlTokenProviderFactory));

        using var provider = services.BuildServiceProvider();
        Assert.Equal(
            ["GoogleCloudSql", "GoogleCloudTelemetry", "GoogleManagedKafka"],
            provider.GetServices<ITokenProviderFactory>().Select(f => f.Kind).Order(StringComparer.Ordinal));
        var section = provider.GetRequiredService<TokenProviderSection>();
        Assert.Empty(section.Validate(new ConfigurationBuilder().Build()));
        Assert.True(section.Contains("sql"));
        Assert.True(section.Contains("gcp"));
    }
}
