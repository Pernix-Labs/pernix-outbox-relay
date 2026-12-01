using Pernix.OutboxRelay.Core;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Core.Leadership;
using Pernix.OutboxRelay.Host.Telemetry;
using Pernix.OutboxRelay.Unit.Tests.Configuration;
using Pernix.OutboxRelay.Unit.Tests.Leadership;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Telemetry;

public sealed class OtlpAuthorizationValidatorTests
{
    private const string Path = "Telemetry.Otlp.AuthorizationTokenProvider";
    private const string SentinelValue = "sentinel-otlp-secret-9c4d";

    private readonly Dictionary<string, string?> settings = new()
    {
        ["OutboxRelay:TokenProviders:telemetry:Kind"] = "Fake",
        ["OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"] = "telemetry",
        ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "https://telemetry.googleapis.com",
    };

    private sealed class FakeFactory : ITokenProviderFactory
    {
        public string Kind => "Fake";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => throw new InvalidOperationException("never created");
    }

    [Fact]
    public void Reference_key_names_the_relay_setting() =>
        Assert.Equal("OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider", OtlpAuthorizationValidator.ReferenceKey);

    [Fact]
    public void Valid_reference_over_https_passes() => Assert.Empty(Validate());

    [Fact]
    public void Absent_section_passes() => Assert.Empty(Validate(new Dictionary<string, string?>()));

    [Fact]
    public void Reference_absent_checks_only_keys()
    {
        settings.Remove("OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider");
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://10.0.0.5:4318";
        settings["OTEL_EXPORTER_OTLP_HEADERS"] = $"Authorization=Bearer {SentinelValue}";
        settings["OutboxRelay:Telemetry:Otlp:Extra"] = "x";

        Assert.Equal(["Telemetry.Otlp: unknown setting 'Extra'"], Validate());
    }

    [Fact]
    public void Unknown_keys_fail_with_path_and_without_value()
    {
        settings["OutboxRelay:Telemetry:Logs"] = SentinelValue;
        settings["OutboxRelay:Telemetry:Otlp:Endpoint"] = SentinelValue;

        var failures = Validate();

        Assert.Equal(["Telemetry.Otlp: unknown setting 'Endpoint'", "Telemetry: unknown setting 'Logs'"], failures);
        AssertNoSentinel(failures);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Empty_reference_fails(string value)
    {
        settings["OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"] = value;
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://10.0.0.5:4318";

        Assert.Equal([$"{Path}: must not be empty"], Validate());
    }

    [Fact]
    public void Unknown_provider_fails()
    {
        settings["OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"] = "missing";

        Assert.Equal([$"{Path}: token provider 'missing' is not defined in TokenProviders"], Validate());
    }

    [Fact]
    public void Provider_name_matches_case_insensitively()
    {
        settings["OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"] = "TELEMETRY";

        Assert.Empty(Validate());
    }

    [Theory]
    [InlineData("OTEL_EXPORTER_OTLP_HEADERS", "Authorization")]
    [InlineData("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "authorization")]
    [InlineData("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "AUTHORIZATION")]
    [InlineData("OTEL_EXPORTER_OTLP_HEADERS", "AuThOrIzAtIoN")]
    public void Static_authorization_header_fails_naming_variable_without_value(string variable, string header)
    {
        settings[variable] = $"x-goog-user-project=p, {header} = Bearer {SentinelValue}";

        var failures = Validate();

        Assert.Equal([$"{Path}: {variable} must not set header 'Authorization'"], failures);
        AssertNoSentinel(failures);
    }

    [Fact]
    public void Other_static_headers_pass()
    {
        settings["OTEL_EXPORTER_OTLP_HEADERS"] = "x-goog-user-project=p,x-authorization=1";

        Assert.Empty(Validate());
    }

    [Theory]
    [InlineData("localhost")]
    [InlineData("LOCALHOST")]
    [InlineData("127.0.0.1")]
    [InlineData("127.1.2.3")]
    [InlineData("[::1]")]
    public void Http_to_loopback_passes(string host)
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = $"http://{host}:4318";

        Assert.Empty(Validate());
    }

    [Theory]
    [InlineData("10.0.0.5")]
    [InlineData("collector.internal")]
    [InlineData("128.0.0.1")]
    [InlineData("[::2]")]
    [InlineData("[::ffff:127.0.0.1]")]
    public void Http_to_other_hosts_fails_naming_host_only(string host)
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = $"http://user:{SentinelValue}@{host}:4318/{SentinelValue}?k={SentinelValue}";

        var failures = Validate();

        Assert.Equal(
            [$"{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host '{new Uri($"http://{host}").Host}')"],
            failures);
        AssertNoSentinel(failures);
    }

    [Theory]
    [InlineData("https://10.0.0.5:4318")]
    [InlineData("https://collector.internal")]
    [InlineData("https://[::2]:4317")]
    [InlineData("https://telemetry.googleapis.com")]
    public void Https_to_any_host_passes(string endpoint)
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = endpoint;

        Assert.Empty(Validate());
    }

    [Theory]
    [InlineData("grpc")]
    [InlineData("http/protobuf")]
    public void Default_endpoints_pass(string protocol)
    {
        settings.Remove("OTEL_EXPORTER_OTLP_ENDPOINT");
        settings["OTEL_EXPORTER_OTLP_PROTOCOL"] = protocol;

        Assert.Empty(Validate());
    }

    [Fact]
    public void No_exporter_environment_passes()
    {
        settings.Remove("OTEL_EXPORTER_OTLP_ENDPOINT");

        Assert.Empty(Validate());
    }

    [Fact]
    public void Other_scheme_fails()
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "ftp://localhost:4318";

        Assert.Equal([$"{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host 'localhost')"], Validate());
    }

    [Fact]
    public void Host_and_port_without_scheme_fails()
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "collector:4318";

        Assert.Equal([$"{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host '')"], Validate());
    }

    [Fact]
    public void Non_uri_endpoint_fails_as_not_absolute()
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "not a uri";

        Assert.Equal([$"{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must be an absolute URI"], Validate());
    }

    [Fact]
    public void Insecure_generic_endpoint_fails_even_when_signal_endpoints_use_https()
    {
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://10.0.0.5:4318";
        settings["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = "https://traces.example";
        settings["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] = "https://metrics.example";

        Assert.Equal([$"{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host '10.0.0.5')"], Validate());
    }

    [Fact]
    public void Signal_endpoints_are_ignored_like_the_sdk_ignores_them()
    {
        settings["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = "http://10.0.0.5:4318";
        settings["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] = "not a uri";

        Assert.Empty(Validate());
    }

    [Fact]
    public void Generic_failures_are_reported_once_and_all_failures_are_collected()
    {
        settings["OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"] = "missing";
        settings["OutboxRelay:Telemetry:Extra"] = "x";
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://collector.internal:4318";
        settings["OTEL_EXPORTER_OTLP_HEADERS"] = $"authorization={SentinelValue}";

        var failures = Validate();

        Assert.Equal(
            [
                "Telemetry: unknown setting 'Extra'",
                $"{Path}: token provider 'missing' is not defined in TokenProviders",
                $"{Path}: OTEL_EXPORTER_OTLP_HEADERS must not set header 'Authorization'",
                $"{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host 'collector.internal')",
            ],
            failures);
        AssertNoSentinel(failures);
    }

    [Fact]
    public async Task Failures_join_the_startup_list_with_the_section_prefix()
    {
        settings["OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"] = "missing";
        settings["OTEL_EXPORTER_OTLP_ENDPOINT"] = $"http://10.0.0.5:4318/{SentinelValue}";
        settings["OTEL_EXPORTER_OTLP_TRACES_HEADERS"] = $"Authorization=Bearer {SentinelValue}";
        settings["OutboxRelay:Destinations:0:Name"] = "OrdersTopic";
        settings["OutboxRelay:Destinations:0:Transport"] = "Kafka";
        settings["OutboxRelay:Outboxes:0:Name"] = "Orders";
        settings["OutboxRelay:Outboxes:0:Destination"] = "OrdersTopic";
        settings["OutboxRelay:Outboxes:0:Database:Provider"] = "PostgreSql";
        settings["OutboxRelay:Outboxes:0:Database:Connection"] = "OrdersDb";
        settings["OutboxRelay:Outboxes:0:Database:Table"] = "public.outbox";
        settings["OutboxRelay:Outboxes:0:Ordering:Mode"] = "None";
        settings["OutboxRelay:ConnectionStrings:OrdersDb"] = "Host=db";

        var root = Root(settings);
        var relay = new RelayConfiguration(root.GetSection(RelayConfiguration.SectionName));
        var tokenProviders = new TokenProviderSection(relay, [new FakeFactory()], TimeProvider.System);
        var provider = new FakeOutboxStoreProvider();
        var startup = new RelayStartupValidator(
            relay,
            [provider],
            [new FakeDestinationFactory()],
            [tokenProviders, new OtlpAuthorizationValidator(root, tokenProviders)],
            new ValidatedOutboxes(),
            Options.Create(new HostOptions { ShutdownTimeout = TimeSpan.FromSeconds(28) }));

        var ex = await Assert.ThrowsAsync<RelayStartupValidationException>(() => startup.StartingAsync(TestContext.Current.CancellationToken));

        Assert.Equal(
            [
                $"OutboxRelay.{Path}: token provider 'missing' is not defined in TokenProviders",
                $"OutboxRelay.{Path}: OTEL_EXPORTER_OTLP_TRACES_HEADERS must not set header 'Authorization'",
                $"OutboxRelay.{Path}: OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host '10.0.0.5')",
            ],
            ex.Failures);
        Assert.DoesNotContain(SentinelValue, ex.Message, StringComparison.Ordinal);
        Assert.Empty(provider.Stores);
    }

    private static IConfiguration Root(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build();

    private IReadOnlyList<string> Validate() => Validate(settings);

    private static IReadOnlyList<string> Validate(Dictionary<string, string?> values)
    {
        var root = Root(values);
        var relay = new RelayConfiguration(root.GetSection(RelayConfiguration.SectionName));
        var tokenProviders = new TokenProviderSection(relay, [new FakeFactory()], TimeProvider.System);
        return new OtlpAuthorizationValidator(root, tokenProviders).Validate(relay.Section);
    }

    private static void AssertNoSentinel(IReadOnlyList<string> failures) =>
        Assert.All(failures, f => Assert.DoesNotContain(SentinelValue, f, StringComparison.Ordinal));
}
