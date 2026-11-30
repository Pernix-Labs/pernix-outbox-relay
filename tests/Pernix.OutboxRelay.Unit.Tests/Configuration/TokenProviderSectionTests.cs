using Pernix.OutboxRelay.Core;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.Configuration;

public sealed class TokenProviderSectionTests
{
    private sealed class FakeFactory(string kind) : ITokenProviderFactory
    {
        public string Kind => kind;
        public List<string> Created { get; } = [];
        public List<(string Key, string Path)> Validated { get; } = [];
        public string? Failure { get; init; }

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path)
        {
            Validated.Add((settings.Key, path));
            return Failure is null ? [] : [$"{path}.Audience: {Failure}"];
        }

        public ITokenProvider Create(string name, IConfigurationSection settings)
        {
            Created.Add(name);
            return new FakeProvider(settings["Audience"]);
        }
    }

    private sealed class FakeProvider(string? audience) : ITokenProvider, IDisposable
    {
        public string? Audience { get; } = audience;
        public bool Disposed { get; private set; }

        public ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult(new AccessToken("t", DateTimeOffset.MaxValue, null));

        public void Dispose() => Disposed = true;
    }

    private static TokenProviderSection Bind(Dictionary<string, string?> settings, params ITokenProviderFactory[] factories) =>
        new(new RelayConfiguration(new ConfigurationBuilder().AddInMemoryCollection(settings).Build()), factories, TimeProvider.System);

    private static IConfiguration Empty => new ConfigurationBuilder().Build();

    [Fact]
    public void Absent_section_binds_empty()
    {
        var section = Bind([], new FakeFactory("Fake"));

        Assert.Empty(section.Validate(Empty));
        Assert.False(section.Contains("gcp"));
        Assert.Throws<InvalidOperationException>(() => section.Get("gcp"));
    }

    [Fact]
    public void Missing_kind_is_required()
    {
        var section = Bind(new() { ["TokenProviders:gcp:Fake:Audience"] = "a" }, new FakeFactory("Fake"));

        Assert.Equal(["TokenProviders[gcp].Kind: required", "TokenProviders[gcp]: unknown setting 'Fake'"], section.Validate(Empty));
        Assert.True(section.Contains("gcp"));
        Assert.Throws<InvalidOperationException>(() => section.Get("gcp"));
    }

    [Fact]
    public void Unregistered_kind_fails_with_kind_echoed()
    {
        var section = Bind(new() { ["TokenProviders:gcp:Kind"] = "Nope" }, new FakeFactory("Fake"));

        Assert.Equal(["TokenProviders[gcp].Kind: token provider kind 'Nope' is not registered"], section.Validate(Empty));
    }

    [Fact]
    public void Unknown_setting_fails_without_value()
    {
        var section = Bind(
            new()
            {
                ["TokenProviders:gcp:Kind"] = "Fake",
                ["TokenProviders:gcp:Secret"] = "sentinel-secret",
                ["TokenProviders:gcp:Other:Nested"] = "sentinel-nested",
            },
            new FakeFactory("Fake"));

        var failures = section.Validate(Empty);

        Assert.Equal(["TokenProviders[gcp]: unknown setting 'Other'", "TokenProviders[gcp]: unknown setting 'Secret'"], failures.Order(StringComparer.Ordinal));
        Assert.DoesNotContain(failures, f => f.Contains("sentinel", StringComparison.Ordinal));
    }

    [Fact]
    public void Factory_failures_use_kind_path()
    {
        var factory = new FakeFactory("Fake") { Failure = "required" };
        var section = Bind(new() { ["TokenProviders:gcp:Kind"] = "fake" }, factory);

        Assert.Equal(["TokenProviders[gcp].Fake.Audience: required"], section.Validate(Empty));
        Assert.Equal([("fake", "TokenProviders[gcp].Fake")], factory.Validated);
        Assert.Throws<InvalidOperationException>(() => section.Get("gcp"));
        Assert.Empty(factory.Created);
    }

    [Fact]
    public void Kind_block_matches_case_insensitively()
    {
        var factory = new FakeFactory("Fake");
        var section = Bind(new() { ["TokenProviders:gcp:kind"] = "fake", ["TokenProviders:gcp:FAKE:Audience"] = "aud" }, factory);

        Assert.Empty(section.Validate(Empty));
        var provider = (CachedTokenProvider)section.Get("gcp");
        Assert.Equal("aud", ((FakeProvider)provider.Inner).Audience);
    }

    [Fact]
    public void Duplicate_kind_throws()
    {
        Assert.Throws<InvalidOperationException>(() => Bind([], new FakeFactory("Fake"), new FakeFactory("FAKE")));
    }

    [Fact]
    public void Unused_entry_is_validated_but_never_created()
    {
        var factory = new FakeFactory("Fake");
        var section = Bind(new() { ["TokenProviders:a:Kind"] = "Fake", ["TokenProviders:b:Kind"] = "Fake" }, factory);

        Assert.Empty(section.Validate(Empty));
        Assert.Equal(2, factory.Validated.Count);
        Assert.Empty(factory.Created);

        section.Get("a");

        Assert.Equal(["a"], factory.Created);
    }

    [Fact]
    public void Same_instance_per_name()
    {
        var factory = new FakeFactory("Fake");
        var section = Bind(new() { ["TokenProviders:gcp:Kind"] = "Fake" }, factory);

        Assert.Same(section.Get("gcp"), section.Get("GCP"));
        Assert.True(section.Contains("Gcp"));
        Assert.Equal(["gcp"], factory.Created);
    }

    [Fact]
    public async Task Dispose_disposes_created_providers()
    {
        var section = Bind(new() { ["TokenProviders:gcp:Kind"] = "Fake" }, new FakeFactory("Fake"));
        var inner = (FakeProvider)((CachedTokenProvider)section.Get("gcp")).Inner;

        await section.DisposeAsync();

        Assert.True(inner.Disposed);
        Assert.Throws<ObjectDisposedException>(() => section.Get("gcp"));
    }

    [Fact]
    public void Core_registration_is_idempotent_and_registers_validator()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IConfiguration>(new ConfigurationBuilder().Build());
        services.AddLogging();
        services.AddOutboxRelayCore();
        services.AddTokenProviders();
        services.AddTokenProviders();

        using var provider = services.BuildServiceProvider();
        var section = provider.GetRequiredService<TokenProviderSection>();

        Assert.Single(provider.GetServices<IRelaySectionValidator>(), v => v is TokenProviderSection);
        Assert.Same(section, provider.GetServices<IRelaySectionValidator>().OfType<TokenProviderSection>().Single());
    }
}
