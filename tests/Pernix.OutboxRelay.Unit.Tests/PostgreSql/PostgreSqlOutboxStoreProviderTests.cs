using System.Reflection;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Unit.Tests.PostgreSql;

public sealed class PostgreSqlOutboxStoreProviderTests
{
    [Theory]
    [InlineData("Host=db;Password=ab;cd=ef")]
    [InlineData("Host=db;Port=abc")]
    public void Malformed_connection_string_fails_without_any_part_of_it(string connectionString)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:Db"] = connectionString })
            .Build();
        var provider = new PostgreSqlOutboxStoreProvider(new RelayConfiguration(configuration));
        var outbox = new OutboxOptions
        {
            Name = "Orders",
            Database = new DatabaseOptions { Provider = PostgreSqlOutboxStoreProvider.ProviderName, Connection = "Db", Table = "public.outbox" },
        };

        var ex = Assert.Throws<OutboxValidationException>(() => provider.CreateStore(outbox));

        Assert.Equal("Outboxes[Orders].Database.Connection: connection string is not valid", ex.Message);
        Assert.Null(ex.InnerException);
        foreach (var part in new[] { connectionString, "Password", "Port", "ab;", "cd", "ef", "abc" })
        {
            Assert.DoesNotContain(part, ex.Message, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void Root_connection_string_outside_the_section_is_not_read()
    {
        var root = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:Db"] = "Host=db" })
            .Build();
        var provider = new PostgreSqlOutboxStoreProvider(new RelayConfiguration(root.GetSection(RelayConfiguration.SectionName)));

        var ex = Assert.Throws<InvalidOperationException>(() => provider.CreateStore(Outbox("Orders")));

        Assert.Equal("Outboxes[Orders].Database.Connection: connection 'Db' is not configured.", ex.Message);
    }

    [Fact]
    public void Stores_from_one_provider_share_its_table_owner_map()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:Db"] = "Host=db" })
            .Build();
        var provider = new PostgreSqlOutboxStoreProvider(new RelayConfiguration(configuration));
        var first = provider.CreateStore(Outbox("Orders"));
        var second = provider.CreateStore(Outbox("Payments"));

        Assert.NotNull(OwnersOf(first));
        Assert.Same(OwnersOf(first), OwnersOf(second));
    }

    [Fact]
    public void Registration_adds_one_provider()
    {
        using var services = new ServiceCollection()
            .AddSingleton(new RelayConfiguration(new ConfigurationBuilder().Build()))
            .AddPostgreSqlOutbox()
            .AddPostgreSqlOutbox()
            .BuildServiceProvider();

        Assert.Single(services.GetServices<IOutboxStoreProvider>());
    }

    [Theory]
    [InlineData(null)]
    [InlineData(" ")]
    public void Unset_token_provider_skips_token_rules(string? tokenProvider)
    {
        var provider = TokenProvider();
        var outbox = Outbox("Orders");
        outbox.Database!.PasswordTokenProvider = tokenProvider;

        var failures = provider.ValidateDatabase(outbox, "Outboxes[Orders].Database", "Host=10.0.0.5;Password=pw;SSL Mode=Disable;Trust Server Certificate=true");

        Assert.Empty(failures);
    }

    [Fact]
    public void Set_token_provider_runs_token_rules()
    {
        var provider = TokenProvider();
        var outbox = Outbox("Orders");
        outbox.Database!.PasswordTokenProvider = "gcp";

        var failures = provider.ValidateDatabase(outbox, "Outboxes[Orders].Database", "Host=10.0.0.5;SSL Mode=Require");

        Assert.Equal(
            ["Outboxes[Orders].Database.Connection: SSL Mode must be VerifyCA or VerifyFull when PasswordTokenProvider is set and Host is not local"],
            failures);
    }

    [Fact]
    public void Configuration_only_constructor_knows_no_token_providers()
    {
        var provider = new PostgreSqlOutboxStoreProvider(new RelayConfiguration(new ConfigurationBuilder().Build()));
        var outbox = Outbox("Orders");
        outbox.Database!.PasswordTokenProvider = "gcp";

        var failures = provider.ValidateDatabase(outbox, "Outboxes[Orders].Database", "Host=/cloudsql/p:r:i");

        Assert.Equal(["Outboxes[Orders].Database.PasswordTokenProvider: token provider 'gcp' is not defined in TokenProviders"], failures);
    }

    [Fact]
    public async Task Store_with_token_provider_uses_the_shared_cache_and_principal()
    {
        var fake = new FakePasswordTokenProvider();
        var provider = TokenProvider(fake, "Host=/cloudsql/p:r:i;Database=orders");
        var outbox = Outbox("Orders");
        outbox.Database!.PasswordTokenProvider = "gcp";

        var first = (PostgreSqlOutboxStore)provider.CreateStore(outbox);
        var second = (PostgreSqlOutboxStore)provider.CreateStore(Outbox("Payments"));
        await first.DataSources.SessionAsync(TestContext.Current.CancellationToken);

        Assert.Equal(1, first.DataSources.LazyBuildCount);
        Assert.Equal(3, second.DataSources.BuildCount);
        Assert.Equal("relay_token", new NpgsqlConnectionStringBuilder(first.DataSources.BuilderConnectionStrings!.Value.Session).Username);
        Assert.Equal(1, fake.Fetches);
        await provider.DisposeAsync();
    }

    [Fact]
    public async Task Dispose_disposes_every_store_data_source_once()
    {
        var provider = TokenProvider(new FakePasswordTokenProvider(), "Host=db;Username=relay");
        var tokenOutbox = Outbox("Payments");
        tokenOutbox.Database!.PasswordTokenProvider = "gcp";
        var stores = new[] { (PostgreSqlOutboxStore)provider.CreateStore(Outbox("Orders")), (PostgreSqlOutboxStore)provider.CreateStore(tokenOutbox) };
        var ct = TestContext.Current.CancellationToken;
        var built = new List<NpgsqlDataSource>();
        foreach (var store in stores)
        {
            built.Add(await store.DataSources.SessionAsync(ct));
            built.Add(await store.DataSources.ValidationAsync(ct));
            built.Add(await store.DataSources.StatsAsync(ct));
        }

        await provider.DisposeAsync();
        await provider.DisposeAsync();
        provider.Dispose();

        foreach (var d in built)
        {
            await Assert.ThrowsAsync<ObjectDisposedException>(async () => await d.OpenConnectionAsync(TestContext.Current.CancellationToken));
        }
        Assert.Throws<ObjectDisposedException>(() => provider.CreateStore(Outbox("Late")));
    }

    [Fact]
    public async Task Container_dispose_disposes_the_provider()
    {
        var services = new ServiceCollection()
            .AddSingleton(new RelayConfiguration(new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:Db"] = "Host=db" })
                .Build()))
            .AddPostgreSqlOutbox()
            .BuildServiceProvider();
        var store = (PostgreSqlOutboxStore)services.GetRequiredService<IOutboxStoreProvider>().CreateStore(Outbox("Orders"));
        var stats = await store.DataSources.StatsAsync(TestContext.Current.CancellationToken);

        services.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await stats.OpenConnectionAsync(TestContext.Current.CancellationToken));
    }

    private static PostgreSqlOutboxStoreProvider TokenProvider(ITokenProvider token, string connectionString)
    {
        var relay = new RelayConfiguration(new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Db"] = connectionString,
                ["TokenProviders:gcp:Kind"] = "Fake",
            })
            .Build());
        return new PostgreSqlOutboxStoreProvider(relay, new TokenProviderSection(relay, [new FakeFactory(token)], TimeProvider.System));
    }

    private sealed class FakeFactory(ITokenProvider token) : ITokenProviderFactory
    {
        public string Kind => "Fake";

        public IReadOnlyList<string> Validate(IConfigurationSection settings, string path) => [];

        public ITokenProvider Create(string name, IConfigurationSection settings) => token;
    }

    private static PostgreSqlOutboxStoreProvider TokenProvider()
    {
        var relay = new RelayConfiguration(new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["TokenProviders:gcp:Kind"] = "Fake" })
            .Build());
        return new PostgreSqlOutboxStoreProvider(relay, new TokenProviderSection(relay, [], TimeProvider.System));
    }

    private static OutboxOptions Outbox(string name) => new()
    {
        Name = name,
        Database = new DatabaseOptions { Provider = PostgreSqlOutboxStoreProvider.ProviderName, Connection = "Db", Table = "public.outbox" },
        Ordering = new OrderingOptions { Mode = OrderingMode.None },
    };

    private static object? OwnersOf(IOutboxStore store) =>
        typeof(PostgreSqlOutboxStore).GetField("tableOwners", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(store);
}
