using System.Reflection;
using Pernix.OutboxRelay.Core.Abstractions;
using Pernix.OutboxRelay.Core.Configuration;
using Pernix.OutboxRelay.Outbox.PostgreSql;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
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
