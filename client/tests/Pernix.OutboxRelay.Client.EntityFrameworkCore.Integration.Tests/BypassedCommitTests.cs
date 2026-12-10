using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests;

// E9: a commit EF never sees, while EF still holds the bound transaction.
public sealed class BypassedCommitTests(EfPostgreSqlFixture postgres)
{
    private const string E9 =
        "The EF transaction holding queued outbox messages was completed outside EF, for example by GetDbTransaction().Commit(), so its business writes may have committed without them. The queued messages were discarded. Commit with CommitAsync, or publish with IOutboxPublisher.PublishAsync(DbContext, ...) before completing the transaction outside EF.";

    private const string E4 =
        "The context's transaction came from Database.UseTransaction. The outbox queue writes only in transactions the context begins with Database.BeginTransaction[Async]. Call IOutboxPublisher.PublishAsync(DbContext, ...) after the business writes instead.";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public enum Bypass
    {
        DbTransactionCommit,
        RawSqlCommit,
    }

    public enum Operation
    {
        SaveChanges,
        SaveChangesAsync,
        EnqueueOutbox,
        OutboxQueueEnqueue,
        PublishAsyncMessage,
        PublishAsyncMessages,
        Commit,
        CommitAsync,
    }

    public static TheoryData<Operation, Bypass> Cases()
    {
        var data = new TheoryData<Operation, Bypass>();
        foreach (var operation in Enum.GetValues<Operation>())
        {
            foreach (var bypass in Enum.GetValues<Bypass>())
            {
                data.Add(operation, bypass);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Next_ef_visible_use_throws_e9_before_any_sql_and_discards_the_queue(Operation operation, Bypass bypass)
    {
        var schema = await postgres.CreateSchemaAsync();
        var publisher = new RecordingPublisher(schema.Publisher);
        var counter = new CommandCountingInterceptor();

        var services = new ServiceCollection();
        services.AddDbContext<ItemsDbContext>(options => schema.Configure(options, publisher).AddInterceptors(counter));
        services.AddOutboxQueue<ItemsDbContext>();
        await using (var provider = services.BuildServiceProvider())
        await using (var scope = provider.CreateAsyncScope())
        {
            var context = scope.ServiceProvider.GetRequiredService<ItemsDbContext>();
            var outboxQueue = scope.ServiceProvider.GetRequiredService<IOutboxQueue<ItemsDbContext>>();

            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            context.EnqueueOutbox(OutboxMessage.Create("k", "lost-1"));
            context.EnqueueOutbox(OutboxMessage.Create("k", "lost-2"));
            context.Items.Add(new Item { Name = "business" });
            await context.SaveChangesAsync(Ct);

            await BypassAsync(context, transaction, bypass);
            context.Items.Add(new Item { Name = "after-bypass" });
            var commands = counter.Commands;

            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(
                () => RunAsync(operation, context, transaction, outboxQueue, publisher));

            Assert.Equal(E9, thrown.Message);
            Assert.Equal(commands, counter.Commands);
            Assert.Equal(0, publisher.Calls);
            Assert.Equal(0, Queue(context).Count);
            AssertSingleWarning(schema, count: 2);
        }

        AssertSingleWarning(schema, count: 2);
        Assert.Equal(["business"], await schema.ItemNamesAsync());
        Assert.Empty(await schema.OutboxPayloadsAsync());
    }

    [Fact]
    public async Task E9_precedes_e5_at_commit_of_a_poisoned_transaction_completed_outside_ef()
    {
        var schema = await postgres.CreateSchemaAsync();
        var boom = new InvalidOperationException("publish failed");
        var publisher = new ThrowingPublisher(schema.Publisher, boom, failCount: 1);

        await using (var context = schema.CreateContext(publisher))
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            context.EnqueueOutbox(OutboxMessage.Create("k", "poisoning"));
            context.Items.Add(new Item { Name = "business" });
            await context.SaveChangesAsync(Ct);

            var failed = await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.CommitAsync(Ct));
            Assert.Same(boom, failed);

            context.EnqueueOutbox(OutboxMessage.Create("k", "lost"));
            transaction.GetDbTransaction().Commit();

            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.CommitAsync(Ct));

            Assert.Equal(E9, thrown.Message);
            Assert.Equal(1, publisher.Calls);
            Assert.Equal(0, Queue(context).Count);
        }

        AssertSingleWarning(schema, count: 1);
        Assert.Equal(["business"], await schema.ItemNamesAsync());
        Assert.Empty(await schema.OutboxPayloadsAsync());
    }

    [Fact]
    public async Task Transaction_dispose_after_bypass_logs_warning_only_and_next_use_does_not_throw()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using (var transaction = await context.Database.BeginTransactionAsync(Ct))
            {
                context.EnqueueOutbox(OutboxMessage.Create("k", "lost-1"));
                context.EnqueueOutbox(OutboxMessage.Create("k", "lost-2"));
                context.Items.Add(new Item { Name = "business" });
                await context.SaveChangesAsync(Ct);
                transaction.GetDbTransaction().Commit();
            }

            Assert.Null(context.Database.CurrentTransaction);
            Assert.Empty(schema.OutboxLogs());

            await using (var next = await context.Database.BeginTransactionAsync(Ct))
            {
                AssertSingleWarning(schema, count: 2);
                Assert.Equal(0, Queue(context).Count);

                context.EnqueueOutbox(OutboxMessage.Create("k", "next"));
                context.Items.Add(new Item { Name = "next" });
                await context.SaveChangesAsync(Ct);
                await next.CommitAsync(Ct);
            }
        }

        AssertSingleWarning(schema, count: 2);
        Assert.Equal(["business", "next"], await schema.ItemNamesAsync());
        Assert.Equal(["next"], await schema.OutboxPayloadsAsync());
    }

    [Fact]
    public async Task Context_dispose_after_bypass_logs_warning_only()
    {
        var schema = await postgres.CreateSchemaAsync();

        var context = schema.CreateContext();
        var transaction = await context.Database.BeginTransactionAsync(Ct);
        context.EnqueueOutbox(OutboxMessage.Create("k", "lost-1"));
        context.EnqueueOutbox(OutboxMessage.Create("k", "lost-2"));
        context.Items.Add(new Item { Name = "business" });
        await context.SaveChangesAsync(Ct);
        transaction.GetDbTransaction().Commit();

        Assert.Null(await Record.ExceptionAsync(async () => await context.DisposeAsync()));

        AssertSingleWarning(schema, count: 2);
        Assert.Equal(["business"], await schema.ItemNamesAsync());
        Assert.Empty(await schema.OutboxPayloadsAsync());
    }

    // D2: no package throw. Npgsql rejects the rollback of its completed transaction.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rollback_after_bypass_logs_warning_and_surfaces_only_the_provider_error(bool async)
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            context.EnqueueOutbox(OutboxMessage.Create("k", "lost-1"));
            context.EnqueueOutbox(OutboxMessage.Create("k", "lost-2"));
            context.Items.Add(new Item { Name = "business" });
            await context.SaveChangesAsync(Ct);
            transaction.GetDbTransaction().Commit();

            var thrown = async
                ? await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.RollbackAsync(Ct))
                : Assert.Throws<InvalidOperationException>(() => transaction.Rollback());

            Assert.NotEqual(E9, thrown.Message);
            Assert.Contains("has completed", thrown.Message, StringComparison.Ordinal);
            Assert.Equal(0, Queue(context).Count);
            AssertSingleWarning(schema, count: 2);
        }

        AssertSingleWarning(schema, count: 2);
        Assert.Equal(["business"], await schema.ItemNamesAsync());
        Assert.Empty(await schema.OutboxPayloadsAsync());
    }

    // D3: EF raises TransactionUsed, then throws its own error.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UseTransaction_of_another_connection_keeps_the_queue_for_the_following_commit(bool bypassed)
    {
        var schema = await postgres.CreateSchemaAsync();
        await using var otherConnection = new NpgsqlConnection(schema.ConnectionString);
        await otherConnection.OpenAsync(Ct);
        await using var otherTransaction = await otherConnection.BeginTransactionAsync(Ct);

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            context.EnqueueOutbox(OutboxMessage.Create("k", "queued"));
            context.Items.Add(new Item { Name = "business" });
            await context.SaveChangesAsync(Ct);

            var efError = await Assert.ThrowsAsync<InvalidOperationException>(() => context.Database.UseTransactionAsync(otherTransaction, Ct));

            Assert.NotEqual(E9, efError.Message);
            Assert.NotEqual(E4, efError.Message);
            Assert.Same(transaction, context.Database.CurrentTransaction);
            Assert.Equal(1, Queue(context).Count);
            Assert.Empty(schema.OutboxLogs());

            if (bypassed)
            {
                transaction.GetDbTransaction().Commit();
                var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.CommitAsync(Ct));
                Assert.Equal(E9, thrown.Message);
            }
            else
            {
                await transaction.CommitAsync(Ct);
            }
        }

        Assert.Equal(["business"], await schema.ItemNamesAsync());
        if (bypassed)
        {
            Assert.Empty(await schema.OutboxPayloadsAsync());
            AssertSingleWarning(schema, count: 1);
        }
        else
        {
            Assert.Equal(["queued"], await schema.OutboxPayloadsAsync());
            Assert.Empty(schema.OutboxLogs());
        }
    }

    // D5: Npgsql returns EF's own DbTransaction live again, so UseTransaction is a no-op and the probe sees no bypass.
    [Fact]
    public async Task Same_connection_rebind_after_raw_commit_is_not_detected_and_writes_in_the_new_transaction()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            context.EnqueueOutbox(OutboxMessage.Create("k", "queued"));
            context.Items.Add(new Item { Name = "business" });
            await context.SaveChangesAsync(Ct);
            await context.Database.ExecuteSqlRawAsync("COMMIT", Ct);

            var raw = await context.Database.GetDbConnection().BeginTransactionAsync(Ct);
            Assert.Same(transaction.GetDbTransaction(), raw);

            var used = await context.Database.UseTransactionAsync(raw, Ct);
            Assert.Same(transaction, used);

            await transaction.CommitAsync(Ct);
            Assert.Equal(0, Queue(context).Count);
        }

        Assert.Empty(schema.OutboxLogs());
        Assert.Equal(["business"], await schema.ItemNamesAsync());
        Assert.Equal(["queued"], await schema.OutboxPayloadsAsync());
        var itemTx = Assert.Single(await schema.QueryAsync<string>($"SELECT tx::text FROM {schema.Name}.items"));
        var outboxTx = Assert.Single(await schema.QueryAsync<string>($"SELECT tx_id::text FROM {schema.OutboxTable}"));
        Assert.NotEqual(itemTx, outboxTx);
    }

    private static async Task BypassAsync(ItemsDbContext context, IDbContextTransaction transaction, Bypass bypass)
    {
        if (bypass == Bypass.DbTransactionCommit)
        {
            transaction.GetDbTransaction().Commit();
        }
        else
        {
            await context.Database.ExecuteSqlRawAsync("COMMIT", Ct);
        }
    }

    private static async Task RunAsync(
        Operation operation,
        ItemsDbContext context,
        IDbContextTransaction transaction,
        IOutboxQueue<ItemsDbContext> outboxQueue,
        IOutboxPublisher publisher)
    {
        switch (operation)
        {
            case Operation.SaveChanges:
                context.SaveChanges();
                break;
            case Operation.SaveChangesAsync:
                await context.SaveChangesAsync(Ct);
                break;
            case Operation.EnqueueOutbox:
                context.EnqueueOutbox(OutboxMessage.Create("k", "rejected"));
                break;
            case Operation.OutboxQueueEnqueue:
                outboxQueue.Enqueue(OutboxMessage.Create("k", "rejected"));
                break;
            case Operation.PublishAsyncMessage:
                await publisher.PublishAsync(context, OutboxMessage.Create("k", "rejected"), Ct);
                break;
            case Operation.PublishAsyncMessages:
                await publisher.PublishAsync(context, [OutboxMessage.Create("k", "rejected-1"), OutboxMessage.Create("k", "rejected-2")], Ct);
                break;
            case Operation.Commit:
                transaction.Commit();
                break;
            case Operation.CommitAsync:
                await transaction.CommitAsync(Ct);
                break;
        }
    }

    private static OutboxQueue Queue(DbContext context) => Assert.IsType<OutboxQueue>(OutboxQueue.Find(context));

    private static void AssertSingleWarning(EfTestSchema schema, int count)
    {
        var warning = Assert.Single(schema.OutboxLogs());
        Assert.Equal(LogLevel.Warning, warning.Level);
        Assert.Equal(1, warning.EventId.Id);
        Assert.Equal("OutboxMessagesDiscarded", warning.EventId.Name);
        Assert.Equal(count, warning.Value("Count"));
        Assert.Equal(nameof(ItemsDbContext), warning.Value("ContextType"));
    }
}
