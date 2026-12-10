using System.Text;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests;

public sealed class SavepointTests(EfPostgreSqlFixture postgres)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Rollback_to_savepoint_drops_messages_enqueued_after_it_and_keeps_earlier_ones()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await EnqueueAndSaveAsync(context, "e1");
            await transaction.CreateSavepointAsync("a", Ct);
            await EnqueueAndSaveAsync(context, "e2");

            await transaction.RollbackToSavepointAsync("a", Ct);
            Assert.Equal(["e1"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Equal(["e1"], await schema.ItemNamesAsync());
        Assert.Equal(["e1"], await schema.OutboxPayloadsAsync());
    }

    [Fact]
    public async Task Nested_savepoints_rolled_back_innermost_first_keep_messages_enqueued_before_each()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await EnqueueAndSaveAsync(context, "e0");
            await transaction.CreateSavepointAsync("a", Ct);
            await transaction.CreateSavepointAsync("b", Ct);
            await EnqueueAndSaveAsync(context, "e1");

            await transaction.RollbackToSavepointAsync("b", Ct);
            Assert.Equal(["e0"], Payloads(context));

            await EnqueueAndSaveAsync(context, "e2");
            await transaction.RollbackToSavepointAsync("a", Ct);
            Assert.Equal(["e0"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Equal(["e0"], await schema.ItemNamesAsync());
        Assert.Equal(["e0"], await schema.OutboxPayloadsAsync());
    }

    [Fact]
    public async Task Release_of_inner_savepoint_then_rollback_truncates_to_outer_savepoint()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await EnqueueAndSaveAsync(context, "e0");
            await transaction.CreateSavepointAsync("a", Ct);
            await EnqueueAndSaveAsync(context, "e1");
            await transaction.CreateSavepointAsync("b", Ct);
            await EnqueueAndSaveAsync(context, "e2");

            await transaction.ReleaseSavepointAsync("b", Ct);
            Assert.Equal(["e0", "e1", "e2"], Payloads(context));

            await transaction.RollbackToSavepointAsync("a", Ct);
            Assert.Equal(["e0"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Equal(["e0"], await schema.ItemNamesAsync());
        Assert.Equal(["e0"], await schema.OutboxPayloadsAsync());
    }

    [Fact]
    public async Task Failed_save_inside_user_transaction_keeps_all_messages()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await EnqueueAndSaveAsync(context, "dup");

            context.EnqueueOutbox(OutboxMessage.Create("k", "before-failed-save"));
            context.Items.Add(new Item { Name = "dup" });
            await Assert.ThrowsAsync<DbUpdateException>(() => context.SaveChangesAsync(Ct));
            context.ChangeTracker.Clear();
            Assert.Equal(["dup", "before-failed-save"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Equal(["dup"], await schema.ItemNamesAsync());
        Assert.Equal(["dup", "before-failed-save"], await schema.OutboxPayloadsAsync());
    }

    // Req 3 AC8 limit: savepoint events carry no name, so rollback truncates to the most recent live savepoint.
    [Fact]
    public async Task Rollback_to_older_savepoint_with_later_live_ones_keeps_later_messages()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await transaction.CreateSavepointAsync("a", Ct);
            await EnqueueAndSaveAsync(context, "e1");
            await transaction.CreateSavepointAsync("b", Ct);
            await EnqueueAndSaveAsync(context, "e2");

            await transaction.RollbackToSavepointAsync("a", Ct);
            Assert.Equal(["e1"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Empty(await schema.ItemNamesAsync());
        Assert.Equal(["e1"], await schema.OutboxPayloadsAsync());
    }

    private static async Task EnqueueAndSaveAsync(ItemsDbContext context, string name)
    {
        context.EnqueueOutbox(OutboxMessage.Create("k", name));
        context.Items.Add(new Item { Name = name });
        await context.SaveChangesAsync(Ct);
        context.ChangeTracker.Clear();
    }

    private static List<string> Payloads(DbContext context) =>
        Assert.IsType<OutboxQueue>(OutboxQueue.Find(context)).Messages
            .Select(m => Encoding.UTF8.GetString(m.Payload.Span))
            .ToList();
}
