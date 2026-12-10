using System.Data.Common;
using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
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

    // Req 3 AC4: EF creates, rolls back and releases its own savepoint inside the failed save. A message enqueued
    // after EF's savepoint (here from a command interceptor) would be dropped by that rollback if it were tracked.
    [Fact]
    public async Task Failed_save_inside_user_transaction_keeps_all_messages()
    {
        var schema = await postgres.CreateSchemaAsync();
        var enqueueOnInsert = new EnqueueOnInsertInterceptor("during-failed-save");
        var options = schema.Configure(new DbContextOptionsBuilder<ItemsDbContext>()).AddInterceptors(enqueueOnInsert).Options;

        await using (var context = new ItemsDbContext((DbContextOptions<ItemsDbContext>)options))
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await EnqueueAndSaveAsync(context, "dup");
            await transaction.CreateSavepointAsync("a", Ct);

            context.EnqueueOutbox(OutboxMessage.Create("k", "before-failed-save"));
            context.Items.Add(new Item { Name = "other" });
            context.Items.Add(new Item { Name = "dup" });
            enqueueOnInsert.Armed = true;
            await Assert.ThrowsAsync<DbUpdateException>(() => context.SaveChangesAsync(Ct));
            context.ChangeTracker.Clear();
            Assert.False(enqueueOnInsert.Armed);
            Assert.Equal(["dup", "before-failed-save", "during-failed-save"], Payloads(context));

            await transaction.RollbackToSavepointAsync("a", Ct);
            Assert.Equal(["dup"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Equal(["dup"], await schema.ItemNamesAsync());
        Assert.Equal(["dup"], await schema.OutboxPayloadsAsync());
    }

    // Req 3 AC7 limit (ruling O1): with a message enqueued between nested savepoints, rolling back the inner one
    // leaves it live, so the outer rollback truncates to the inner length and keeps that message (extra send, none lost).
    [Fact]
    public async Task Outer_rollback_after_inner_rollback_keeps_message_enqueued_between_savepoints_known_limit()
    {
        var schema = await postgres.CreateSchemaAsync();

        await using (var context = schema.CreateContext())
        {
            await using var transaction = await context.Database.BeginTransactionAsync(Ct);
            await transaction.CreateSavepointAsync("a", Ct);
            await EnqueueAndSaveAsync(context, "m1");
            await transaction.CreateSavepointAsync("b", Ct);
            await EnqueueAndSaveAsync(context, "m2");

            await transaction.RollbackToSavepointAsync("b", Ct);
            Assert.Equal(["m1"], Payloads(context));

            await transaction.RollbackToSavepointAsync("a", Ct);
            Assert.Equal(["m1"], Payloads(context));

            await transaction.CommitAsync(Ct);
        }

        Assert.Empty(await schema.ItemNamesAsync());
        Assert.Equal(["m1"], await schema.OutboxPayloadsAsync());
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

    private sealed class EnqueueOnInsertInterceptor(string payload) : DbCommandInterceptor
    {
        public bool Armed { get; set; }

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<DbDataReader> result,
            CancellationToken cancellationToken = default)
        {
            if (Armed && command.CommandText.Contains("INSERT", StringComparison.Ordinal))
            {
                Armed = false;
                eventData.Context!.EnqueueOutbox(OutboxMessage.Create("k", payload));
            }

            return ValueTask.FromResult(result);
        }
    }
}
