using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore;

/// <summary>Publishes outbox messages in the current EF transaction of a <see cref="DbContext"/>.</summary>
public static class OutboxPublisherDbContextExtensions
{
    /// <summary>Writes <paramref name="message"/> in <c>context.Database.CurrentTransaction</c>.</summary>
    /// <remarks>
    /// <para>
    /// Does not need <c>UseOutbox</c>, never queues and never writes queued messages. When the context has an outbox
    /// queue, a transaction holding queued messages that was completed outside EF throws
    /// <see cref="InvalidOperationException"/> first, and the queued messages are discarded with Warning
    /// <c>OutboxMessagesDiscarded</c>. Call it after the business writes, so the outbox row is the transaction's
    /// last write. Use it for writes an EF commit does not see (<c>Database.UseTransaction</c>, a transaction
    /// committed on its <c>DbTransaction</c>): call it before completing such a transaction outside EF.
    /// </para>
    /// <para>
    /// The check misses a raw <c>COMMIT</c> followed by a new transaction on the same connection passed to
    /// <c>Database.UseTransaction</c> when the provider returns the same <c>DbTransaction</c> instance (Npgsql). The
    /// write then goes to the new transaction. See <c>pernix-architecture/adr/0001-transactional-row-writer-pattern.md</c>,
    /// "Amendment (2026-12-09): precise limits of the EF clarification", bullet "Rebinding after a raw commit is not
    /// detected".
    /// </para>
    /// <para>
    /// Inside a <c>TransactionScope</c>, use <c>IOutboxPublisher.PublishEnlistedAsync(context.Database.GetDbConnection(), ...)</c>.
    /// </para>
    /// </remarks>
    /// <param name="publisher">The publisher that writes the message.</param>
    /// <param name="context">The context whose current transaction receives the row.</param>
    /// <param name="message">The message to write.</param>
    /// <param name="ct">Cancels the write.</param>
    /// <returns>A task that completes when the row is written.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="publisher"/> or <paramref name="context"/> is null.</exception>
    /// <exception cref="InvalidOperationException">
    /// The context has no current EF transaction, or its current transaction holds queued outbox messages and was
    /// completed outside EF (the queued messages are discarded). Nothing is written.
    /// </exception>
    public static Task PublishAsync(this IOutboxPublisher publisher, DbContext context, OutboxMessage message, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(context);

        return publisher.PublishAsync(CurrentTransaction(context).GetDbTransaction(), message, ct);
    }

    /// <summary>Writes <paramref name="messages"/> in <c>context.Database.CurrentTransaction</c> with one batch.</summary>
    /// <remarks>
    /// <para>
    /// Does not need <c>UseOutbox</c>, never queues and never writes queued messages. When the context has an outbox
    /// queue, a transaction holding queued messages that was completed outside EF throws
    /// <see cref="InvalidOperationException"/> first, and the queued messages are discarded with Warning
    /// <c>OutboxMessagesDiscarded</c>. Call it after the business writes, so the outbox rows are the transaction's
    /// last writes. Use it for writes an EF commit does not see (<c>Database.UseTransaction</c>, a transaction
    /// committed on its <c>DbTransaction</c>): call it before completing such a transaction outside EF.
    /// </para>
    /// <para>
    /// The check misses a raw <c>COMMIT</c> followed by a new transaction on the same connection passed to
    /// <c>Database.UseTransaction</c> when the provider returns the same <c>DbTransaction</c> instance (Npgsql). The
    /// write then goes to the new transaction. See <c>pernix-architecture/adr/0001-transactional-row-writer-pattern.md</c>,
    /// "Amendment (2026-12-09): precise limits of the EF clarification", bullet "Rebinding after a raw commit is not
    /// detected".
    /// </para>
    /// <para>
    /// Inside a <c>TransactionScope</c>, use <c>IOutboxPublisher.PublishEnlistedAsync(context.Database.GetDbConnection(), ...)</c>.
    /// </para>
    /// </remarks>
    /// <param name="publisher">The publisher that writes the messages.</param>
    /// <param name="context">The context whose current transaction receives the rows.</param>
    /// <param name="messages">The messages to write, in order.</param>
    /// <param name="ct">Cancels the write.</param>
    /// <returns>A task that completes when the rows are written.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="publisher"/>, <paramref name="context"/> or <paramref name="messages"/> is null.</exception>
    /// <exception cref="InvalidOperationException">
    /// The context has no current EF transaction, or its current transaction holds queued outbox messages and was
    /// completed outside EF (the queued messages are discarded). Nothing is written.
    /// </exception>
    public static Task PublishAsync(this IOutboxPublisher publisher, DbContext context, IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(messages);

        return publisher.PublishAsync(CurrentTransaction(context).GetDbTransaction(), messages, ct);
    }

    private static IDbContextTransaction CurrentTransaction(DbContext context)
    {
        var current = context.Database.CurrentTransaction ?? throw new InvalidOperationException(OutboxErrors.NoCurrentTransaction);
        OutboxQueue.Find(context)?.ThrowIfBypassed(current);
        return current;
    }
}
