using Microsoft.EntityFrameworkCore;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore;

/// <summary>Queues outbox messages on a <see cref="DbContext"/> configured with <c>UseOutbox</c>.</summary>
public static class OutboxDbContextExtensions
{
    /// <summary>Appends <paramref name="message"/> to this context instance's outbox queue. No database round trip.</summary>
    /// <remarks>
    /// <para>
    /// Commit with <c>CommitAsync</c> on a transaction the context began with <c>Database.BeginTransactionAsync</c>: the
    /// queue is written there, after the business writes. A rollback to a savepoint drops the messages enqueued after
    /// it, and a released savepoint keeps them. Savepoints are tracked by order, not name: a rollback to an older named
    /// savepoint while later savepoints are live keeps the messages enqueued after the most recent live one. A rollback
    /// keeps its savepoint live, so rolling back to an inner savepoint and then to an outer one keeps the messages
    /// enqueued between them unless the inner savepoint was released first. Both cases cause extra sends, never a loss.
    /// After a failed transaction, re-run the unit of work on a fresh context.
    /// </para>
    /// <para>
    /// A commit EF never sees (<c>GetDbTransaction().Commit()</c>, raw SQL <c>COMMIT</c>) can commit the business
    /// writes without the queue. While EF still holds that transaction, the next <c>SaveChanges[Async]</c>, enqueue,
    /// <c>IOutboxPublisher.PublishAsync(DbContext, ...)</c> or <c>Commit[Async]</c> discards the queued messages with
    /// Warning <c>OutboxMessagesDiscarded</c> and throws <see cref="InvalidOperationException"/>. Once EF disposed the
    /// transaction, only the Warning is logged. A raw <c>COMMIT</c> followed by a new transaction on the same connection
    /// passed to <c>Database.UseTransaction</c> is not detected when the provider returns the same <c>DbTransaction</c>
    /// instance (Npgsql): the queue is written in the new transaction. Before completing a transaction outside EF,
    /// publish with <c>IOutboxPublisher.PublishAsync(DbContext, ...)</c> instead. See
    /// <c>pernix-architecture/adr/0001-transactional-row-writer-pattern.md</c>, "Clarification (2026-12-08): EF-invisible
    /// commits and savepoints" and "Amendment (2026-12-09): precise limits of the EF clarification", bullet "Rebinding
    /// after a raw commit is not detected".
    /// </para>
    /// <para>
    /// Under <c>Database.UseTransaction</c>, inside a <c>TransactionScope</c>, or for <c>ExecuteUpdate</c> or raw SQL
    /// committed outside an EF transaction, use <c>IOutboxPublisher.PublishAsync(DbContext, ...)</c> instead.
    /// </para>
    /// <para>
    /// Under a retrying execution strategy (<c>EnableRetryOnFailure</c> or a custom <c>IExecutionStrategy</c>), enqueue
    /// inside the operation passed to <c>strategy.ExecuteAsync</c>, after <c>BeginTransactionAsync</c>. An enqueue with
    /// no current EF transaction, before <c>BeginTransactionAsync</c> inside that operation or anywhere outside it, throws
    /// <see cref="InvalidOperationException"/> and queues nothing, because a retry could commit the business writes
    /// without the message or write it twice. When a retry runs, the messages of the failed attempt are discarded with
    /// Warning <c>OutboxMessagesDiscarded</c> and the retry writes the messages it enqueues.
    /// </para>
    /// <para>
    /// The queue keeps references to the message's key and payload buffers until the transaction commits or rolls back,
    /// or the queue discards the message. Do not change or reuse those buffers before then.
    /// </para>
    /// </remarks>
    /// <param name="context">The context whose queue receives the message.</param>
    /// <param name="message">The message to queue.</param>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is null.</exception>
    /// <exception cref="InvalidOperationException">
    /// The context was configured without <c>UseOutbox</c>, or its execution strategy retries on failure and it has no
    /// current EF transaction, or its current transaction came from <c>Database.UseTransaction</c>, or its current
    /// transaction was completed outside EF while holding queued messages (the messages are discarded). Nothing is
    /// queued.
    /// </exception>
    public static void EnqueueOutbox(this DbContext context, OutboxMessage message)
    {
        ArgumentNullException.ThrowIfNull(context);

        var queue = OutboxQueue.Find(context) ?? throw new InvalidOperationException(OutboxErrors.NoQueue(context));
        queue.Enqueue(context.Database, message);
    }
}
