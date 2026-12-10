using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore;

internal sealed class OutboxInterceptor : ISaveChangesInterceptor, IDbTransactionInterceptor
{
    private readonly IOutboxPublisher publisher;

    public OutboxInterceptor(IOutboxPublisher publisher)
    {
        this.publisher = publisher;
    }

    public InterceptionResult<int> SavingChanges(DbContextEventData eventData, InterceptionResult<int> result)
    {
        Guard(eventData.Context);
        return result;
    }

    public ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        Guard(eventData.Context);
        return new ValueTask<InterceptionResult<int>>(result);
    }

    public int SavedChanges(SaveChangesCompletedEventData eventData, int result)
    {
        EndSave(eventData.Context);
        return result;
    }

    public ValueTask<int> SavedChangesAsync(SaveChangesCompletedEventData eventData, int result, CancellationToken cancellationToken = default)
    {
        EndSave(eventData.Context);
        return new ValueTask<int>(result);
    }

    public void SaveChangesFailed(DbContextErrorEventData eventData) => EndSave(eventData.Context);

    public Task SaveChangesFailedAsync(DbContextErrorEventData eventData, CancellationToken cancellationToken = default)
    {
        EndSave(eventData.Context);
        return Task.CompletedTask;
    }

    public void SaveChangesCanceled(DbContextEventData eventData) => EndSave(eventData.Context);

    public Task SaveChangesCanceledAsync(DbContextEventData eventData, CancellationToken cancellationToken = default)
    {
        EndSave(eventData.Context);
        return Task.CompletedTask;
    }

    public DbTransaction TransactionStarted(DbConnection connection, TransactionEndEventData eventData, DbTransaction result)
    {
        Started(eventData, result);
        return result;
    }

    public ValueTask<DbTransaction> TransactionStartedAsync(
        DbConnection connection,
        TransactionEndEventData eventData,
        DbTransaction result,
        CancellationToken cancellationToken = default)
    {
        Started(eventData, result);
        return new ValueTask<DbTransaction>(result);
    }

    public DbTransaction TransactionUsed(DbConnection connection, TransactionEventData eventData, DbTransaction result)
    {
        Used(eventData, result);
        return result;
    }

    public ValueTask<DbTransaction> TransactionUsedAsync(
        DbConnection connection,
        TransactionEventData eventData,
        DbTransaction result,
        CancellationToken cancellationToken = default)
    {
        Used(eventData, result);
        return new ValueTask<DbTransaction>(result);
    }

    public InterceptionResult TransactionCommitting(DbTransaction transaction, TransactionEventData eventData, InterceptionResult result)
    {
        var queue = OutboxQueue.Find(eventData.Context);
        if (queue is null)
        {
            return result;
        }

        CheckCommit(queue, eventData.TransactionId);

        if (queue.Count > 0)
        {
            throw new InvalidOperationException(OutboxErrors.SyncCommit);
        }

        return result;
    }

    public ValueTask<InterceptionResult> TransactionCommittingAsync(
        DbTransaction transaction,
        TransactionEventData eventData,
        InterceptionResult result,
        CancellationToken cancellationToken = default)
    {
        var queue = OutboxQueue.Find(eventData.Context);
        if (queue is null)
        {
            return new ValueTask<InterceptionResult>(result);
        }

        CheckCommit(queue, eventData.TransactionId);

        if (queue.Count == 0)
        {
            return new ValueTask<InterceptionResult>(result);
        }

        return FlushAsync(queue, transaction, eventData.TransactionId, result, cancellationToken);
    }

    public void TransactionCommitted(DbTransaction transaction, TransactionEndEventData eventData) =>
        OutboxQueue.Find(eventData.Context)?.Committed();

    public Task TransactionCommittedAsync(
        DbTransaction transaction,
        TransactionEndEventData eventData,
        CancellationToken cancellationToken = default)
    {
        OutboxQueue.Find(eventData.Context)?.Committed();
        return Task.CompletedTask;
    }

    public InterceptionResult TransactionRollingBack(DbTransaction transaction, TransactionEventData eventData, InterceptionResult result)
    {
        OutboxQueue.Find(eventData.Context)?.RollBack(eventData.TransactionId);
        return result;
    }

    public ValueTask<InterceptionResult> TransactionRollingBackAsync(
        DbTransaction transaction,
        TransactionEventData eventData,
        InterceptionResult result,
        CancellationToken cancellationToken = default)
    {
        OutboxQueue.Find(eventData.Context)?.RollBack(eventData.TransactionId);
        return new ValueTask<InterceptionResult>(result);
    }

    public void CreatedSavepoint(DbTransaction transaction, TransactionEventData eventData) =>
        BoundQueue(eventData)?.SavepointCreated();

    public Task CreatedSavepointAsync(DbTransaction transaction, TransactionEventData eventData, CancellationToken cancellationToken = default)
    {
        BoundQueue(eventData)?.SavepointCreated();
        return Task.CompletedTask;
    }

    public void RolledBackToSavepoint(DbTransaction transaction, TransactionEventData eventData) =>
        BoundQueue(eventData)?.RolledBackToSavepoint();

    public Task RolledBackToSavepointAsync(DbTransaction transaction, TransactionEventData eventData, CancellationToken cancellationToken = default)
    {
        BoundQueue(eventData)?.RolledBackToSavepoint();
        return Task.CompletedTask;
    }

    public void ReleasedSavepoint(DbTransaction transaction, TransactionEventData eventData) =>
        BoundQueue(eventData)?.SavepointReleased();

    public Task ReleasedSavepointAsync(DbTransaction transaction, TransactionEventData eventData, CancellationToken cancellationToken = default)
    {
        BoundQueue(eventData)?.SavepointReleased();
        return Task.CompletedTask;
    }

    private static void Guard(DbContext? context)
    {
        var queue = OutboxQueue.Find(context);
        if (queue is null)
        {
            return;
        }

        var current = context!.Database.CurrentTransaction;
        queue.Sync(current);
        queue.ThrowIfBypassed(current);
        if (queue.Count > 0 && current is null)
        {
            throw new InvalidOperationException(OutboxErrors.NoTransactionAtSave);
        }

        queue.InSave = true;
    }

    private static void EndSave(DbContext? context)
    {
        var queue = OutboxQueue.Find(context);
        if (queue is not null)
        {
            queue.InSave = false;
        }
    }

    // CurrentTransaction is not yet assigned here, and any bound transaction has ended.
    private static void Started(TransactionEndEventData eventData, DbTransaction transaction)
    {
        var queue = OutboxQueue.Find(eventData.Context);
        if (queue is null)
        {
            return;
        }

        queue.Sync(null);
        queue.Bind(eventData.TransactionId, transaction, used: false);
    }

    // CurrentTransaction still set: EF throws its own error after this event, so the queue and binding stay untouched.
    private static void Used(TransactionEventData eventData, DbTransaction transaction)
    {
        if (eventData.Context?.Database.CurrentTransaction is not null)
        {
            return;
        }

        var queue = OutboxQueue.Find(eventData.Context);
        if (queue is null)
        {
            return;
        }

        queue.Sync(null);
        if (queue.Count > 0)
        {
            throw new InvalidOperationException(OutboxErrors.UsedTransaction);
        }

        queue.Bind(eventData.TransactionId, transaction, used: true);
    }

    // Bypass before poison, so a bypassed commit is reported as BypassedCommit.
    private static void CheckCommit(OutboxQueue queue, Guid transactionId)
    {
        queue.ThrowIfBypassed(transactionId);

        if (queue.IsPoisoned(transactionId))
        {
            throw new InvalidOperationException(OutboxErrors.PoisonedTransaction);
        }
    }

    private static OutboxQueue? BoundQueue(TransactionEventData eventData)
    {
        var queue = OutboxQueue.Find(eventData.Context);
        return queue is not null && queue.BoundTransactionId == eventData.TransactionId ? queue : null;
    }

    private async ValueTask<InterceptionResult> FlushAsync(
        OutboxQueue queue,
        DbTransaction transaction,
        Guid transactionId,
        InterceptionResult result,
        CancellationToken cancellationToken)
    {
        var count = queue.Count;
        try
        {
            await publisher.PublishAsync(transaction, queue.Messages, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            queue.RecordPending(transactionId, count);
            queue.Poison(transactionId);
            throw;
        }

        queue.RecordPending(transactionId, count);
        queue.Clear();
        return result;
    }
}
