using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Logging;

namespace Pernix.OutboxRelay.Client.EntityFrameworkCore;

internal sealed class OutboxQueue : IResettableService, IDisposable
{
    private const string LoggerCategory = "Pernix.OutboxRelay.Client.EntityFrameworkCore.OutboxQueue";

    private readonly List<OutboxMessage> messages = [];
    private readonly IDbContextOptions options;
    private readonly ICurrentDbContext currentContext;
    private readonly ILoggerFactory loggerFactory;

    private Guid boundTxId;
    private bool boundIsUsed;
    private DbTransaction? boundDbTransaction;
    private Guid poisonedTxId;
    private Guid pendingTxId;
    private int pendingCount;
    private List<int>? savepoints;
    private IExecutionStrategy? executionStrategy;

    public OutboxQueue(IDbContextOptions options, ICurrentDbContext currentContext, ILoggerFactory loggerFactory)
    {
        this.options = options;
        this.currentContext = currentContext;
        this.loggerFactory = loggerFactory;
    }

    public IReadOnlyList<OutboxMessage> Messages => messages;

    public int Count => messages.Count;

    public Guid BoundTransactionId => boundTxId;

    // Savepoint events raised inside SaveChanges are EF's own and are ignored.
    public bool InSave { get; set; }

    public static OutboxQueue? Find(DbContext? context) =>
        context is null
            ? null
            : ((IInfrastructure<IServiceProvider>)context).Instance.GetService(typeof(OutboxQueue)) as OutboxQueue;

    public void Enqueue(DatabaseFacade database, OutboxMessage message)
    {
        var current = database.CurrentTransaction;

        if (current is null && IsConfiguredToRetry(database))
        {
            throw new InvalidOperationException(OutboxErrors.RetryingStrategyWithoutTransaction);
        }

        Sync(current);
        ThrowIfBypassed(current);

        if (current is not null && boundIsUsed)
        {
            throw new InvalidOperationException(OutboxErrors.UsedTransaction);
        }

        messages.Add(message);

        if (current is not null && boundTxId == Guid.Empty)
        {
            boundTxId = current.TransactionId;
            boundDbTransaction = current.GetDbTransaction();
        }
    }

    public void Sync(IDbContextTransaction? current)
    {
        if (boundTxId != Guid.Empty && (current is null || current.TransactionId != boundTxId))
        {
            Discard(messages.Count);
            ClearMessages();
            Unbind();
        }

        if (pendingTxId != Guid.Empty && (current is null || current.TransactionId != pendingTxId))
        {
            Discard(pendingCount);
            ResetPending();
        }
    }

    public void ThrowIfBypassed(IDbContextTransaction? current)
    {
        if (current is not null)
        {
            ThrowIfBypassed(current.TransactionId);
        }
    }

    public void ThrowIfBypassed(Guid transactionId)
    {
        if (DiscardIfBypassed(transactionId))
        {
            throw new InvalidOperationException(OutboxErrors.BypassedCommit);
        }
    }

    public void Bind(Guid transactionId, DbTransaction transaction, bool used)
    {
        boundTxId = transactionId;
        boundDbTransaction = transaction;
        boundIsUsed = used;
        poisonedTxId = Guid.Empty;
    }

    public bool IsPoisoned(Guid transactionId) => poisonedTxId != Guid.Empty && poisonedTxId == transactionId;

    public void Poison(Guid transactionId)
    {
        poisonedTxId = transactionId;
        ClearMessages();
    }

    public void RecordPending(Guid transactionId, int count)
    {
        pendingTxId = transactionId;
        pendingCount = count;
    }

    public void ResetPending()
    {
        pendingTxId = Guid.Empty;
        pendingCount = 0;
    }

    public void Committed()
    {
        ResetPending();
        savepoints?.Clear();
        InSave = false;
    }

    public void RollBack(Guid transactionId)
    {
        DiscardIfBypassed(transactionId);
        ClearMessages();
        Unbind();
        ResetPending();
    }

    public void Clear() => ClearMessages();

    public void SavepointCreated()
    {
        if (!InSave)
        {
            (savepoints ??= []).Add(messages.Count);
        }
    }

    public void RolledBackToSavepoint()
    {
        if (InSave || savepoints is not { Count: > 0 })
        {
            return;
        }

        var length = savepoints[^1];
        if (length < messages.Count)
        {
            messages.RemoveRange(length, messages.Count - length);
        }
    }

    public void SavepointReleased()
    {
        if (!InSave && savepoints is { Count: > 0 })
        {
            savepoints.RemoveAt(savepoints.Count - 1);
        }
    }

    public void ResetState()
    {
        Discard(messages.Count);
        ClearMessages();
        Unbind();
        poisonedTxId = Guid.Empty;
        ResetPending();
    }

    public Task ResetStateAsync(CancellationToken cancellationToken = default)
    {
        ResetState();
        return Task.CompletedTask;
    }

    public void Dispose() => ResetState();

    // EF suspends ExecutionStrategy.RetriesOnFailure inside ExecuteAsync, so MaxRetryCount is read instead.
    private bool IsConfiguredToRetry(DatabaseFacade database)
    {
        executionStrategy ??= database.CreateExecutionStrategy();
        return executionStrategy is ExecutionStrategy strategy
            ? strategy.MaxRetryCount > 0
            : executionStrategy.RetriesOnFailure;
    }

    private bool DiscardIfBypassed(Guid transactionId)
    {
        if (messages.Count == 0
            || transactionId != boundTxId
            || boundDbTransaction is null
            || !DbTransactionState.IsCompleted(boundDbTransaction))
        {
            return false;
        }

        Discard(messages.Count);
        ClearMessages();
        Unbind();
        return true;
    }

    private void ClearMessages()
    {
        messages.Clear();
        savepoints?.Clear();
    }

    private void Unbind()
    {
        boundTxId = Guid.Empty;
        boundIsUsed = false;
        boundDbTransaction = null;
        InSave = false;
    }

    private void Discard(int count)
    {
        if (count == 0)
        {
            return;
        }

        var table = options.FindExtension<OutboxOptionsExtension>()?.Table.ToString() ?? string.Empty;
        OutboxLog.Discarded(loggerFactory.CreateLogger(LoggerCategory), count, table, currentContext.Context.GetType().Name, null);
    }
}
