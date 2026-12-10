# 0021. Detect bypassed commits and truncate on savepoint rollback in the EF outbox queue

**Status:** Accepted
**Date:** 2026-12-10
**Deciders:** Apostolos Stephanou
**Related specs:** [2026-12-10-ef-bypassed-commit](../specs/2026-12-10-ef-bypassed-commit/)

## Context

`Pernix.OutboxRelay.Client.EntityFrameworkCore` queues outbox messages per `DbContext` and writes them in `TransactionCommitting[Async]`. [ADR 0008](./0008-producer-client-packages.md) Requirement 13 left loss case L7 (writes committed outside EF's view) "covered by O15 and the Warning". `pernix-architecture/adr/0001-transactional-row-writer-pattern.md` point 4, "Clarification (2026-12-08): EF-invisible commits and savepoints" and "Amendment (2026-12-09): precise limits of the EF clarification", set what an EF row writer must detect, what it cannot, and how savepoints behave.

Client 1.0.0 fell short of that:

- The queue bound only the EF `TransactionId`, not its `DbTransaction`, so it could not tell that the transaction was completed. A commit outside EF while EF still held the transaction (`GetDbTransaction().Commit()`, raw SQL `COMMIT`) kept the queue silently. The next `CommitAsync` failed with CE3 `The transaction is completed.`, or a later dispose dropped the queue with Warning `OutboxMessagesDiscarded`. The business writes were already committed, so the messages were lost.
- No savepoint event was handled. A rollback to a savepoint kept the messages enqueued after it, so rolled-back work was sent.
- `TransactionUsed` dropped and unbound a live queue even while EF still held a transaction, although EF throws its own error right after that event.
- An EF rollback after a bypassed commit cleared the queue silently.

`pernix-audit-trail` (`Pernix.AuditTrail.EntityFrameworkCore`: `AuditQueue`, `AuditTrailInterceptor`, `DbTransactionState`, design `docs/specs/2026-12-08-efcore-integration/` D4, D5, D7, D8, D9) already implements ADR 0001's rules for its own queue.

Constraints:

- `docs/product.md` "At least once, never lost": a loss that cannot be prevented is reported loudly at the next chance. Principle 5: the residual gap is documented with exact cases.
- [ADR 0005](./0005-allocation-conscious-hot-path.md) and Principle 4: no allocation on the enqueue, save or commit path when nothing is bypassed and no savepoint is used.
- Principle 3 and ADR 0001 Decision: no `Pernix.*` package reference between products.
- The EF package stays provider-neutral. Public API unchanged.

Provider facts pinned in `EfBehaviourPinTests` (Npgsql 10 and the floor Npgsql 8.0.5 with EF 8.0.10):

- After `GetDbTransaction().Commit()` or raw SQL `COMMIT` while EF holds the transaction, `DbTransaction.Connection` stays non-null and reading `IsolationLevel` throws `InvalidOperationException`.
- User savepoints raise `CreatedSavepoint`, `RolledBackToSavepoint` and `ReleasedSavepoint` with the bound `TransactionId` and no savepoint name. A failed `SaveChanges` inside a user transaction raises only EF's own savepoint events, inside the save.

## Decision

The EF queue binds the `DbTransaction` with its id, throws E9 at the next EF-visible use when that transaction was completed outside EF, only logs the Warning on rollback and dispose paths, and truncates queued messages on savepoint rollback by a last-in, first-out length stack, with logic copied from the audit trail and the outbox error style kept.

- **D1. Bound transaction and provider-neutral probe.** The queue binds `TransactionId` and the `DbTransaction` at `TransactionStarted[Async]`, or at the first enqueue under a current EF transaction, and drops both on every unbind. Internal `DbTransactionState.IsCompleted` returns completed when `Connection` is null or reading `IsolationLevel` throws `InvalidOperationException` or `ObjectDisposedException`. Other exception types propagate. The probe runs only when the queue is non-empty and `CurrentTransaction.TransactionId` equals the bound id, and allocates nothing.
- **D2. E9 at four EF-visible points.** A bypassed commit is a completed bound transaction while `Database.CurrentTransaction.TransactionId` still equals the bound id. With a non-empty queue, the package logs Warning `OutboxMessagesDiscarded` once, clears the queue, unbinds and throws `InvalidOperationException` with `OutboxErrors.BypassedCommit` (E9), before any SQL of that operation, at:
  1. `SaveChanges[Async]`, in `SavingChanges[Async]`. Nothing is saved.
  2. `EnqueueOutbox` and `IOutboxQueue<TContext>.Enqueue` (facade and route-scoped), before the message is added.
  3. `PublishAsync(DbContext, …)` (both overloads), when the context has an outbox queue and a current transaction, before the publisher is called. Without `UseOutbox` and with no current transaction (E7) behaviour is unchanged.
  4. `Commit[Async]`, in `TransactionCommitting[Async]` with the event's `TransactionId`, before E5 (poisoned) and E3 (sync commit with queue). The provider commit is not called.

  Existing guards that run before the queue is read (E8 at enqueue, E7 at `PublishAsync`) stay first. E9 then precedes E2, E4, E5 and E3. The Warning is logged before the throw (audit design D9).
- **D3. Rollback and dispose log the Warning only.** An EF `Rollback[Async]` of a bound transaction that was completed outside EF logs the Warning and clears, then lets the provider's own completed-transaction error surface. Once EF disposed the transaction (`CurrentTransaction` null), the next use or context dispose logs the Warning only, because that state cannot be told apart from dispose without commit (ADR 0001 Amendment). The package never throws from a rollback or dispose path, since that would hide the original error (audit design D7). Outbox 1.0.0 rollback semantics are kept otherwise: no poison on rollback, no pending-count change.
- **D4. Savepoints by a LIFO length stack.** Outside `SaveChanges` and for the bound transaction only, `CreatedSavepoint[Async]` pushes the queue length, `RolledBackToSavepoint[Async]` truncates to the top length and keeps the entry (SQL keeps the savepoint), and `ReleasedSavepoint[Async]` pops. Savepoint events between `SavingChanges[Async]` and `SavedChanges[Async]`, `SaveChangesFailed[Async]` or `SaveChangesCanceled[Async]` are EF's own and ignored, so a failed save in a user transaction keeps every queued message. The stack clears with the queue and on commit, rollback, unbind and reset, and is allocated on the first savepoint only. EF savepoint events carry no name (ADR 0001 Amendment), so tracking is by order. Limits, both extra sends and never a loss:
  - A rollback to an older named savepoint while later savepoints are live truncates to the most recent live savepoint's length, so later messages are kept.
  - A rollback keeps its savepoint live, so rolling back to an inner savepoint and then to an outer one keeps the messages enqueued between them unless the inner savepoint was released first (foreman ruling 2026-12-10 on Req 3 AC7).
- **D5. The same-connection rebind is not detected.** Raw `COMMIT`, then a new `DbTransaction` on the same connection passed to `Database.UseTransaction`: Npgsql returns the same transaction instance, EF treats the call as a no-op with no event, and the probe sees a live transaction. `CommitAsync` writes the queue in the new transaction, not in the one that committed the business rows. A provider-specific check is out of scope (ADR 0001 Amendment, "Rebinding after a raw commit is not detected"). A test pins the gap. The documented fix is `PublishAsync(DbContext, …)` before completing the transaction outside EF.
- **D6. `UseTransaction` while EF holds a transaction keeps the queue.** EF raises `TransactionUsed` with a current transaction only for another connection's `DbTransaction` and then throws its own "not associated with the current connection" error. The handler returns before any queue access, so the queue and its binding survive and detection resumes at the next EF-visible use. This diverges from the audit trail `Used`, which runs its bypass and enqueue checks there and would mask EF's error. With no current transaction behaviour is unchanged (E4 when the queue is non-empty, else bind).
- **D7. Plain `InvalidOperationException` with an `OutboxErrors` constant.** E9 follows E1 to E8: no new exception type, no `Reason` enum. The outbox error style is kept, and the audit trail's typed exception is not copied, so the two products differ in how a caller tells the error apart. The message names the cause and the fix and carries no key, payload or header value: `The EF transaction holding queued outbox messages was completed outside EF, for example by GetDbTransaction().Commit(), so its business writes may have committed without them. The queued messages were discarded. Commit with CommitAsync, or publish with IOutboxPublisher.PublishAsync(DbContext, ...) before completing the transaction outside EF.`
- **D8. Copy, not reference.** `DbTransactionState`, the queue fields and methods and the interceptor handlers are copied from `pernix-audit-trail` into outbox internal types, adapted to the outbox error style and names (ADR 0001 Decision, Principle 3). No `Pernix.*` package reference is added.
- **D9. The Warning names the context type.** `OutboxMessagesDiscarded` keeps event id 1, `{Count}` and `{OutboxTable}`, and adds `{ContextType}`, the `DbContext` `Type.Name`, per ADR 0001 Amendment "the count and the context type". The type name is read only when the Warning is logged. Template: `Discarded {Count} queued outbox messages for outbox table {OutboxTable} in DbContext {ContextType}. The context was disposed or returned to the pool, or its EF transaction ended without CommitAsync or a rollback through EF.`

This refines ADR 0008 Requirement 13 loss case L7, "covered by O15 and the Warning": while EF still holds the transaction, a commit outside EF is now caught by E9 at the next EF-visible use. The Warning remains the only signal once EF disposed the transaction, and the rebind gap (D5) remains undetected. ADR 0008 is unchanged.

Floor behaviour (design R1): the completion pins run on the floor (EF 8.0.10, Npgsql 8.0.5) through the shared `EfBehaviourPinTests` and pass, so detection is the same on the floor and no floor-specific fallback to CE3 or the Warning applies.

## Alternatives considered

- **Reference `Pernix.AuditTrail.EntityFrameworkCore`** — couples two products' release lines and breaks Principle 3 and the ADR 0001 Decision to copy the pattern.
- **A typed exception or `Reason` enum, as the audit trail has** — a new public type and a second error style beside E1 to E8. The outbox keeps plain `InvalidOperationException` plus `OutboxErrors`.
- **Throw on rollback or dispose after a bypassed commit** — hides the original error that caused the rollback, and a dispose-time throw breaks `await using` (audit design D7).
- **Detect at `BeginTransaction[Async]` or `UseTransaction[Async]` while EF holds a transaction** — EF raises its own error first (ADR 0001 Amendment). Detection at the next EF-visible use is enough.
- **Detect after EF disposed the transaction** — indistinguishable from dispose without commit. Warning only.
- **Provider-specific check for the same-connection rebind** — the EF package stays provider-neutral. Documented and pinned instead.
- **Track savepoints by name** — EF savepoint events carry no name.
- **Keep the 1.0.0 savepoint behaviour (no truncation)** — sends messages for rolled-back work, which ADR 0001 Clarification rules out.
- **Copy the audit trail `Used` as is** — throws E4 or E9 inside `TransactionUsed` and masks EF's own error.
- **Poison the transaction on rollback, as the audit trail does** — not named by ADR 0001 clarifications, its own change if wanted.

## Consequences

- **New throw E9** at four EF-visible points where 1.0.0 lost messages silently or threw CE3, and where sync `Commit()` threw E3. Callers see the loss at once, with nothing saved, queued or committed by the failing call.
- **Rollback to a savepoint drops later messages.** Within the D4 limits a rollback can still keep messages, so extra sends stay possible and none are lost.
- **`UseTransaction` while EF holds a transaction no longer drops the queue.**
- **Log text change.** `OutboxMessagesDiscarded` gains `{ContextType}` and its message changes. Event id and name are unchanged. Log queries keyed on the message text must be updated.
- **Remaining loss cases** stay those ADR 0001 names: commits EF never sees (`GetDbTransaction().Commit()` or raw `COMMIT` followed by EF disposing the transaction, `ExecuteUpdate`/`ExecuteDelete` outside an EF transaction, ambient `TransactionScope` with no `SaveChanges` after the enqueue), reported by the Warning where seen, and the undetected rebind (D5). `docs/client-packages.md` lists them.
- No public API change, no schema, relay, `Pernix.OutboxRelay.Client` or `Client.PostgreSql` change. Release `client/v1.1.0` (minor, ADR 0013 tag only), notes in `docs/client-packages.md` § Compatibility and versioning.
- No allocation on the enqueue, save or commit path without a bypass or savepoint (`EmptyQueueAllocationTests`).
- The queue holds a `DbTransaction` reference while bound, released on every unbind.
