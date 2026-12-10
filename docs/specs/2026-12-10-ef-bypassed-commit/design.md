---
status: approved
createdAt: 2026-12-10T13:45:30Z
updatedAt: 2026-12-10T13:47:36Z
approvedAt: 2026-12-10T13:47:36Z
---

# Design: EF queue bypassed-commit detection and savepoint truncation

**Spec ID:** 2026-12-10-ef-bypassed-commit
**Requirements:** [requirements.md](./requirements.md)

## Overview

Change confined to `client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore` (internal types + XML docs), its tests, `docs/client-packages.md`, new ADR 0021. Queue gains bound `DbTransaction`, completion probe, savepoint LIFO stack, in-save flag, context type for Warning. Interceptor gains save-end and savepoint handlers, bypass check at four EF-visible points, `Used` no-op while EF holds a transaction. No public API change.

## Code Reuse Analysis

Copy (no reference, ADR 0001 Decision, Principle 3) from `pernix-audit-trail/src/Pernix.AuditTrail.EntityFrameworkCore` at its current `main`:

| audit-trail source | outbox target | copy mode |
|---|---|---|
| `DbTransactionState.IsCompleted` | new `DbTransactionState.cs` | verbatim, namespace changed |
| `AuditQueue` fields `boundDbTransaction`, `savepoints`, `InSave`, `BoundTransactionId` | `OutboxQueue` | verbatim |
| `AuditQueue.ThrowIfBypassed(×2)`, `DiscardIfBypassed`, `ClearEntries`, `Committed`, `SavepointCreated`, `RolledBackToSavepoint`, `SavepointReleased` | `OutboxQueue` | adapted: throw `new InvalidOperationException(OutboxErrors.BypassedCommit)` (NG1) |
| `AuditQueue.Enqueue` bind-on-first-enqueue | `OutboxQueue.Enqueue` | verbatim logic |
| `AuditQueue.Discard` context type via `ICurrentDbContext` | `OutboxQueue.Discard` | adapted: keeps table arg |
| `AuditTrailInterceptor` `SavedChanges*`, `SaveChangesFailed*`, `SaveChangesCanceled*`, `EndSave`, savepoint handlers, `BoundQueue`, `CheckCommit`, `Started(eventData, result)` | `OutboxInterceptor` | verbatim, renamed types |
| `AuditTrailInterceptor.Used` | `OutboxInterceptor.Used` | **diverges** (D3) |
| `AuditQueue.RollBack` | `OutboxQueue.RollBack(Guid)` | **diverges**: adds `DiscardIfBypassed` only, no poison-on-rollback (NG7) |
| `AuditTrailWriterDbContextExtensions.CurrentTransaction` | `OutboxPublisherDbContextExtensions` private helper | adapted |
| tests `BypassedCommitTests`, `SavepointTests`, `EfBehaviourPinTests` pins | new outbox test classes + shared pin file | adapted to outbox fixtures (`EfPostgreSqlFixture`, `CapturingLoggerProvider`, `CommandCountingInterceptor`) |

Kept unchanged: `Sync`, `Poison`/`IsPoisoned`, `RecordPending`/`ResetPending`, `IsConfiguredToRetry`, `FlushAsync`, `Find`, registration (`OutboxOptionsExtension.ApplyServices`), `OutboxQueueFacade`, `RouteScopedOutboxQueue` (both route through `EnqueueOutbox`, so Req 2 AC3 needs no change there).

### Integration Points
- **EF interceptor pipeline**: `ISaveChangesInterceptor` + `IDbTransactionInterceptor` default members overridden. All exist at floor EF `8.0.10` (`SaveChangesCanceled` since EF 7, savepoint events since EF 5).
- **EF internal service provider**: `OutboxQueue` gets `ICurrentDbContext` (EF scoped service) by constructor injection. No registration change.
- **Publisher**: untouched. E9 throws before `IOutboxPublisher.PublishAsync`.
- **Schema / relay / contract**: none (NG6).

## Architecture

State lives on the per-context `OutboxQueue`. `OutboxInterceptor` stays stateless (`OutboxInterceptorTests.Interceptor_holds_only_the_publisher` unchanged).

```mermaid
flowchart TD
    subgraph EFVisible[EF-visible use]
        SC[SavingChanges*] --> G[Guard]
        EQ[EnqueueOutbox / IOutboxQueue.Enqueue] --> QE[OutboxQueue.Enqueue]
        PA["PublishAsync(DbContext, …)"] --> CT[CurrentTransaction helper]
        CM[TransactionCommitting*] --> CC[CheckCommit]
    end
    G --> S[Sync current]
    QE --> S
    S --> TB[ThrowIfBypassed]
    CT --> TB
    CC --> TB
    TB -->|"Count>0, id == boundTxId, IsCompleted"| W[Discard Warning + clear + unbind]
    W --> E9[[throw E9]]
    TB -->|else| GO[existing path: E2 / E4 / E5 / E3 / flush]
    RB[TransactionRollingBack*] --> DB[DiscardIfBypassed] --> W2[Warning + clear, no throw] --> RBX[RollBack]
    SP[CreatedSavepoint / RolledBackToSavepoint / ReleasedSavepoint] --> BQ{bound id match and not InSave}
    BQ -->|yes| ST[push / truncate / pop]
```

Probe gate (Req 1 AC5, NFR performance): `messages.Count == 0 || transactionId != boundTxId || boundDbTransaction is null` returns before the probe. Probe itself allocates nothing on the live path (`Connection` read, `IsolationLevel` read).

## Components and Interfaces

### C1. `DbTransactionState` (new, internal static)
- `bool IsCompleted(DbTransaction t)`: `t.Connection is null` → true; read `t.IsolationLevel`; catch `InvalidOperationException or ObjectDisposedException` → true; else false. Other exceptions propagate (Req 1 AC4).

### C2. `OutboxQueue` (changed, internal)
New state:

| field | meaning |
|---|---|
| `DbTransaction? boundDbTransaction` | bound transaction's `DbTransaction` (Req 1 AC1-2) |
| `List<int>? savepoints` | queue length per live user savepoint, LIFO, lazy (Req 3 AC9) |
| `bool InSave` (property) | inside `SaveChanges`, savepoint events ignored (Req 3 AC4) |
| `Guid BoundTransactionId` (property) | for interceptor `BoundQueue` |
| `ICurrentDbContext currentContext` (ctor) | context type for Warning (Req 2 AC11) |

Members:

| member | behaviour |
|---|---|
| ctor `(IDbContextOptions, ICurrentDbContext, ILoggerFactory)` | adds `ICurrentDbContext` |
| `Enqueue(database, message)` | E8 check → `Sync(current)` → `ThrowIfBypassed(current)` → E4 check → add → if `current is not null && boundTxId == Guid.Empty`: bind id + `current.GetDbTransaction()` |
| `ThrowIfBypassed(IDbContextTransaction?)` / `ThrowIfBypassed(Guid)` | `DiscardIfBypassed(id)` true → `throw new InvalidOperationException(OutboxErrors.BypassedCommit)` |
| `Bind(Guid, DbTransaction, bool used)` | adds `DbTransaction` |
| `RollBack(Guid transactionId)` | `DiscardIfBypassed(transactionId)` (Warning, no throw), then existing clear + unbind + `ResetPending` + savepoints clear |
| `Committed()` | `ResetPending()`, `savepoints?.Clear()`, `InSave = false` (replaces `ResetPending` call in `TransactionCommitted*`) |
| `SavepointCreated()` / `RolledBackToSavepoint()` / `SavepointReleased()` | push `Count` / `RemoveRange(top, Count - top)` keep top / pop. No-op while `InSave` or stack empty |
| `DiscardIfBypassed(Guid)` (private) | gate → `IsCompleted` → `Discard(Count)`, `ClearMessages()`, `Unbind()`, true |
| `ClearMessages()` (private) | `messages.Clear(); savepoints?.Clear();` used by every clear path (Req 3 AC6), incl. `Poison`, `Clear`, `Sync`, `ResetState` |
| `Unbind()` | adds `boundDbTransaction = null; InSave = false;` (Req 1 AC3) |
| `Discard(int)` | `OutboxLog.Discarded(logger, count, table, currentContext.Context.GetType().Name, null)`; type name read only here (Req 2 AC11) |

### C3. `OutboxInterceptor` (changed, internal)

| event | behaviour |
|---|---|
| `SavingChanges[Async]` | `Guard`: `Sync(current)` → `ThrowIfBypassed(current)` → E2 check → `InSave = true` (Req 2 AC2) |
| `SavedChanges[Async]`, `SaveChangesFailed[Async]`, `SaveChangesCanceled[Async]` | new: `EndSave` → `InSave = false` |
| `TransactionStarted[Async]` | `Sync(null)`, `Bind(id, result, used: false)` |
| `TransactionUsed[Async]` | D3: `CurrentTransaction is not null` → return, queue untouched. Else unchanged: `Sync(null)`, E4 if `Count > 0`, `Bind(id, result, used: true)` (Req 2 AC8) |
| `TransactionCommitting[Async]` | `CheckCommit`: `ThrowIfBypassed(eventData.TransactionId)` then E5. Then E3 (sync) or flush (async) unchanged (Req 2 AC5, Q2) |
| `TransactionCommitted[Async]` | `Committed()` |
| `TransactionRollingBack[Async]` | `RollBack(eventData.TransactionId)` (Req 2 AC6) |
| `CreatedSavepoint[Async]`, `RolledBackToSavepoint[Async]`, `ReleasedSavepoint[Async]` | new: `BoundQueue(eventData)?.Savepoint…()` where `BoundQueue` returns queue only if `BoundTransactionId == eventData.TransactionId` (Req 3 AC1-3, AC5) |

Async handlers return completed `ValueTask`/`Task.CompletedTask`, no state machine (allocation-free, as today).

### C4. `OutboxPublisherDbContextExtensions` (changed, public type, no signature change)
- Private `CurrentTransaction(DbContext)`: `CurrentTransaction ?? throw E7`, then `OutboxQueue.Find(context)?.ThrowIfBypassed(current)`, return. Both overloads use it. No `Sync`, no enqueue, no write of queued messages (Req 2 AC4).
- XML: replace "does not touch the outbox queue" with the check; add E9 to `<exception cref="InvalidOperationException">`; add rebind-gap paragraph (Req 4 AC5).

### C5. `OutboxErrors` (changed)
- `public const string BypassedCommit` = Req 2 AC9 proposed text verbatim.

### C6. `OutboxLog` (changed)
- `Discarded` becomes `Action<ILogger, int, string, string, Exception?>` via `LoggerMessage.Define<int, string, string>`, event `(1, "OutboxMessagesDiscarded")` kept. Template (D4):
  `Discarded {Count} queued outbox messages for outbox table {OutboxTable} in DbContext {ContextType}. The context was disposed or returned to the pool, or its EF transaction ended without CommitAsync or a rollback through EF.`

### C7. XML docs (`OutboxDbContextExtensions.EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue`)
- Replace savepoint sentence with Req 3 behaviour + LIFO limit.
- Add paragraph: commit EF never sees, E9 at next `SaveChanges[Async]`, enqueue, `PublishAsync(DbContext, …)`, `Commit[Async]` while EF holds the transaction, Warning only after EF disposed it, rebind gap, fix `PublishAsync(DbContext, …)` before completing outside EF, cite ADR 0001 clarification + amendment bullet "Rebinding after a raw commit is not detected".
- `<exception cref="InvalidOperationException">`: add "or its current transaction was completed outside EF while holding queued messages (the messages are discarded)".

### C8. `docs/client-packages.md`
- § EF Core queue, Commit rules: add bullet "E9 when the transaction holding queued messages was completed outside EF (four points)".
- End without commit: savepoint bullet → Req 3 + limit (Req 4 AC2). Rollback bullet: rollback after bypassed commit logs Warning.
- Remaining loss case: rewrite per Req 4 AC1, ADR 0001 citation.
- § Errors EF table: row E9 between E8 and log table (Req 4 AC3). Log table Warning message → `Discarded <count> queued outbox messages for outbox table <table> in DbContext <context>.`
- § Discard Warning: fire list adds E9 (logged before throw) and EF rollback after bypassed commit; state count, table, context type (`Type.Name`) (Req 4 AC4).
- § Compatibility and versioning: `### Release notes` → `#### 1.1.0` (Q1 O1). Text in D6.

### C9. ADR `docs/adr/0021-ef-queue-bypassed-commit-and-savepoint-truncation.md` + `docs/adr/README.md` line
Content per Req 5 AC1. Refines ADR 0008 Requirement 13 L7. ADR 0008 unedited.

## Data Models

```
OutboxQueue (per context instance, EF scoped)
- messages: List<OutboxMessage>            existing
- boundTxId: Guid                          existing
- boundIsUsed: bool                        existing
- boundDbTransaction: DbTransaction?       new, null when unbound
- poisonedTxId, pendingTxId, pendingCount  existing
- savepoints: List<int>?                   new, lazy, cleared with messages
- InSave: bool                             new, reset on Unbind / Committed
```

Invariant: `boundDbTransaction is null` ⇔ `boundTxId == Guid.Empty`, except bind-on-enqueue without transaction (both empty).

## Decisions

- **D1. Copy audit-trail queue logic, keep outbox error style.** Plain `InvalidOperationException` + `OutboxErrors` constant (NG1). Same probe, gate, order (bypass before poison, audit D8), Warning before throw (audit D9).
- **D2. Rollback keeps outbox 1.0.0 semantics plus bypass Warning.** No poison-on-rollback, no pending change (NG7). Package never throws on rollback (audit D7). Npgsql then throws its own `InvalidOperationException` ("…has completed…") from the provider rollback of a completed transaction. Req 6 AC4 "no throw" read as "no package throw": test asserts the provider error surfaces, not E9.
- **D3. `Used` while `CurrentTransaction` non-null returns before any queue access.** Diverges from audit `Used`, which runs `ThrowIfBypassed` and E4 there. Reason: NG2 (no detection at `UseTransaction`) and Req 2 AC8 ("EF's own error follows"). EF raises `TransactionUsed` with a current transaction only for another connection's `DbTransaction` (audit F8, pinned in `EfBehaviourPinTests`), then throws "not associated with the current connection". Throwing E4/E9 would mask that error. Detection resumes at the next EF-visible use.
- **D4. Warning template gains `{ContextType}`, stays event 1.** Third structured property. Message text changes (log text, not API). Release notes mention it (Q1).
- **D5. Rebind gap is not handled.** Raw `COMMIT`, new `DbTransaction` on same connection: Npgsql returns same `NpgsqlTransaction` instance, EF `UseTransaction` with it is a no-op with no event (audit D5, audit `BypassedCommitTests.Same_connection_UseTransactionAsync_after_raw_commit_is_silent_on_Npgsql`), probe sees it live. `CommitAsync` writes queue in new transaction. Pinned by test, documented (NG4).
- **D6. Release notes 1.1.0** (Q1 O1 location), also PR body section:
  1. New `InvalidOperationException` E9 at `SaveChanges[Async]`, enqueue, `PublishAsync(DbContext, …)`, `Commit[Async]` when the transaction holding queued messages was completed outside EF. 1.0.0 lost those messages silently or threw CE3 `The transaction is completed.`; sync `Commit()` threw E3.
  2. Rollback to a savepoint drops messages enqueued after it (LIFO, limit stated).
  3. `UseTransaction` while EF holds a transaction no longer drops the queue.
  4. Warning `OutboxMessagesDiscarded` adds `{ContextType}` and its message text changes.
  5. No API change. Minor per § Compatibility and versioning.

## Error Handling

| # | scenario | handling | user sees |
|---|---|---|---|
| 1 | bypass, EF holds tx, `SaveChanges[Async]` | `Guard` → E9 before save | E9, Warning, nothing saved, no SQL |
| 2 | bypass, enqueue (facade, route-scoped, extension) | `Enqueue` → E9 before add | E9, Warning, message not queued |
| 3 | bypass, `PublishAsync(DbContext, …)` with queue | helper → E9 before publisher | E9, Warning, nothing written. Without `UseOutbox`: unchanged (CE3 from publisher) |
| 4 | bypass, `Commit`/`CommitAsync` | `CheckCommit` → E9 before E5/E3/flush | E9, Warning, provider commit not called |
| 5 | bypass, then `Rollback[Async]` | `RollBack(id)` → Warning, clear | Warning, then Npgsql's own completed-transaction error (D2) |
| 6 | bypass, EF disposed tx (`await using`) | `Sync` at next use / `ResetState` at dispose | Warning only (NG3), existing L7 test unchanged |
| 7 | bypass, same-connection rebind | none (D5) | queue written in new tx, no error, no Warning |
| 8 | `UseTransaction` other-connection while EF holds tx | `Used` returns (D3) | EF's own error, queue kept |
| 9 | probe hits other exception type | propagates from the EF-visible call | provider exception (Req 1 AC4) |
| 10 | rollback to older named savepoint with later live ones | truncate to most recent live length | later messages sent (extra sends, no loss, Req 3 AC8) |
| 11 | failed `SaveChanges` in user tx | EF savepoint events ignored (`InSave`) | all messages kept |

Order at each point: existing guards that precede `Sync` (E8 at enqueue, E7 at `PublishAsync`) stay first. E9 then precedes E2, E4, E5, E3.

## Testing Strategy

### Unit Testing (`Pernix.OutboxRelay.Client.Unit.Tests/EntityFrameworkCore`)
- `EmptyQueueAllocationTests.Empty_queue_callbacks_allocate_nothing`: add new callbacks (`SavedChanges*`, `SaveChangesFailed*`, `SaveChangesCanceled*`, three savepoint pairs) to the loop. Zero allocation with empty queue and no savepoint (NFR performance, Req 3 AC9).
- `Enqueue_allocates_nothing_after_first_call`: unchanged, must still pass (bind adds `GetDbTransaction()`, no allocation).
- `OutboxInterceptorTests`: unchanged.
- New `DbTransactionStateTests`: fake `DbTransaction` with null `Connection`, throwing `InvalidOperationException`, `ObjectDisposedException`, other exception (propagates), live.

### Integration Testing (`…EntityFrameworkCore.Integration.Tests`, Testcontainers)
- New `BypassedCommitTests` (Req 6 AC1-5, AC7): theory over 8 operations × {`GetDbTransaction().Commit()`, raw `COMMIT`}: E9 exact text, queue count 0, one Warning with `Count` and `ContextType == nameof(ItemsDbContext)`, `CommandCountingInterceptor` 0 for the failing op, no outbox row. Plus: E9 over E5 (poisoned via `ThrowingPublisher`, then bypass, then `CommitAsync`); dispose after bypass → Warning only, next use silent; rollback after bypass (D2); `UseTransaction` other-connection keeps queue, then `CommitAsync` writes it; rebind gap pin (D5).
- New `SavepointTests` (Req 6 AC6): single, nested LIFO, release pops, failed save keeps all, older-named rollback keeps later (limit pin).
- `EfBehaviourPinTests` (shared with floor project): add `Connection` non-null + `IsolationLevel` throws `InvalidOperationException` after both bypasses; savepoint event order for user savepoints (`CreatedSavepoint`, `RolledBackToSavepoint`, `ReleasedSavepoint`, no name) and failed save (Req 6 AC8).
- `DiscardTests`: `Template` and `Discard_warning_has_count_and_table_only` updated for `{ContextType}` (rename `…_count_table_and_context_type_only`). L6, L7 unchanged otherwise (Q2).
- `GuideErrorTextTests`: add `[InlineData("E9")]` (Q2).
- Existing tests asserting 1.0.0 savepoint keep or `Used` drop while EF holds tx: none found by grep. Implementer re-checks.

### Floor (`…Floor.Integration.Tests`, EF 8.0.10, Npgsql 8.0.5)
- Runs shared `EfBehaviourPinTests`, so new probe pins run on Npgsql 8.0.5. See R1.

### End-to-End Testing
- None beyond integration. Relay unaffected (NG6).

## Risks

- **R1.** Npgsql 8.0.5 (floor) may not throw from `IsolationLevel` after completion. New pins run there via shared file. If they fail, move them to a non-shared class and record floor behaviour in ADR 0021 (detection then falls back to CE3/Warning on floor, still fail closed or logged).
- **R2.** Warning template change can break log queries keyed on message text. Event id and name unchanged. Mitigated by D6 note 4.
- **R3.** LIFO savepoint assumption (Req 3 AC8), errs to extra sends.

## Open questions

1. [ ] **Q1. Release note for Warning template change (D4, D6 item 4).** Req 5 AC2 lists four items, not the template change. O1 (recommended): add item 4 as written. O2: omit, template change treated as non-contract log text.
2. [ ] **Q2. Req 6 AC9 exception list.** AC9 allows test changes only for savepoint and `Used` behaviour. Req 2 AC11 and Req 4 AC3 force edits to `DiscardTests` (template, state keys) and `GuideErrorTextTests` (E9 row). O1 (recommended): treat as implied by AC11 and Req 4 AC3, no requirements change. O2: amend AC9 text.

## Links

- ADRs: `pernix-architecture/adr/0001-transactional-row-writer-pattern.md` point 4, "Clarification (2026-12-08): EF-invisible commits and savepoints", "Amendment (2026-12-09): precise limits of the EF clarification"; `docs/adr/0005*` (allocation), `docs/adr/0008*` Requirement 13 L7, `docs/adr/0013-adopt-pernix-ci-and-tag-only-versions.md`, new `docs/adr/0021-ef-queue-bypassed-commit-and-savepoint-truncation.md`.
- Related specs: `pernix-audit-trail/docs/specs/2026-12-08-efcore-integration/design.md` D4, D5, D7, D8, D9, F7, F8, R1.
- Architecture docs: `docs/client-packages.md` § EF Core queue, § Errors, § Discard Warning, § Compatibility and versioning; `docs/product.md` principles 4, 5, 6.
