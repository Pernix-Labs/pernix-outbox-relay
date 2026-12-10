---
status: approved
createdAt: 2026-12-10T13:40:28Z
updatedAt: 2026-12-10T13:43:48Z
approvedAt: 2026-12-10T13:43:48Z
---

# Requirements: EF queue bypassed-commit detection and savepoint truncation

**Spec ID:** 2026-12-10-ef-bypassed-commit
**Author:** Architect (Orca task task_af8779adecbd)

## Introduction

Base: `main` `383f09e`. Bring `Pernix.OutboxRelay.Client.EntityFrameworkCore` queue in line with `pernix-architecture/adr/0001-transactional-row-writer-pattern.md` point 4, "Clarification (2026-12-08): EF-invisible commits and savepoints" and "Amendment (2026-12-09): precise limits of the EF clarification". Reference impl, copied (no package reference): `pernix-audit-trail/src/Pernix.AuditTrail.EntityFrameworkCore` (`AuditQueue`, `AuditTrailInterceptor`, `DbTransactionState`), design `docs/specs/2026-12-08-efcore-integration/` D4, D5, D7, D8, D9, tests `BypassedCommitTests`, `SavepointTests`, `EfBehaviourPinTests`.

Current state, relevant facts:

- `OutboxQueue` binds `boundTxId` (Guid) only. Holds no `DbTransaction`, so cannot probe completion.
- Commit outside EF while EF holds the transaction (`GetDbTransaction().Commit()`, raw SQL `COMMIT`): queue kept silently. Next `CommitAsync` calls `publisher.PublishAsync` on a completed transaction (CE3 `The transaction is completed.`) or, after dispose, `Sync` drops with Warning `OutboxMessagesDiscarded`. Business writes already committed. Messages lost.
- Savepoints: interceptor handles no savepoint event. `OutboxDbContextExtensions.EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue` XML and `docs/client-packages.md` "End without commit" say rollback to a savepoint keeps later messages. Extra sends for rolled-back work.
- `OutboxInterceptor.Used` calls `Sync(null)` even while EF still holds a transaction (EF throws its own error after the event), so it drops and unbinds a live queue.
- `OutboxInterceptor` rollback clears queue silently, also after a bypassed commit.
- `PublishAsync(DbContext, …)` never reads the queue.
- Errors: plain `InvalidOperationException`, message constants in `OutboxErrors`, codes E1..E8 in `docs/client-packages.md` § Errors (checked by `GuideErrorTextTests`). Log: `OutboxLog.Discarded` event 1.
- Npgsql 10 keeps `DbTransaction.Connection` non-null after commit and throws `InvalidOperationException` from `IsolationLevel` (audit `EfBehaviourPinTests`, design R1).

### Terms

- **Bound transaction.** EF transaction (`TransactionId`) plus its `DbTransaction` that the queue binds at `TransactionStarted` or first enqueue.
- **Completed.** `DbTransaction.Connection is null`, or reading `DbTransaction.IsolationLevel` throws `InvalidOperationException` or `ObjectDisposedException`. Provider-neutral.
- **Bypassed commit.** Bound transaction completed while `Database.CurrentTransaction.TransactionId` still equals bound id.
- **EF-visible use.** `SaveChanges[Async]`, `EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue`, `PublishAsync(DbContext, …)` (both overloads), `Commit[Async]`.

## Alignment with Product Vision

`docs/product.md` "At least once, never lost": a loss that cannot be prevented is reported loudly at the next chance. Principle 5: guarantees and failure semantics explicit, residual gap documented with exact cases. Principle 4: no allocation on hot path.

## Goals

- **G1.** A non-empty queue whose bound transaction had a bypassed commit throws new error E9 at the next EF-visible use, before any SQL, instead of losing messages silently.
- **G2.** Rollback to a savepoint drops messages enqueued after it, exact for EF's own savepoints and nested savepoints rolled back in order.
- **G3.** `docs/client-packages.md`, XML docs and a new repo ADR state the exact ADR 0001 cases, including the undetected rebind gap and the older-named-savepoint limit.
- **G4.** Testcontainers tests prove each detection point, dispose-only Warning, savepoint truncation and limit, and pin the rebind gap.
- **G5.** Public API surface unchanged. Release prepared as `client/v1.1.0` with notes on the new throw.

## Non-goals

- **NG1.** New exception type or `Reason` enum (audit trail Q3 O1). Constraint: existing outbox error style kept.
- **NG2.** Detection at `BeginTransaction[Async]` or `UseTransaction[Async]` while EF holds the transaction. EF raises its own error first (ADR 0001 amendment).
- **NG3.** Detection after EF disposed the transaction. Indistinguishable from dispose without commit (ADR 0001 amendment). Warning only.
- **NG4.** Provider-specific check for the raw-`COMMIT`-then-`UseTransaction` rebind. EF package stays provider-neutral (ADR 0001 amendment).
- **NG5.** Savepoint name tracking. EF savepoint events carry no name (ADR 0001 amendment).
- **NG6.** Changes to relay, `Pernix.OutboxRelay.Client`, `Pernix.OutboxRelay.Client.PostgreSql`, schema, contract vectors.
- **NG7.** Other audit-trail differences not named in ADR 0001 clarifications (e.g. discard of pending count on rollback). Own change if wanted.
- **NG8.** Creating or pushing tag `client/v1.1.0`. Tag goes on the `main` merge commit (ADR 0013), human act.

## Requirements

### Requirement 1: Bound transaction and completion probe

**User Story:** As package maintainer, I want the queue to hold its bound `DbTransaction` and a provider-neutral completion probe, so that bypassed commits are detectable.

#### Acceptance Criteria

1. WHEN `TransactionStarted[Async]` fires THEN queue SHALL bind `TransactionId` and the started `DbTransaction`.
2. WHEN a message is enqueued with a current EF transaction and queue unbound THEN queue SHALL bind `CurrentTransaction.TransactionId` and `CurrentTransaction.GetDbTransaction()`.
3. WHEN queue unbinds (sync, rollback, reset, dispose) THEN it SHALL drop its `DbTransaction` reference.
4. WHEN completion is probed THEN package SHALL return completed IF `Connection is null` OR reading `IsolationLevel` throws `InvalidOperationException` or `ObjectDisposedException`, else not completed. Other exception types SHALL propagate.
5. WHEN queue is empty, unbound, or `CurrentTransaction.TransactionId` differs from bound id THEN package SHALL NOT probe.

### Requirement 2: Bypassed-commit error E9

**User Story:** As producer developer, I want a named error when my queued messages' transaction was committed outside EF, so that the loss is visible at once instead of silent.

#### Acceptance Criteria

1. IF queue non-empty AND bypassed commit THEN at each EF-visible use package SHALL log Warning `OutboxMessagesDiscarded` (event 1, count, table, context type) once, clear the queue, unbind, and throw `InvalidOperationException` with message constant `OutboxErrors.BypassedCommit`, before any SQL of that operation.
2. WHEN `SaveChanges[Async]` runs THEN check SHALL run in `SavingChanges[Async]`. Nothing SHALL be saved.
3. WHEN `EnqueueOutbox` or `IOutboxQueue<TContext>.Enqueue` (facade and route-scoped) runs THEN check SHALL run before the message is added. Message SHALL NOT be queued.
4. WHEN `PublishAsync(DbContext, …)` runs AND context has an outbox queue AND `CurrentTransaction` non-null THEN check SHALL run before the publisher is called. Without `UseOutbox` behaviour SHALL be unchanged. With no current transaction E7 SHALL be unchanged. Check is read-only except AC1 clear. It SHALL NOT enqueue or write queued messages.
5. WHEN `Commit` or `CommitAsync` runs THEN check SHALL run in `TransactionCommitting[Async]` with the event's `TransactionId`, before E5 (poisoned) and before E3 (sync commit with queue). Provider commit SHALL NOT be called.
6. WHEN EF rolls back (`Rollback[Async]`) a bound transaction with non-empty queue AND transaction completed THEN package SHALL log Warning `OutboxMessagesDiscarded` (event 1, count, table, context type) and clear, no throw (audit design D7: throwing from rollback/dispose paths hides the original error).
7. WHEN EF disposed the bound transaction after a bypassed commit (`CurrentTransaction` null) THEN next use or context dispose SHALL log Warning `OutboxMessagesDiscarded` (event 1, count, table, context type) only. No throw.
8. WHEN `TransactionUsed[Async]` fires while `CurrentTransaction` is non-null THEN queue SHALL keep its messages and binding (EF's own "already in a transaction" error follows), so later detection still works. Behaviour while `CurrentTransaction` is null SHALL be unchanged (E4 when non-empty, else bind used).
9. Message `OutboxErrors.BypassedCommit` SHALL name the cause and fix and SHALL NOT carry key, payload or header values. Proposed text: `The EF transaction holding queued outbox messages was completed outside EF, for example by GetDbTransaction().Commit(), so its business writes may have committed without them. The queued messages were discarded. Commit with CommitAsync, or publish with IOutboxPublisher.PublishAsync(DbContext, ...) before completing the transaction outside EF.`
10. WHEN bound transaction not completed THEN every existing path, message and order SHALL be unchanged.
11. Context type in the Warning (AC1, AC6, AC7) SHALL be the `DbContext` `Type.Name` (as audit trail `AuditQueueLog.Discarded` `{ContextType}`), per ADR 0001 Amendment (2026-12-09) "the count and the context type". Event id 1, count and table SHALL stay. Package SHALL read the type name only when the Warning is logged, so no allocation on the non-warning path.

### Requirement 3: Savepoint truncation

**User Story:** As producer developer using savepoints, I want messages enqueued after a savepoint dropped when I roll back to it, so that rolled-back work sends nothing.

#### Acceptance Criteria

1. WHEN `CreatedSavepoint[Async]` fires for the bound transaction outside `SaveChanges` THEN queue SHALL push its current length on a LIFO stack.
2. WHEN `RolledBackToSavepoint[Async]` fires for the bound transaction outside `SaveChanges` AND stack non-empty THEN queue SHALL truncate to the top length and keep the entry (SQL keeps the savepoint).
3. WHEN `ReleasedSavepoint[Async]` fires for the bound transaction outside `SaveChanges` AND stack non-empty THEN queue SHALL pop.
4. WHEN savepoint events fire inside `SaveChanges[Async]` (EF's own per-save savepoint) THEN queue SHALL ignore them. Package SHALL track in-save from `SavingChanges[Async]` to `SavedChanges[Async]`, `SaveChangesFailed[Async]`, `SaveChangesCanceled[Async]`.
5. WHEN event `TransactionId` differs from bound id THEN queue SHALL ignore it.
6. WHEN queue clears, unbinds, commits, rolls back or resets THEN stack SHALL clear.
7. WHEN nested savepoints roll back in order (innermost first) THEN each rollback SHALL keep exactly the messages enqueued before that savepoint.
8. Limit, documented (ADR 0001 amendment): rollback to an older named savepoint while later ones are live truncates to the most recent live savepoint's length, so later messages are kept. Extra sends possible, none lost.
9. WHEN no savepoint is used THEN queue SHALL allocate no stack.

### Requirement 4: Documentation

**User Story:** As producer developer, I want the exact remaining loss cases and errors in the guide, so that I pick a safe commit path.

#### Acceptance Criteria

1. WHEN `docs/client-packages.md` § EF Core queue "Remaining loss case" is updated THEN it SHALL cite ADR 0001 (`pernix-architecture/adr/0001-transactional-row-writer-pattern.md`, Clarification 2026-12-08, Amendment 2026-12-09) and list: commit EF never sees (`GetDbTransaction().Commit()`, raw SQL `COMMIT`, `ExecuteUpdate`/`ExecuteDelete` outside an EF transaction, ambient `TransactionScope` with no `SaveChanges` after the enqueue); E9 at next EF-visible use while EF holds the transaction (the four points); Warning only once the transaction is disposed; not detected: raw `COMMIT`, then a new transaction on the same connection passed to `Database.UseTransaction`, where Npgsql returns the same transaction instance and the queue is written in the new transaction, not the one that committed the business rows. Fix: `PublishAsync(DbContext, …)` before completing outside EF.
2. WHEN "End without commit" is updated THEN the savepoint bullet SHALL state Req 3 behaviour and the AC8 limit.
3. WHEN § Errors EF table is updated THEN it SHALL add row E9 (`InvalidOperationException`, first sentence of `OutboxErrors.BypassedCommit`, cause, fix) and E3, E5 rows SHALL stay. `GuideErrorTextTests` SHALL pass.
4. WHEN § Discard Warning is updated THEN its fire list SHALL include E9 (logged before the throw) and EF rollback after a bypassed commit, and it SHALL state the Warning carries count, table and context type (`Type.Name` of the `DbContext`).
5. WHEN XML docs are updated THEN `EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue` SHALL replace the savepoint sentence, name the residual gap and E9, `<exception cref="InvalidOperationException">` SHALL add the bypassed commit, and both `PublishAsync(DbContext, …)` SHALL replace "does not touch the outbox queue" with the Req 2 AC4 check. No signature change.

### Requirement 5: ADR and release prep

#### Acceptance Criteria

1. WHEN ADR written THEN `docs/adr/0021-ef-queue-bypassed-commit-and-savepoint-truncation.md` (next number) SHALL record: E9 detection points and probe, dispose/rollback Warning only, savepoint LIFO and its limit, undetected rebind gap, plain `InvalidOperationException` over a typed exception (outbox style kept, audit trail differs), copy-not-reference of audit-trail code (ADR 0001 Decision), and link ADR 0001 clarification and amendment. `docs/adr/README.md` index SHALL gain one line. ADR SHALL state it refines ADR 0008 Requirement 13 loss case L7 ("covered by O15 and the Warning") with E9. ADR 0008 SHALL stay unedited.
2. WHEN release prepared THEN release notes for `client/v1.1.0` SHALL state: E9 is a new throw at four EF-visible points where 1.0.0 lost messages silently or threw CE3; rollback to a savepoint now drops later messages; `TransactionUsed` while EF holds a transaction no longer drops the queue; no API change. Location per Q1.
3. WHEN versioning checked THEN no file SHALL hold a version (ADR 0013). Minor per § Compatibility and versioning (new behaviour, no breaking API).

### Requirement 6: Tests

**User Story:** As maintainer, I want each behaviour proven against real PostgreSQL, so that provider behaviour is pinned.

#### Acceptance Criteria

1. WHEN integration tests run (`Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests`, Testcontainers) THEN for each of `SaveChanges`, `SaveChangesAsync`, `EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue`, `PublishAsync(DbContext, message)`, `PublishAsync(DbContext, messages)`, `Commit`, `CommitAsync`, after `GetDbTransaction().Commit()` and after raw SQL `COMMIT`, a test SHALL assert: E9 exact message, queue cleared, one Warning with count and context type `Type.Name`, no SQL sent by the failing operation (`CommandCountingInterceptor`), no outbox row.
2. Test SHALL prove E9 precedes E5 at commit of a poisoned transaction completed outside EF.
3. Test SHALL prove dispose (`await using`) after a bypassed commit logs Warning only, with count and context type `Type.Name`, no throw, and next use on the context throws nothing.
4. Test SHALL prove EF rollback after a bypassed commit logs Warning with count and context type `Type.Name`, no throw.
5. Test SHALL prove `UseTransaction` while EF holds the bound transaction keeps the queue, and a following `CommitAsync` writes it (or E9 if bypassed).
6. Savepoint tests SHALL prove: one savepoint rollback drops later messages, keeps earlier ones, and commit writes only kept ones; nested savepoints rolled back in order; release pops; failed `SaveChanges` inside a user transaction (EF's own savepoint) keeps all messages; older-named-savepoint rollback keeps later messages (limit pinned).
7. Test SHALL pin rebind gap: raw `COMMIT` while EF holds the transaction, new `DbTransaction` on same connection, `UseTransaction(it)`, `CommitAsync` writes the queue in the new transaction, no E9, no Warning.
8. `EfBehaviourPinTests` SHALL pin Npgsql: `Connection` non-null and `IsolationLevel` throws `InvalidOperationException` after `GetDbTransaction().Commit()` and after raw `COMMIT`. SHALL pin savepoint event order for user savepoints and for a failed save.
9. Existing tests SHALL pass unchanged except those asserting 1.0.0 savepoint behaviour or `Used` drop while EF holds a transaction, updated to Req 2 AC8 and Req 3.
10. Floor test project (`Client.EntityFrameworkCore.Floor.Integration.Tests`) SHALL pass.

## Non-Functional Requirements

### Code Architecture and Modularity
- Copy audit-trail logic into outbox internal types (e.g. internal `DbTransactionState`). No `Pernix.*` reference (Principle 3).
- No public type, member or signature added, removed or changed. Internal only. Error constants in `OutboxErrors`.

### Performance
- ADR 0005 / Principle 4: no allocation on enqueue, save or commit path when no bypass and no savepoint. Probe only when queue non-empty and bound id matches. Savepoint stack allocated lazily on first savepoint.

### Security
- E9 text and Warning carry no key, payload or header value (Principle 6).

### Reliability
- Fail closed where EF sees the operation. Never write queued messages in a transaction other than the bound one, except the documented rebind gap. Savepoint limit errs to extra sends, never loss.

### Usability
- E9 names the cause and the fix API.

## Open questions

1. [x] **Q1 release notes location.** Resolved (foreman ruling): O1. No release-notes file exists. ADR 0014 removed notes 1.1.0 and 2.0.0 that lived in `docs/client-packages.md`. pernix-ci has no notes mechanism. O1 (recommended): `### Release notes` under `docs/client-packages.md` § Compatibility and versioning, entry `1.1.0`, also used as PR body section. O2: GitHub release body written at tag time only, PR carries the text. O3: new `client/CHANGELOG.md`.
2. [x] **Q2 E9 vs E3 for sync `Commit()` after a bypassed commit.** 1.0.0 throws E3 there (transaction not committed by EF, business writes already committed outside). Req 2 AC5 makes E9 win, as audit trail D8. Behaviour change for a path that already threw. Confirm. Resolved (foreman ruling): E9 wins over E3.
3. [x] **Q3 Req 2 AC8 (`TransactionUsed` while EF holds a transaction keeps the queue).** Not in the goal list. Needed so detection survives a failed `UseTransaction` call (audit design F8 copied). Today the queue is dropped with Warning. Confirm in scope or drop to NG. Resolved (foreman ruling): in scope.
