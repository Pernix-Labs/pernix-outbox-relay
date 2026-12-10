---
status: approved
createdAt: 2026-12-10T13:48:33Z
updatedAt: 2026-12-10T14:05:23Z
approvedAt: 2026-12-10T13:50:20Z
completedAt: 2026-12-10T14:05:23Z
---

# Tasks: EF queue bypassed-commit detection and savepoint truncation

**Spec ID:** 2026-12-10-ef-bypassed-commit
**Requirements:** [requirements.md](./requirements.md) (approved)
**Design:** [design.md](./design.md) (approved)

<!--
DAG grammar — parsed by scripts/dag/*.sh in the orca-spec-workflow skill. One task:

  - [ ] <coord> <title>          coord = 1, 2.1, 4.1.2 … unique, dotted numeric
                                 (indented here so the parser never reads this example as a task)
  - Deps: 1, 2.1                 optional; coords this task waits on; absent = root
  - Files: src/a.ts, src/b.ts    declared write-set; tasks sharing a file MUST be dep-ordered
  - Agent: any                   optional, default any = claude:opus:medium; any | claude[:model[:effort]] | codex[:model[:effort]] | cursor[:model] | opencode
                                 opencode uses its configured model; per-task OpenCode models are not supported by worker-start.
                                 Valid combos: scripts/dag/agent-matrix.sh list
  - Verify: standard             optional; standard | none | <custom instruction line>. default standard
  - Isolation: worktree          optional; task runs in fresh child worktree, merged back on done
  - <body: purpose, leverage, acceptance criteria — self-contained; worker sees ONLY this + docs refs>

Checkboxes = plan notation, never ticked. Doc FROZEN once approved; runtime state lives in
orca (task-list) and docs/specs/<id>/journal.md.
-->

Shape: roots 1 (EF package code) and 3 (Npgsql/EF pins, R1 probe). 2, 4, 5 tests after 1. 6 guide after 1 + 3. 7 ADR after 3.
Base `main` `383f09e`. Every worker: read requirements.md + design.md sections named in its block. Reference impl (copy, never reference): `~/sources/pernix-audit-trail/src/Pernix.AuditTrail.EntityFrameworkCore`, tests `~/sources/pernix-audit-trail/tests/Pernix.AuditTrail.EntityFrameworkCore.Integration.Tests` (`BypassedCommitTests`, `SavepointTests`, `EfBehaviourPinTests`). Integration tests need Docker (Testcontainers). Commit only own Files (`git commit -- <paths>`). Production bug found by a test-only task -> `orca orchestration ask`, never edit files outside own Files. Do not create or push tag `client/v1.1.0` (NG8).

Path abbreviations: `EF` = `client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore`, `IT` = `client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests`, `FT` = `client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Floor.Integration.Tests`, `UT` = `client/tests/Pernix.OutboxRelay.Client.Unit.Tests/EntityFrameworkCore`. Files lines use full paths.

- [ ] 1 EF package: bound DbTransaction, completion probe, E9, savepoint stack, Used no-op, Warning context type
  - Files: client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/DbTransactionState.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/OutboxQueue.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/OutboxInterceptor.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/OutboxErrors.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/OutboxLog.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/OutboxPublisherDbContextExtensions.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/OutboxDbContextExtensions.cs, client/src/Pernix.OutboxRelay.Client.EntityFrameworkCore/IOutboxQueue.cs, client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests/DiscardTests.cs
  - Agent: any
  - Verify: `dotnet build OutboxRelay.slnx` warning-free; `dotnet test client/tests/Pernix.OutboxRelay.Client.Unit.Tests`, `dotnet test client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests`, `dotnet test client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Floor.Integration.Tests` green (pins added by task 3 excluded if not yet merged); `ApiShapeTests` unchanged and green (no public API change)
  - Purpose: design C1-C7, D1-D4. Req 1 AC1-AC5, Req 2 AC1-AC11, Req 3 AC1-AC9, Req 4 AC5, NFR performance/security.
  - C1: new internal static `DbTransactionState.IsCompleted(DbTransaction)`, copied from audit-trail `DbTransactionState` (namespace changed). `Connection is null` -> true. Read `IsolationLevel`, catch `InvalidOperationException or ObjectDisposedException` -> true. Other exceptions propagate. Else false.
  - C2 `OutboxQueue`: fields/members per design C2 tables. Ctor `(IDbContextOptions, ICurrentDbContext, ILoggerFactory)` (EF scoped service, no registration change). Probe gate `messages.Count == 0 || transactionId != boundTxId || boundDbTransaction is null` returns before probe. `ThrowIfBypassed` order: Warning (`Discard`) -> clear (incl. savepoints) -> unbind -> `throw new InvalidOperationException(OutboxErrors.BypassedCommit)`. `RollBack(Guid)`: `DiscardIfBypassed` (Warning, no throw) then existing clear/unbind/`ResetPending`. No poison-on-rollback (NG7, D2). `Committed()` replaces `ResetPending` call in `TransactionCommitted*`. Savepoint stack `List<int>?` lazy, LIFO: create pushes `Count`, rollback truncates to top and keeps entry, release pops, no-op while `InSave` or empty. Every clear path clears the stack. `Unbind` nulls `boundDbTransaction`, `InSave = false`. Context type `Type.Name` read only inside `Discard`.
  - C3 `OutboxInterceptor` per design C3 table. `SavingChanges*` guard: `Sync(current)` -> `ThrowIfBypassed(current)` -> E2 -> `InSave = true`. New `SavedChanges*`, `SaveChangesFailed*`, `SaveChangesCanceled*` -> `InSave = false`. `TransactionUsed*`: if `CurrentTransaction is not null` return before any queue access (D3), else unchanged. `TransactionCommitting*`: `ThrowIfBypassed(eventData.TransactionId)` before E5 and E3 (Q2: E9 wins over E3). `TransactionRollingBack*` -> `RollBack(eventData.TransactionId)`. Savepoint handlers via `BoundQueue(eventData)` (bound id match only). Interceptor stays stateless. Async handlers return completed `ValueTask`/`Task.CompletedTask`, no state machine.
  - C4 `PublishAsync(DbContext, …)` both overloads: private `CurrentTransaction(DbContext)` = `CurrentTransaction ?? throw E7`, then `OutboxQueue.Find(context)?.ThrowIfBypassed(current)`. No `Sync`, no enqueue, no write of queued messages. Without `UseOutbox` unchanged.
  - C5 `OutboxErrors.BypassedCommit` = Req 2 AC9 proposed text verbatim.
  - C6 `OutboxLog.Discarded` -> `LoggerMessage.Define<int, string, string>`, event `(1, "OutboxMessagesDiscarded")` kept, template verbatim from design C6.
  - C7 XML docs: `OutboxDbContextExtensions.EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue`, both `PublishAsync(DbContext, …)` per design C4/C7 and Req 4 AC5. No signature change.
  - `DiscardTests`: `Template` constant and `Discard_warning_has_count_and_table_only` -> `Discard_warning_has_count_table_and_context_type_only` asserting `ContextType == nameof(ItemsDbContext)`. L6, L7 tests otherwise unchanged (design Q2 O1).
  - Re-check (Req 6 AC9): grep existing tests for 1.0.0 savepoint-keep or `Used`-drop-while-EF-holds-tx assertions. Design grep found none. Any existing test outside Files that fails -> `orca orchestration ask`, do not edit.
  - Acceptance: every existing path, message and order unchanged when bound transaction not completed (Req 2 AC10). No allocation on enqueue/save/commit path without bypass and savepoint.

- [ ] 2 Unit tests: DbTransactionState probe, zero-allocation for new callbacks
  - Deps: 1
  - Files: client/tests/Pernix.OutboxRelay.Client.Unit.Tests/EntityFrameworkCore/DbTransactionStateTests.cs, client/tests/Pernix.OutboxRelay.Client.Unit.Tests/EntityFrameworkCore/EmptyQueueAllocationTests.cs
  - Agent: any
  - Verify: `dotnet test client/tests/Pernix.OutboxRelay.Client.Unit.Tests` green; build warning-free
  - Purpose: design § Testing Strategy, Unit Testing. Req 1 AC4, Req 3 AC9, NFR performance.
  - New `DbTransactionStateTests`: fake `DbTransaction` cases: `Connection` null -> completed; `IsolationLevel` throws `InvalidOperationException` -> completed; throws `ObjectDisposedException` -> completed; throws other type (e.g. `NotSupportedException`) -> propagates; live -> not completed.
  - `EmptyQueueAllocationTests.Empty_queue_callbacks_allocate_nothing`: add `SavedChanges[Async]`, `SaveChangesFailed[Async]`, `SaveChangesCanceled[Async]`, `CreatedSavepoint[Async]`, `RolledBackToSavepoint[Async]`, `ReleasedSavepoint[Async]` to the loop. Zero allocation with empty queue and no savepoint. `Enqueue_allocates_nothing_after_first_call` must pass unchanged.
  - Allocation failure caused by task 1 code -> `orca orchestration ask`.

- [ ] 3 EF/Npgsql behaviour pins: completion probe after bypass, savepoint event order, floor check (R1)
  - Files: client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests/EfBehaviourPinTests.cs, client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests/CompletionProbePinTests.cs, client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Floor.Integration.Tests/FloorCompletionProbePinTests.cs
  - Agent: any
  - Verify: `dotnet test client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests --filter "FullyQualifiedName~PinTests"` and `dotnet test client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Floor.Integration.Tests` green; build warning-free
  - Purpose: Req 6 AC8, AC10, design § Testing Strategy (EfBehaviourPinTests, Floor), R1. Pins provider/EF behaviour only, no dependency on package changes.
  - Add to shared `EfBehaviourPinTests` (linked into floor project, Npgsql 8.0.5 / EF 8.0.10): after `GetDbTransaction().Commit()` and after raw SQL `COMMIT` while EF holds the transaction, `DbTransaction.Connection` non-null and reading `IsolationLevel` throws `InvalidOperationException`. Savepoint event order for user savepoints (`CreateSavepoint`, `RollbackToSavepoint`, `ReleaseSavepoint`: `CreatedSavepoint`, `RolledBackToSavepoint`, `ReleasedSavepoint` fire with bound `TransactionId`, no name in event data). Failed save in user transaction: savepoint events fire between `SavingChanges` and `SaveChangesFailed`. Reuse existing recorder interceptor in the file. Copy pins from audit-trail `EfBehaviourPinTests`.
  - R1: if the completion pins fail on floor (Npgsql 8.0.5), move them from `EfBehaviourPinTests` to new `IT/CompletionProbePinTests.cs` (not linked into floor, so they run on current Npgsql only) and add `FT/FloorCompletionProbePinTests.cs` pinning the floor's actual behaviour (what `Connection` and `IsolationLevel` do after both bypasses). Create these two files only if R1 triggers. Existence of `FloorCompletionProbePinTests.cs` is the R1 signal for tasks 6 and 7.
  - worker_done body states R1 outcome: floor pins pass, or floor behaviour observed.

- [ ] 4 Integration tests: BypassedCommitTests
  - Deps: 1
  - Files: client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests/BypassedCommitTests.cs
  - Agent: any
  - Verify: `dotnet test client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests --filter "FullyQualifiedName~BypassedCommitTests"` green; build warning-free
  - Purpose: Req 6 AC1-AC5, AC7. Design § Error Handling rows 1-8, D2, D3, D5. Adapt audit-trail `BypassedCommitTests` to outbox fixtures (`EfPostgreSqlFixture`, `ItemsDbContext`, `CapturingLoggerProvider`, `CommandCountingInterceptor`, `ThrowingPublisher`, `RecordingPublisher`).
  - Theory: 8 operations (`SaveChanges`, `SaveChangesAsync`, `EnqueueOutbox`, `IOutboxQueue<TContext>.Enqueue`, `PublishAsync(DbContext, message)`, `PublishAsync(DbContext, messages)`, `Commit`, `CommitAsync`) x 2 bypasses (`GetDbTransaction().Commit()`, raw SQL `COMMIT`). Each: throws `InvalidOperationException` with message == `OutboxErrors.BypassedCommit`, queue count 0, exactly one Warning event 1 `OutboxMessagesDiscarded` with `Count` and `ContextType == nameof(ItemsDbContext)`, `CommandCountingInterceptor` 0 for the failing op, no outbox row.
  - E9 precedes E5: poison via `ThrowingPublisher`, then bypass, then `CommitAsync` -> E9.
  - Dispose (`await using`) after bypass: Warning only with count and context type, no throw. Next use on a context throws nothing.
  - EF rollback after bypass: Warning with count and context type, no package throw. Foreman ruling D2: "no throw" means no package throw; assert the Npgsql provider error surfaces (not E9).
  - `UseTransaction` with another connection's `DbTransaction` while EF holds the bound transaction: EF's own error, queue kept, following `CommitAsync` writes it (or E9 if bypassed).
  - Rebind gap pin (D5): raw `COMMIT` while EF holds the transaction, new `DbTransaction` on same connection, `UseTransaction(it)`, `CommitAsync` writes the queue in the new transaction, no E9, no Warning.
  - Need a shared-helper change (e.g. `CommandCountingInterceptor`) -> `orca orchestration ask`.

- [ ] 5 Integration tests: SavepointTests
  - Deps: 1
  - Files: client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests/SavepointTests.cs
  - Agent: any
  - Verify: `dotnet test client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Integration.Tests --filter "FullyQualifiedName~SavepointTests"` green; build warning-free
  - Purpose: Req 6 AC6, Req 3 AC1-AC8. Design § Error Handling rows 10, 11, R3. Adapt audit-trail `SavepointTests` to outbox fixtures.
  - Cases: one savepoint rollback drops later messages, keeps earlier, `CommitAsync` writes only kept ones (assert outbox rows). Nested savepoints rolled back innermost first keep exactly messages enqueued before each. Release pops (rollback after release truncates to outer savepoint). Failed `SaveChanges` inside a user transaction (EF's own savepoint) keeps all messages. Limit pin: rollback to older named savepoint while later ones live keeps later messages (truncates to most recent live savepoint length).

- [ ] 6 Guide: docs/client-packages.md E9, savepoints, remaining loss case, Warning, release notes 1.1.0; GuideErrorTextTests E9
  - Deps: 1, 3
  - Files: docs/client-packages.md, client/tests/Pernix.OutboxRelay.Client.Docs.Unit.Tests/GuideErrorTextTests.cs
  - Agent: any
  - Verify: `dotnet test client/tests/Pernix.OutboxRelay.Client.Docs.Unit.Tests` green
  - Purpose: Req 4 AC1-AC4, Req 5 AC2-AC3, design C8, D6, foreman Q1 O1 and R1 ruling.
  - § EF Core queue Commit rules: add E9 bullet (four points: `SaveChanges[Async]`, enqueue, `PublishAsync(DbContext, …)`, `Commit[Async]`).
  - "End without commit": savepoint bullet -> Req 3 behaviour (LIFO truncation, EF's own per-save savepoints ignored) + limit (Req 3 AC8). Rollback bullet: rollback after bypassed commit logs Warning.
  - "Remaining loss case": rewrite per Req 4 AC1 verbatim list, cite `pernix-architecture/adr/0001-transactional-row-writer-pattern.md` Clarification (2026-12-08) and Amendment (2026-12-09). R1: if `client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Floor.Integration.Tests/FloorCompletionProbePinTests.cs` exists, also state the floor (Npgsql 8.0.5) behaviour pinned there and its effect on detection (foreman ruling: in this section, not only ADR 0021).
  - § Errors EF table: row E9 after E8 (`InvalidOperationException`, first sentence of `OutboxErrors.BypassedCommit` backticked, cause, fix). E3, E5 rows stay. Log table Warning message -> `Discarded <count> queued outbox messages for outbox table <table> in DbContext <context>.`
  - § Discard Warning: fire list adds E9 (logged before throw) and EF rollback after bypassed commit. State Warning carries count, table, context type (`Type.Name` of the `DbContext`).
  - § Compatibility and versioning: add `### Release notes` with `#### 1.1.0`, five items verbatim from design D6 (includes item 4, Warning template change, per foreman Q1 O1). No version in any file (ADR 0013).
  - `GuideErrorTextTests`: add `[InlineData("E9")]`.

- [ ] 7 ADR 0021 + index line
  - Deps: 3
  - Files: docs/adr/0021-ef-queue-bypassed-commit-and-savepoint-truncation.md, docs/adr/README.md
  - Agent: any
  - Verify: ADR follows format of `docs/adr/0020-authorize-otlp-export-with-named-token-provider.md`; `docs/adr/README.md` gains exactly one line; `docs/adr/0008*` unedited (`git diff --stat docs/adr`)
  - Purpose: Req 5 AC1, design C9, D1-D5.
  - Record: E9 detection points (four) and provider-neutral probe; rollback/dispose Warning only (no package throw, audit D7); savepoint LIFO and older-named-savepoint limit; undetected same-connection rebind gap (D5); `UseTransaction` while EF holds a transaction keeps queue (D3); plain `InvalidOperationException` + `OutboxErrors` over a typed exception (outbox style kept, audit trail differs, NG1); copy-not-reference of audit-trail code (ADR 0001 Decision, Principle 3); Warning template gains `{ContextType}` (D4). Link ADR 0001 Clarification (2026-12-08) and Amendment (2026-12-09). State it refines ADR 0008 Requirement 13 loss case L7 ("covered by O15 and the Warning") with E9. R1: if `client/tests/Pernix.OutboxRelay.Client.EntityFrameworkCore.Floor.Integration.Tests/FloorCompletionProbePinTests.cs` exists, record floor behaviour and detection fallback (CE3/Warning).
  - Index line in `docs/adr/README.md` matching existing one-line style.
