---
status: approved
createdAt: 2026-11-30T07:10:00Z
updatedAt: 2026-11-30T08:20:00Z
approvedAt: 2026-11-30T07:12:20Z
---

# Requirements: Cloud Run stop budget

**Spec ID:** 2026-11-30-cloud-run-stop-budget
**Author:** Architect (Orca task task_f694210e17fb)

## Introduction

Base: `main` `ef24eec` (tags `relay/v1.1.0`, `client/v1.0.0`). Make the relay's stop budget a declarative setting so a leader stops inside Cloud Run's SIGTERM-to-SIGKILL window (10 s). Adopter forvox hosts must stop within about 9 s. Default behaviour for existing configs stays as is. Also fix the README release status.

Human principles (from brief): flexible, unopinionated, low-alloc hot path (ADR 0005), declarative config, clear descriptive naming.

Current state, relevant facts:
- Stop deadlines are fixed constants, all counted from stop signal T0:
  - `DeliveryTerm.StopDrainDeadline` = 20 s (`src/Pernix.OutboxRelay.Core/Delivery/DeliveryTerm.cs:32`). Drain sends in flight, commit outcomes as they arrive. At expiry: `DeliveryStopAbandoned` (event 114).
  - `DeliveryTerm.StopFinalDeadline` = 25 s (`DeliveryTerm.cs:33`). Remaining commits run concurrently with dispose of main and dead-letter destinations (no flush). At expiry: `DeliveryStopCommitIncomplete` (event 115), `DeliveryWaitAbandoned` ("stop commit and dispose").
  - `OutboxWorker.StopCloseDeadline` = 27 s (`src/Pernix.OutboxRelay.Core/Leadership/OutboxWorker.cs:21`). Session close (unlock, connection dispose). At expiry: `LeadershipReleasePending` (event 107), "session close abandoned at stop deadline".
- `RelayStartupValidator.MinShutdownTimeout` = `StopCloseDeadline` + 1 s = 28 s. Lower `HostOptions.ShutdownTimeout` fails startup: `HostOptions.ShutdownTimeout: must be at least 00:00:28 to cover the 27 s stop budget` (unprefixed, root host setting, ADR 0011).
- Image `appsettings.json` sets `HostOptions:ShutdownTimeout` `00:00:28`. .NET default 30 s passes.
- Inner bounds that do not know the budget: Kafka `KafkaDestination.DisposeTimeout` 5 s, PostgreSQL `PostgreSqlSessionSettings.DeadlineSeconds` 5 s (unlock and command timeout), `OutboxWorker.SessionDisposeBound` 10 s, `DeliveryTerm.LossDisposeBound` 5 s. Core caps each stop wait at its phase deadline and abandons the inner task on expiry.
- `IOutboxSession.DisposeAsync` and `IDestination.DisposeAsync` take no deadline or token.
- At-least-once today: a row is deleted or updated only by a committed outcome. Abandoned sends and uncommitted outcomes leave rows in the table for the next leader. A send the endpoint did not confirm is a `DestinationFault` (ADR 0004). If the unlock is abandoned, the lock frees when the server drops the backend (socket close at process exit, or keepalive timeout).
- Stats polling (ADR 0006) and readiness flip on SIGTERM are not part of the leader stop budget.
- Docs stating the fixed budget: `README.md:332`, `docs/delivery.md:93-95`, `docs/embedding.md:162`, `docs/runbook.md:85`, `docs/architecture/outbox-relay-host.md:107`, `docs/adr/0011-relay-config-section-and-hosting-package.md:64`.
- `README.md:149` says "No version is released yet". Tags `relay/v1.0.0`, `relay/v1.1.0`, `client/v1.0.0` exist.

## Alignment with Product Vision

`docs/product.md` principle 1 "Configured only": a Cloud Run adopter sets the budget in config, no relay code. Principle 2 "At least once, never lost": a shorter budget may cut work, never lose it. Key feature 6: graceful stop on Cloud Run still releases the lock promptly, so failover stays in seconds.

## Goals

- **G1.** One declarative setting sets the relay stop budget. Unset, behaviour is identical to today (27 s, phases at 20/25/27 s).
- **G2.** With a budget of 8 s or 9 s every stop phase (drain sends, commit and dispose destinations, close session) ends by T0 + budget, for every `Ordering.Mode` and for Kafka and Http destinations.
- **G3.** Work cut short by a phase deadline is logged with an event naming the phase, the outbox and what was cut.
- **G4.** Startup check on `HostOptions.ShutdownTimeout` derives from the configured budget.
- **G5.** At-least-once holds under any valid budget: cut work is redelivered, never lost.
- **G6.** Tests cover 8 s and 9 s budgets, including integration tests with Kafka and Http destinations.
- **G7.** README states released versions with links to tags. Docs that state the fixed 27 s budget describe the setting.

## Non-goals

- **NG1.** Flushing Kafka producers on stop. Today's dispose discards unsent messages and rows stay for redelivery. A flush would add time to a shorter budget for no correctness gain.
- **NG2.** Changing delivery, ordering, retry, pause or leadership semantics outside stop. Only stop deadlines move.
- **NG3.** Changing inner bounds outside stop (`SessionCommandBound`, PostgreSQL `DeadlineSeconds`, keepalives, Kafka `DisposeTimeout` on lock loss, `SendBound`). Leader-loss and lock-release bounds depend on them (`PostgreSqlSessionSettings.cs:3`).
- **NG4.** Changing the image default `HostOptions:ShutdownTimeout` `00:00:28` or the .NET host shutdown itself. Host-owned (ADR 0011).
- **NG5.** Cloud Run deployment manifests, Terraform or a Cloud Run runbook beyond the settings needed. Adopter-owned.
- **NG6.** Per-outbox budgets. Stop is one host-wide event bounded by one `ShutdownTimeout`. Revisit on demand.
- **NG7.** Stats polling and health endpoint stop timing. Not part of the leader budget.

## Requirements

### Requirement 1: Stop budget setting

**User Story:** As an operator on Cloud Run, I want to set the relay stop budget in config, so that the relay stops before SIGKILL.

#### Acceptance Criteria

1. WHEN relay binds configuration THEN it SHALL read one `TimeSpan` setting `OutboxRelay:StopBudget` from the `OutboxRelay` section root, bound with the existing strict rules (`RelayOptionsBinder`, unknown keys refused).
2. IF the setting is absent THEN budget SHALL be 27 s and every phase deadline SHALL equal today's (20 s, 25 s, 27 s).
3. WHEN the setting is present THEN every stop deadline SHALL derive from it by one rule documented in design. Default 27 s SHALL reproduce 20/25/27 s exactly.
4. IF the value is not a valid `TimeSpan`, is not positive, or is below the minimum budget defined in design THEN startup SHALL fail with `OutboxRelay.StopBudget: ...` naming the minimum, in the same failure list as other relay settings.
5. WHEN the value is 8 s or 9 s THEN startup SHALL accept it. The minimum SHALL be at most 8 s.
6. WHEN design sets the minimum THEN it SHALL be the smallest budget justified by real phase needs (unlock round trip, socket close, non-zero drain share), documented with its derivation in design, aiming at 5 s or less if that holds. It SHALL NOT be anchored to the Cloud Run window.
7. WHEN the setting is bound THEN it SHALL be a single `TimeSpan`. Per-phase overrides SHALL NOT exist.
8. WHEN the setting is read THEN the value SHALL be fixed for the process. Reload SHALL NOT change it.
9. WHEN the budget is set as env var (`OutboxRelay__StopBudget`) or in SSM (ADR 0002) THEN it SHALL bind the same as other `OutboxRelay` settings.

### Requirement 2: Every stop phase bounded by the budget

**User Story:** As an operator, I want each stop phase to fit inside the budget, so that the leader releases its lock before the platform kills the process.

#### Acceptance Criteria

1. WHEN stop signal arrives at T0 THEN the leader SHALL stop reading and starting sends, dead letters included (as today), and SHALL drain sends in flight until the drain deadline.
2. WHEN the drain deadline passes OR no sends remain in flight THEN remaining commits and dispose of main and dead-letter destinations SHALL run until the final deadline.
3. WHEN the final deadline passes OR commits and dispose finish THEN the session close SHALL run until T0 + budget.
4. WHEN the budget is 8 s or 9 s THEN drain deadline < final deadline < T0 + budget, each phase SHALL get a non-zero share, and the session close share SHALL be at least the minimum defined in design.
5. WHILE stopping, no inner bound (Kafka `DisposeTimeout`, PostgreSQL command timeout, `SessionDisposeBound`, `LossDisposeBound`, `SendBound`) SHALL extend a wait past its phase deadline.
6. WHEN a session dispose started without stop (lock loss, worker fault) and stop arrives mid-dispose THEN the wait SHALL be re-capped at T0 + budget (today's `AwaitSessionDisposeAsync` rule, budget-derived).
7. WHEN stop arrives on a worker that is not leader (waiting for lock, opening a session) THEN the worker SHALL return by T0 + budget and SHALL release any session it opened.
8. WHEN all workers are done THEN relay hosted services SHALL complete by T0 + budget, measured with `TimeProvider`.
9. WHEN phase deadlines are computed THEN they SHALL be computed once (startup or term creation), not per row. The read, send and commit path SHALL allocate nothing new for the budget (ADR 0005). `AllocationGuardTests` ceilings SHALL NOT rise.
10. WHEN `Ordering.Mode` is `None`, `PerKey` or `Strict` THEN the same phase deadlines SHALL apply.

### Requirement 3: Cut work logged

**User Story:** As on-call, I want a clear log event for every piece of work a deadline cut, so that I know a short budget cost a redelivery and not a loss.

#### Acceptance Criteria

1. WHEN the drain deadline cuts sends in flight THEN relay SHALL log `DeliveryStopAbandoned` (114) with outbox and count.
2. WHEN the final deadline cuts commits THEN relay SHALL log `DeliveryStopCommitIncomplete` (115) with outbox and uncommitted count.
3. WHEN the final deadline cuts a destination dispose THEN relay SHALL log a Warning event naming the outbox, the destination and the phase. Today's generic `DeliveryWaitAbandoned` text SHALL be replaced or complemented per design.
4. WHEN the budget cuts the session close THEN relay SHALL log `LeadershipReleasePending` (107) with reason "session close abandoned at stop deadline".
5. WHEN rows needing a dead letter stay untouched on stop THEN relay SHALL log `DeadLetterDeferredByStop` (121) as today.
6. WHEN any cut event is logged THEN it SHALL carry the configured budget and the phase deadline that expired. Message text SHALL state that affected rows stay in the table for redelivery.
7. WHEN the setting is not the default THEN relay SHALL log once at startup (Information) the budget and the derived phase deadlines.
8. WHEN existing event ids are reused THEN ids and names SHALL NOT change. New events SHALL take free Core ids (after 132), listed in `docs/delivery.md`.

### Requirement 4: Startup check derived from the budget

**User Story:** As embedder or operator, I want the host shutdown check to follow my budget, so that a Cloud Run `ShutdownTimeout` passes startup.

#### Acceptance Criteria

1. WHEN relay validates at startup THEN minimum `HostOptions.ShutdownTimeout` SHALL be budget + 1 s host teardown margin.
2. IF `HostOptions.ShutdownTimeout` < that minimum THEN startup SHALL fail with `HostOptions.ShutdownTimeout: must be at least <min:c> to cover the <budget> stop budget`, unprefixed (ADR 0011).
3. WHEN budget unset AND `ShutdownTimeout` is `00:00:28` or more THEN startup SHALL pass, and failure text for lower values SHALL equal today's text.
4. WHEN budget invalid THEN relay SHALL report the budget failure and SHALL NOT also report a `ShutdownTimeout` failure computed from it.

### Requirement 5: At-least-once preserved

**User Story:** As consuming team, I want no message lost when stop cuts work, so that a short budget only costs duplicates.

#### Acceptance Criteria

1. WHEN the drain deadline abandons a send THEN its row SHALL stay in the table unchanged (no delete, no retry count change) and the next leader SHALL deliver it.
2. WHEN a send was confirmed but its outcome not committed by the final deadline THEN the row SHALL stay and the next leader SHALL deliver it again (duplicate allowed).
3. WHEN a commit is abandoned mid-flight THEN the row SHALL end either committed or untouched, never partially updated (existing transaction rule).
4. WHEN a destination dispose discards unsent messages THEN their rows SHALL stay in the table.
5. WHEN the session close is abandoned THEN the lock SHALL free when the backend ends, and a standby SHALL take over and deliver the remaining rows.
6. WHEN process is killed at T0 + budget + margin (SIGKILL) THEN no row SHALL be lost.
7. WHEN `PerKey` or `Strict` stop cuts work THEN order guarantees after redelivery SHALL be the same as after a crash failover today.

### Requirement 6: Tests for 8 s and 9 s budgets

**User Story:** As maintainer, I want tests at the Cloud Run budget, so that a regression past SIGKILL fails CI.

#### Acceptance Criteria

1. WHEN unit tests run THEN they SHALL cover, with `FakeTimeProvider`: default budget yields 20/25/27 s, 8 s and 9 s budgets yield the design's deadlines, each phase cut at its deadline logs its event (Req3), session dispose re-cap at T0 + budget, non-leader stop by T0 + budget.
2. WHEN unit tests run THEN `RelayStartupValidatorTests` SHALL cover: default text unchanged, budget-derived minimum, invalid and below-minimum budget, budget failure suppresses derived `ShutdownTimeout` failure.
3. WHEN unit tests run THEN binding tests SHALL cover the setting in JSON and env var form, and an unknown sibling key refused.
4. WHEN integration tests run with Kafka (Testcontainers) AND 8 s budget with `ShutdownTimeout` 9 s, and again with 9 s budget with `ShutdownTimeout` 10 s, THEN a stop with sends stuck in flight (broker unreachable or paused) SHALL complete by T0 + budget, log the cut events, and a second relay SHALL deliver every row afterward.
5. WHEN integration tests run with Http (local endpoint that holds responses) AND each AC4 budget and `ShutdownTimeout` pair THEN same as AC4.
6. WHEN integration tests run with 8 s and with 9 s budget (each with `ShutdownTimeout` = budget + 1 s) AND a session close that hangs THEN host SHALL stop within `ShutdownTimeout` and log `LeadershipReleasePending`.
7. WHEN existing stop tests (`DeliveryStopTests`, `OutboxWorkerTests`, `StatsMetricsTests`) run THEN they SHALL pass with default budget unchanged, reading deadlines from the budget source instead of literals 27/28 where they mean the budget.
8. WHEN allocation guard and benchmarks run THEN no cell SHALL exceed current ceilings.

### Requirement 7: Docs and README

**User Story:** As adopter, I want docs that state the setting and the released versions, so that I can configure Cloud Run and install a released version.

#### Acceptance Criteria

1. WHEN README read THEN `README.md:149` SHALL state that `relay/v1.1.0` and `client/v1.0.0` are released, with links to the tags (`https://github.com/Pernix-Labs/pernix-outbox-relay/releases/tag/relay/v1.1.0`, `.../client/v1.0.0`), and SHALL drop "No version is released yet" and "The first tags will be".
2. WHEN `docs/delivery.md` Graceful stop read THEN it SHALL describe the setting, default 27 s, the derivation rule, phase deadlines for default, 8 s and 9 s, the cut events and the `ShutdownTimeout` rule.
3. WHEN `docs/configuration.md` read THEN it SHALL list the setting with type, default, minimum and env var form.
4. WHEN `README.md:332`, `docs/embedding.md:162`, `docs/runbook.md:85`, `docs/architecture/outbox-relay-host.md:107` read THEN fixed-27-s statements SHALL refer to the configured budget with default 27 s.
5. WHEN Cloud Run guidance read (`docs/runbook.md` or `docs/embedding.md`, per design) THEN it SHALL give `OutboxRelay:StopBudget` `00:00:08` and `HostOptions:ShutdownTimeout` `00:00:09` for the 10 s SIGTERM-to-SIGKILL window.
6. WHEN ADR 0011 text states `≥ 00:00:28` THEN design SHALL decide amend or supersede note. Accepted ADR decisions SHALL NOT be rewritten in place.

## Non-Functional Requirements

### Code Architecture and Modularity
- Budget and phase derivation in one Core type. `DeliveryTerm`, `OutboxWorker` and `RelayStartupValidator` read it, no duplicate constants.
- Providers and destinations get no new required members unless design shows Core caps cannot bound a phase. Any added member is optional with a default that keeps today's behaviour.

### Performance
- No per-row or per-send work or allocation added (ADR 0005).

### Security
- Budget failure text echoes no secret. Setting is not secret.

### Reliability
- At-least-once under any valid budget (Req5). Default budget behaviour identical to `ef24eec`.

### Usability
- One setting, one name, descriptive. Startup failures name the setting and the minimum.

## Open questions

1. [x] **Q1. What does "~9 s" bound, and what host margin applies?** Ruling: O1. Keep 1 s host margin. Cloud Run guidance: `OutboxRelay:StopBudget` 8 s + `HostOptions:ShutdownTimeout` 9 s. Tests at 8 s and 9 s budgets.
2. [x] **Q2. Setting name and shape.** Ruling: single `TimeSpan` `OutboxRelay:StopBudget`, no per-phase overrides.
3. [x] **Q3. Minimum budget.** Ruling: do not anchor the minimum to Cloud Run. Minimum = the smallest budget design can justify from real phase needs (unlock round trip + socket close + non-zero drain share), documented with its derivation in design. Aim at 5 s or less if that holds, so shorter platform windows also fit. Req1 AC5: minimum at most 8 s (8 s and 9 s accepted).
