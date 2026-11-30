---
status: approved
createdAt: 2026-11-30T08:20:00Z
updatedAt: 2026-11-30T08:20:00Z
approvedAt: 2026-11-30T07:18:31Z
---

# Design: Cloud Run stop budget

**Spec ID:** 2026-11-30-cloud-run-stop-budget
**Requirements:** [requirements.md](./requirements.md)

## Overview

One `TimeSpan` setting, `OutboxRelay:StopBudget`, default `00:00:27`, minimum `00:00:04`. Core derives the three stop deadlines from it proportionally (20/27, 25/27, 27/27), so the default reproduces 20/25/27 s exactly. `RelayStartupValidator` checks `HostOptions.ShutdownTimeout >= StopBudget + 1 s`. All changes live in Core. Providers and destinations do not change: every stop wait is already a Core-side `WaitAsync` that abandons the inner task, and abandoned work leaves rows in the table.

Design decisions:

- **D1. Proportional derivation.** `Drain = Budget × 20/27`, `Final = Budget × 25/27`, `Close = Budget`, integer tick math. One rule, exact at 27 s, no per-phase knob (Req1 AC3, AC7).
- **D2. Minimum 4 s**, derived from phase floors (see [Minimum budget](#minimum-budget)). Not tied to Cloud Run (Req1 AC6).
- **D3. T0 = `IHostApplicationLifetime.ApplicationStopping`.** Today T0 is when `OutboxWorkerService.StopAsync` runs. In an embedding host, services registered after `AddOutboxRelay()` stop first, one after another, and their stop time eats the relay budget before T0. `ApplicationStopping` fires on SIGTERM, before the host's `ShutdownTimeout` window opens. `OutboxStatsService` already uses it (`src/Pernix.OutboxRelay.Core/Stats/OutboxStatsService.cs:39`).
- **D4. Stop guard on loop commands.** Today a session command started during drain (`CheckAsync`, `CommitAsync`, `ReadFailedSummaryAsync`) holds the loop up to the PostgreSQL 5 s deadline. With a 4-9 s budget that overruns. At stop, the term arms `termCts` to cancel at T0 + `Final`. `PostgreSqlOutboxSession.RunAsync` already honours the token at once and abandons the command (`src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlOutboxSession.cs:300-334`).
- **D5. Loss-path dispose capped during stop.** `DeliveryTerm.DisposeDestinationWithinAsync(LossDisposeBound)` (loss and fault paths) uses `min(LossDisposeBound, T0 + Final − now)` once stop is stamped (Req2 AC5).
- **D6. Cut events.** Existing ids keep names. 114 and 115 gain budget and deadline. The stop-path dispose cut gets its own event, 134 `DeliveryStopDisposeIncomplete`, replacing the 116 "stop commit and dispose" step. New 133 `StopBudgetConfigured` at startup when not default.
- **D7. Internal plumbing, no public API break.** New internal `RelayStopBudget`. Public surface gains only `RelayOptions.StopBudget` (`TimeSpan?`). `OutboxWorker` and `OutboxWorkerService` public constructors stay unchanged. The budget travels through `ValidatedOutboxes` (internal property) and an internal init property on `OutboxWorker`.
- **D8. Docs.** New ADR 0016 records D1-D3. ADR 0011 gets a dated amendment note pointing to 0016 (Req7 AC6). No rewrite of accepted text.

## Code Reuse Analysis

### Existing Components to Leverage
- **`RelayOptionsBinder.IsDuration`** (`src/Pernix.OutboxRelay.Core/Configuration/RelayOptionsBinder.cs`): same `hh:mm:ss` rule and message as every other duration. A bare number (days) is refused.
- **`RelayConfigurationValidator`** + `Prefixed`: range check joins the one configuration failure list with `OutboxRelay.` prefix (Req1 AC4).
- **`ValidatedOutboxes`**: existing hand-off from `RelayStartupValidator.StartingAsync` to `OutboxWorkerService.StartAsync`. Carries the budget.
- **`DeliveryTerm` stop machinery**: `StopSignalAt`, `WaitAsync` drain cap, `FinishAsync` commit+dispose under one deadline, `termCts`. Constants become reads of the budget.
- **`OutboxWorker.WaitStopCloseAsync` / `AwaitSessionDisposeAsync`**: re-cap rule unchanged, deadline from the budget (Req2 AC6).
- **`PostgreSqlOutboxSession.RunAsync`**: honours caller token at once, records `abandoned`, dispose then skips unlock and reports `ReleasePending`. D4 relies on it unchanged.
- **`KafkaDestination.DisposeTimeout`**, **`HttpDestination.DisposeAsync`**: unchanged. Core caps the wait. A longer inner bound runs on in the background and dies with the process.
- **`OutboxStatsService` `ApplicationStopping` registration**: pattern for D3.
- **Integration fixtures**: `DeliveryStopTests` (paused broker), `LeaderKillFixture` (second relay delivers), `HttpTestEndpoint`, `RecordingDestinationFactory`, `RelayFactory`.

### Integration Points
- **Configuration**: `OutboxRelay:StopBudget` read beside `Destinations` and `Outboxes`. Env `OutboxRelay__StopBudget`, SSM `.../OutboxRelay/StopBudget` work through the standard providers (ADR 0002), no extra code.
- **Host**: reads root `HostOptions.ShutdownTimeout` (unchanged ownership, ADR 0011).
- **Database**: no schema or SQL change.

## Architecture

```mermaid
graph TD
    CFG["OutboxRelay:StopBudget<br/>(appsettings / env / SSM)"] --> BIND["RelayOptionsBinder.Bind<br/>RelayOptions.StopBudget"]
    BIND --> VAL["RelayConfigurationValidator<br/>duration, >= 00:00:04"]
    VAL --> SV["RelayStartupValidator.StartingAsync<br/>ShutdownTimeout >= budget + 1 s<br/>log 133 if not default"]
    SV --> VO["ValidatedOutboxes.StopBudget<br/>(RelayStopBudget)"]
    VO --> WS["OutboxWorkerService.StartAsync"]
    LT["IHostApplicationLifetime<br/>.ApplicationStopping (T0)"] --> WS
    WS --> OW["OutboxWorker<br/>Close deadline, re-cap"]
    OW --> DT["DeliveryTerm<br/>Drain / Final deadlines, stop guard"]
```

Stop timeline (offsets from T0):

```mermaid
gantt
    dateFormat x
    axisFormat %S s
    section Default 27 s
    Drain sends              :0, 20000
    Commits + dispose        :20000, 25000
    Session close            :25000, 27000
    section Cloud Run 8 s
    Drain sends              :0, 5926
    Commits + dispose        :5926, 7407
    Session close            :7407, 8000
    section Minimum 4 s
    Drain sends              :0, 2963
    Commits + dispose        :2963, 3704
    Session close            :3704, 4000
```

Phases end early when their work is done (today's rule). Only the upper bound moves.

### Modular Design Principles
- `RelayStopBudget` owns derivation and minimum. No other file holds a stop constant.
- Binding, range validation and host check stay in their current files.

## Components and Interfaces

### C1. `RelayStopBudget` (new, `src/Pernix.OutboxRelay.Core/Leadership/RelayStopBudget.cs`, internal)
- **Purpose:** one place for the budget and its derived deadlines.
- **Interfaces:**
  - `internal readonly record struct RelayStopBudget(TimeSpan Budget)`
  - `static readonly TimeSpan DefaultBudget = 00:00:27`, `static readonly TimeSpan MinimumBudget = 00:00:04`, `static readonly TimeSpan HostTeardownMargin = 00:00:01`
  - `static RelayStopBudget Default`
  - `TimeSpan DrainDeadline => TimeSpan.FromTicks(Budget.Ticks * 20 / 27)`
  - `TimeSpan FinalDeadline => TimeSpan.FromTicks(Budget.Ticks * 25 / 27)`
  - `TimeSpan CloseDeadline => Budget`
  - `TimeSpan MinShutdownTimeout => Budget + HostTeardownMargin`
  - `bool IsDefault`
- **Dependencies:** none.
- **Reuses:** replaces `DeliveryTerm.StopDrainDeadline`, `DeliveryTerm.StopFinalDeadline`, `OutboxWorker.StopCloseDeadline`, `RelayStartupValidator.MinShutdownTimeout`.
- Deadlines are computed per access from one `long`. No allocation. Read on the stop path only, never per row (Req2 AC9).

### C2. `RelayOptions` / `RelayOptionsBinder` (changed)
- **Purpose:** bind `StopBudget`.
- **Interfaces:** `public TimeSpan? StopBudget { get; set; }` on `RelayOptions`.
- `Bind`: read `configuration["StopBudget"]`.
  - Absent or empty: `null` (default applies).
  - Not `IsDuration`: binding failure `StopBudget: must be a duration in hh:mm:ss form`. Value never echoed.
  - `StopBudget` has child keys (for example `StopBudget:Drain`): binding failure `StopBudget: unknown setting '<child>'`. Covers Req6 AC3 "unknown sibling key" for the setting's own path. Other root keys stay unchecked, as today ([Migrating from root-level settings](../../configuration.md#migrating-from-root-level-settings)).
- **Reuses:** `IsDuration`, `BindingFailures`.

### C3. `RelayConfigurationValidator` (changed)
- Adds `StopBudget: must be at least 00:00:04` when value `<= 0` or `< MinimumBudget`. Skipped when the binder already failed on that path (existing `boundPaths` rule). Prefixed `OutboxRelay.` by `RelayStartupValidator.Prefixed` (Req1 AC4).

### C4. `RelayStartupValidator` (changed)
- `MinShutdownTimeout` static removed. After configuration validation:
  - Budget valid: `budget = new RelayStopBudget(options.StopBudget ?? DefaultBudget)`. If `ShutdownTimeout < budget.MinShutdownTimeout` add `HostOptions.ShutdownTimeout: must be at least {min:c} to cover the {Budget} s stop budget`. `{Budget}` formats as `0.###` seconds, so default text stays `... at least 00:00:28 to cover the 27 s stop budget` (Req4 AC3).
  - Budget invalid: no `ShutdownTimeout` failure (Req4 AC4).
- On success: `validatedOutboxes.StopBudget = budget`. If `!budget.IsDefault` log 133 `StopBudgetConfigured` (Information): budget, drain, final, close offsets (Req3 AC7).
- Value fixed for the process: read once in `StartingAsync`, never re-read (Req1 AC8).

### C5. `ValidatedOutboxes` (changed)
- `internal RelayStopBudget StopBudget { get; set; } = RelayStopBudget.Default;`

### C6. `OutboxWorkerService` (changed)
- Public constructor unchanged (D7). New `internal IHostApplicationLifetime? Lifetime { get; init; }`. `AddOutboxRelayCore` registers the service with a factory: `ActivatorUtilities.CreateInstance<OutboxWorkerService>(sp)` then sets `Lifetime = sp.GetService<IHostApplicationLifetime>()`. `null` (tests, no lifetime) keeps today's T0 at `StopAsync`.
- `StartAsync`: registers `ApplicationStopping` → `stopping.Cancel()` (D3). Passes `StopBudget` into each `OutboxWorker` via the internal init property.
- `StopAsync`: unchanged (cancel is idempotent, waits loops or host token).

### C7. `OutboxWorker` (changed)
- `internal RelayStopBudget StopBudget { get; init; } = RelayStopBudget.Default;`
- `WaitStopCloseAsync`: `t0 + StopBudget.CloseDeadline`.
- `NewTerm`: passes `StopBudget` to `DeliveryTerm`.
- `CloseAsync` abandon reason: `session close abandoned at stop deadline T0 + {close:c} (stop budget {budget:c})`, still `LeadershipReleasePending` 107 (Req3 AC4, AC6).
- Non-leader stop (Req2 AC7): no change needed. `OpenSessionAsync`, `TryLockAsync`, `DelayAsync` and jitter honour `stoppingToken` at once. `CloseAsync` caps the session close at T0 + budget. Covered by tests.

### C8. `DeliveryTerm` (changed)
- Constructor gains `RelayStopBudget stopBudget` (internal type, internal class).
- `termCts` created as `new CancellationTokenSource(Timeout.InfiniteTimeSpan, time)` so `CancelAfter` follows `TimeProvider`.
- `OnStopping` and the in-loop stamp: after stamping T0, `termCts.CancelAfter(Positive(t0 + Final − now))` once (D4).
- `LoopAsync`: `OperationCanceledException` raised while stopping and `termCts` cancelled goes to `FinishAsync` instead of propagating. Outcomes of the group in that cancelled commit count as uncommitted (Req5 AC2).
- `WaitAsync` drain cap and the loop exit use `DrainDeadline`. `FinishAsync` uses `FinalDeadline`.
- `FinishAsync` observes commits and dispose separately:
  - commits not done: 115 `DeliveryStopCommitIncomplete`.
  - dispose not done: 134 `DeliveryStopDisposeIncomplete` per destination still disposing (main, dead letter).
- `DisposeDestinationWithinAsync` (loss and fault paths): bound `min(LossDisposeBound, Positive(t0 + Final − now))` when `StopSignalAt` is set (D5).

### C9. `DeliveryLog` / `LeadershipLog` (changed)

| Id | Name | Level | Change |
|---|---|---|---|
| 107 | `LeadershipReleasePending` | Warning | Unchanged template. Stop-cut reason text carries close deadline and budget. |
| 114 | `DeliveryStopAbandoned` | Warning | `Stop abandoned {InFlight} in-flight sends for outbox {Outbox} at drain deadline T0 + {Deadline} (stop budget {StopBudget}); rows stay in the table for redelivery` |
| 115 | `DeliveryStopCommitIncomplete` | Warning | `Stop left {Uncommitted} delivered messages uncommitted for outbox {Outbox} at final deadline T0 + {Deadline} (stop budget {StopBudget}); rows stay in the table for redelivery` |
| 116 | `DeliveryWaitAbandoned` | Debug | No longer used for the stop step. Loss and fault dispose keep it. |
| 121 | `DeadLetterDeferredByStop` | Information | Unchanged. |
| 133 | `StopBudgetConfigured` | Information | New. `Stop budget {StopBudget} for every outbox: drain until T0 + {Drain}, commits and dispose until T0 + {Final}, session close until T0 + {Close}` |
| 134 | `DeliveryStopDisposeIncomplete` | Warning | New. `Stop left destination {Destination} of outbox {Outbox} disposing at final deadline T0 + {Deadline} (stop budget {StopBudget}); unsent messages are discarded and their rows stay in the table for redelivery` |

`TimeSpan` parameters are boxed by `LoggerMessage`. Cold path, once per stop.

## Minimum budget

Req1 AC6: smallest budget justified by real phase needs. Under D1 each share is a fixed fraction of the budget, so the tightest floor decides.

| Phase | Share | Real need | Floor | Budget it forces |
|---|---|---|---|---|
| Session close | 2/27 (7.4 %) | `pg_advisory_unlock` (1 round trip, ≤ 10 ms in-region, ≤ 100 ms cross-region) + Npgsql close (Terminate, socket close, no reply wait). Headroom for a TLS close and a GC pause. | 250 ms | 250 ms × 27/2 = 3.375 s |
| Commits + dispose | 5/27 (18.5 %) | One commit group (≤ 100 rows, one statement, 1 round trip) + destination dispose (Kafka destroy without flush, Http synchronous). | 500 ms | 500 ms × 27/5 = 2.7 s |
| Drain | 20/27 (74 %) | Non-zero. Anything shorter than the send round trip only adds duplicates, never loss. | > 0 | any |

Tightest: 3.375 s. Rounded up to whole seconds for a readable setting: **`00:00:04`**. At 4 s: drain 2.963 s, final 3.704 s, close 0.296 s. Meets "≤ 5 s" aim. Cloud Run 8 s and 9 s accepted (Req1 AC5).

A cut at any floor is still safe: an abandoned unlock frees the lock when the process exits and the server sees the socket close (Req5 AC5). Floors bound duplicates and lock hand-off time, not correctness.

## Data Models

### `RelayStopBudget`
```
readonly record struct RelayStopBudget(TimeSpan Budget)
- DrainDeadline: TimeSpan   // Budget.Ticks * 20 / 27
- FinalDeadline: TimeSpan   // Budget.Ticks * 25 / 27
- CloseDeadline: TimeSpan   // Budget
- MinShutdownTimeout: TimeSpan // Budget + 1 s
```

Derived values:

| Budget | Drain | Final | Close | Min `ShutdownTimeout` |
|---|---|---|---|---|
| 27 s (default) | 20 s | 25 s | 27 s | 28 s |
| 9 s | 6.667 s | 8.333 s | 9 s | 10 s |
| 8 s (Cloud Run) | 5.926 s | 7.407 s | 8 s | 9 s |
| 4 s (minimum) | 2.963 s | 3.704 s | 4 s | 5 s |

### `RelayOptions`
```
+ StopBudget: TimeSpan?   // null = 00:00:27
```

Configuration example (Cloud Run):
```json
{
  "HostOptions": { "ShutdownTimeout": "00:00:09" },
  "OutboxRelay": { "StopBudget": "00:00:08" }
}
```

## Error Handling

### Error Scenarios
1. **`StopBudget` not a duration (`"8"`, `"8s"`).**
   - **Handling:** binding failure, startup stage 1.
   - **User Impact:** `StartupFailed`, exit 1, `OutboxRelay.StopBudget: must be a duration in hh:mm:ss form`. No `ShutdownTimeout` failure.
2. **`StopBudget` ≤ 0 or < 4 s.**
   - **Handling:** configuration failure.
   - **User Impact:** `OutboxRelay.StopBudget: must be at least 00:00:04`. No `ShutdownTimeout` failure.
3. **`StopBudget:Drain` or other child key.**
   - **Handling:** binding failure.
   - **User Impact:** `OutboxRelay.StopBudget: unknown setting 'Drain'`.
4. **`ShutdownTimeout` < budget + 1 s.**
   - **Handling:** unprefixed failure in the same list.
   - **User Impact:** `HostOptions.ShutdownTimeout: must be at least 00:00:09 to cover the 8 s stop budget`.
5. **Session command hangs during drain (database paused).**
   - **Handling:** stop guard cancels at T0 + Final (D4). Session abandons the command, loop goes to `FinishAsync`. Remaining commits fail fast (`inFlight` guard signals loss). Close skips unlock.
   - **User Impact:** 115, then 107 with release pending. Rows stay. Lock frees at process exit.
6. **Destination dispose hangs (Kafka destroy blocked on unreachable broker).**
   - **Handling:** `FinishAsync` stops waiting at T0 + Final. Dispose runs on in the background.
   - **User Impact:** 134. Unsent messages discarded, rows stay.
7. **Session lost during stop.**
   - **Handling:** destination dispose capped at T0 + Final (D5). `OutboxWorker.LoseAsync` sees stop and caps at T0 + Close (existing).
   - **User Impact:** 102 `LeadershipLost`, no overrun.
8. **Embedding host services stop slowly.**
   - **Handling:** T0 at `ApplicationStopping` (D3), so the relay stops concurrently with them.
   - **User Impact:** relay done by T0 + budget. Other services' stop time is the host owner's concern within `ShutdownTimeout`.

At-least-once (Req5): no change to commit semantics. A row changes only by a committed outcome. Every cut (send, commit, dispose, close) leaves rows untouched or rolled back (server ends the backend, transaction aborts). `PerKey`/`Strict` recover as after a crash failover (Req5 AC7).

## Testing Strategy

### Unit Testing
- **`RelayStopBudgetTests`** (new): deadlines at 27, 9, 8, 4 s match the table to the tick; default equals `TimeSpan.FromSeconds(20/25/27)` exactly; `MinShutdownTimeout`.
- **`RelayOptionsBinderTests`**: `StopBudget` from JSON and from `EnvironmentVariablesConfigurationProvider` (`OutboxRelay__StopBudget`); bare number refused; `StopBudget:Drain` refused; value never echoed.
- **`RelayStartupValidatorTests`**: default text unchanged (existing assertions); 8 s budget needs 9 s; 9 s needs 10 s; below minimum and non-duration report only the budget failure; 133 logged only when not default.
- **`OutboxWorkerTests`**: existing 27 s tests read `RelayStopBudget.Default.CloseDeadline`. Theory over 27, 9, 8 s: close capped at T0 + budget, re-cap mid-dispose (`AwaitSessionDisposeAsync`), non-leader stop during `OpenSessionAsync`, `TryLockAsync` and retry delay ends by T0 + budget.
- **`DeliveryTerm` stop tests** (`FakeTimeProvider`, fake session and destinations), theory over 27, 9, 8 s: drain cut at `DrainDeadline` logs 114 with budget; commit cut at `FinalDeadline` logs 115; hung dispose logs 134 per destination; hung `CommitAsync` started during drain is cancelled at `FinalDeadline` and the term returns `Stopped` (D4); loss during stop caps dispose (D5); `PerKey`/`Strict` same deadlines.
- **`OutboxWorkerService`**: `ApplicationStopping` stamps T0 before `StopAsync` is called.
- **`AllocationGuardTests`**: unchanged ceilings pass (Req6 AC8).

### Integration Testing
- **`DeliveryStopTests`** becomes a theory over (budget, `ShutdownTimeout`) = (8 s, 9 s), (9 s, 10 s), plus existing default cases unchanged:
  - Kafka, paused broker: stop ends by T0 + budget, 114 and 134 logged, rows kept; `LeaderKillFixture`-style second relay delivers every row (Req6 AC4).
  - Http, `HttpTestEndpoint` holding responses: same assertions (Req6 AC5).
  - PostgreSQL container paused after leadership: host stops within `ShutdownTimeout`, 107 logged with stop reason; second relay delivers after unpause (Req6 AC6).
- **`StatsMetricsTests`**: `StopBudget` constant reads `RelayStopBudget.Default.Budget`.
- **Embedded** (`tests/Pernix.OutboxRelay.Integration.Tests/Embedded`): a hosted service registered after `AddOutboxRelay()` that stops in 3 s does not push the relay past T0 + 8 s (D3).

### End-to-End Testing
- None beyond integration. Cloud Run itself is not run in CI. Docs give the 8 s + 9 s pair (Req7 AC5).

## Docs (Req7)

- `README.md:149`: `relay/v1.1.0` and `client/v1.0.0` released, tag links `https://github.com/Pernix-Labs/pernix-outbox-relay/releases/tag/relay/v1.1.0` and `.../client/v1.0.0`.
- `README.md:332`, `docs/embedding.md:162`, `docs/runbook.md:85`, `docs/architecture/outbox-relay-host.md:107`: budget-relative wording, default 27 s.
- `docs/delivery.md` Graceful stop: setting, D1 rule, derived-values table, T0 = `ApplicationStopping`, events 114, 115, 107, 121, 133, 134, `ShutdownTimeout` rule. Events table rows 133, 134.
- `docs/configuration.md`: `StopBudget` row (type, default, minimum, env form) and the two failure texts under Startup validation.
- `docs/runbook.md`: Cloud Run subsection, `OutboxRelay:StopBudget` `00:00:08` + `HostOptions:ShutdownTimeout` `00:00:09`.
- `docs/adr/0016-configurable-stop-budget.md` (D1-D3, D7). ADR 0011: dated amendment line pointing to 0016.

## Open questions

1. [x] **Q1. T0 moves to `ApplicationStopping` (D3).** Ruling: accept D3. Starting the relay stop at `ApplicationStopping` only makes it start sooner, rows stay safe, DI singletons are disposed after all hosted services stop. It changes stop ordering for embedders even with the default budget, so: record it in ADR 0016 as a behaviour change, add one line to `docs/embedding.md` (relay stops concurrently with other hosted services from `ApplicationStopping`), keep the embedded slow-service test.
2. [x] **Q2. Minimum rounded to 4 s.** Ruling: accept `00:00:04`, documented with the 3.375 s derivation.

## Links

- ADRs: [0002](../../adr/0002-load-ssm-config-once-below-env-vars.md), [0003](../../adr/0003-leadership-by-postgresql-session-advisory-lock.md), [0004](../../adr/0004-unconfirmed-send-is-a-destination-fault.md), [0005](../../adr/0005-allocation-conscious-hot-path.md), [0006](../../adr/0006-leader-only-stats-polling-on-a-per-outbox-pool.md), [0011](../../adr/0011-relay-config-section-and-hosting-package.md), new 0016.
- Related specs: [2026-11-26-http-destination](../2026-11-26-http-destination/requirements.md), [2026-11-21-embeddable-relay](../2026-11-21-embeddable-relay/requirements.md).
- Architecture docs: [outbox-relay-host.md](../../architecture/outbox-relay-host.md).
