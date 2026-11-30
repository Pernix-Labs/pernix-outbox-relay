---
status: approved
createdAt: 2026-11-30T19:51:00Z
updatedAt: 2026-11-30T19:57:06Z
approvedAt: 2026-11-30T19:57:06Z
---

# Design: CI integration tests

**Spec ID:** 2026-11-30-ci-integration-tests
**Requirements:** [requirements.md](./requirements.md)

## Overview

Three changes. No workflow or release-unit change (G4). One product change in `DeliveryTerm` (D1), inside NG5 because the root cause proves the race window (foreman ruling).

- **D1 (Req 1).** `DeliveryTermWakeRaceTests` flake root cause found by repro: a stop signal landing after `RunAsync`'s `finally` disposed `termCts` runs `StampStop` on a disposed CTS. The product catches the `ObjectDisposedException`, the test's first-chance hook counts it. Fix the cause: dispose the stop registration before `termCts`. Keep the catch as a defensive guard, unreachable after the fix (foreman ruling). Test filter unchanged.
- **D2 (Req 2).** Stop-budget asserts measure `host.StopAsync` wall time, which includes host teardown outside the relay bound. Measure T0 (`ApplicationStopping`) to relay loop end instead, reusing the pattern `EmbeddedStopOrderTests` already uses.
- **D3 (Req 3).** Add CI test facts to `docs/development.md` CI/CD section.

## Root cause record (Req 1 AC1)

Repro, 2026-11-30, `main` `95038f0`, Apple M5 12 cores:
- Build: `dotnet build tests/Pernix.OutboxRelay.Unit.Tests -c Release --artifacts-path <scratch>/art`.
- Load: 24 `yes > /dev/null` processes (2x cores).
- Run: `<art>/bin/Pernix.OutboxRelay.Unit.Tests/release/Pernix.OutboxRelay.Unit.Tests -class "Pernix.OutboxRelay.Unit.Tests.Delivery.DeliveryTermWakeRaceTests"`, 40 times. ~2 s per run idle.
- Result: 2/40 failed (runs 17, 36), plus 1/4 full-suite runs. Identical failure each time.

Failing assertion `DeliveryTermWakeRaceTests.cs:58` (`invalidOperation.IsEmpty`), message:

```
1 InvalidOperationException exception(s) from the term under test:
System.InvalidOperationException: The CancellationTokenSource has been disposed.
  at DeliveryTerm.StampStop(Int64 ticks)  DeliveryTerm.cs:809   termCts.CancelAfter(...)
  at DeliveryTerm.OnStopping()            DeliveryTerm.cs:795
  at DeliveryTerm.<RunAsync>b__61_0       DeliveryTerm.cs:88    stopping.UnsafeRegister callback
  at CancellationTokenSource.ExecuteCallbackHandlers
  at DeliveryTermWakeRaceTests ... RunTermAsync  stop task: stopping.Cancel()
 ---> System.ObjectDisposedException: The CancellationTokenSource has been disposed.
```

Mechanism:

```mermaid
sequenceDiagram
    participant L as Lost path (term thread)
    participant S as stop task (stopping.Cancel)
    L->>L: RunAsync finally: termCts.Cancel(), wakeTimer.Dispose(), lostWake.Dispose()
    L->>L: finally: termCts.Dispose()
    S->>S: stopping.Cancel() runs OnStopping (registration still live)
    S->>S: StampStop: termCts.CancelAfter -> ObjectDisposedException (first chance)
    S->>S: catch (ObjectDisposedException) {} at DeliveryTerm.cs:811 -> handled
    L->>L: method exit: stopRegistration.Dispose() (using var, after finally)
```

- `stopRegistration` is a `using var` declared before `try`, so it is disposed after `finally` disposes `termCts`. A stop signal landing in that window runs `StampStop` on a disposed CTS.
- `StampStop` catches `ObjectDisposedException` (`DeliveryTerm.cs:811`). The term has already ended, so a stop stamp has nothing to arm. No behaviour effect today, no unhandled or unobserved exception. After C1.1 the catch is unreachable in normal flow; it stays as a defensive guard.
- `ObjectDisposedException` derives from `InvalidOperationException`. `OnFirstChance` (`DeliveryTermWakeRaceTests.cs:150`) records every first-chance `InvalidOperationException` with a term frame on the stack, handled or not. So the test sees it.
- Only under load: end mode 2 (lost and stopping at once) needs the stop task to run inside the `termCts.Dispose()`-to-method-exit window. Starvation widens the window.

Verdict: product race window, benign today but real (Req 1 AC2, foreman ruling). Close it in product code (C1). Catch stays defensive. Test filter stays as is, so any future first-chance `InvalidOperationException` from the term, incl. an `ObjectDisposedException` the catch swallows, still fails a test. Other hypotheses (`TermBound` timeout, send-count floor, cross-test attribution) did not occur in 44 loaded runs; no evidence for them.

## Code Reuse Analysis

### Existing Components to Leverage
- **`EmbeddedStopOrderTests` timing pattern** (`Embedded/EmbeddedStopOrderTests.cs:52-69`): `ApplicationStopping.Register` stamps T0, `status.Loop.ContinueWith(..., ExecuteSynchronously)` stamps relay end. Extracted into `RelayStopClock` (C2) and reused by every stop-budget test.
- **`OutboxWorkerService` T0** (`OutboxWorkerService.cs:32-35`): product T0 is `ApplicationStopping`. C2 uses the same signal, so test and product measure from the same instant.
- **`OutboxRuntimeStatus.Loop`**: per-outbox worker loop task, ends after session close (`CloseDeadline` = budget). The product-bounded end.
- **`RelayStopBudget.HostTeardownMargin`** (1 s, internal, visible to `Integration.Tests`): existing product allowance between `CloseDeadline` and `MinShutdownTimeout`. Reused as the only tolerance (C3).
- **`DeliveryStopTests.StopBudgets`, `WithStopBudget`, `StartedHost`, `Logged`**: unchanged.

### Integration Points
- **pernix-ci `dotnet-test`**: unchanged. Tests run as today in `unit (relay)` and `unit (client)`.
- **xunit.v3 collections**: not used by default (C4 fallback only).

## Architecture

```mermaid
graph TD
    subgraph R1 [Req 1: product + unit]
        RA[DeliveryTerm.RunAsync finally] -->|stopRegistration.Dispose before termCts.Dispose| ST[StampStop never sees disposed CTS]
        UT[DeliveryTermStopRegistrationTests] -->|holds OnStopping in window| RA
        WR[DeliveryTermWakeRaceTests] -->|unchanged, full IOE filter| ST
    end
    subgraph R2 [Req 2: integration]
        DS[DeliveryStopTests] --> C2[RelayStopClock]
        HS[HttpStopTests] --> C2
        ES[EmbeddedStopOrderTests] --> C2
        C2 -->|T0| AS[IHostApplicationLifetime.ApplicationStopping]
        C2 -->|end| LP[OutboxRuntimeStatus.Loop per outbox]
        SM[StatsMetricsTests] -->|keeps host-level stop, justified| HST[host.StopAsync]
    end
    subgraph R3 [Req 3: docs]
        DEV[docs/development.md CI/CD]
    end
```

## Components and Interfaces

### C1 Close the stop-registration window in `DeliveryTerm` (Req 1)

Choice: product fix. Narrowed filter rejected (below).

**C1.1 Product change** (`src/Pernix.OutboxRelay.Core/Delivery/DeliveryTerm.cs`):
- `RunAsync` line 88: `using var stopRegistration = ...` becomes a plain local `var stopRegistration = stopping.UnsafeRegister(...)`, still declared immediately before the outer `try`.
- Outer `finally` splits into a nested `try`/`finally`. Existing statements keep their order; only the registration dispose is added, in the inner `finally`:
  ```csharp
  finally
  {
      try
      {
          results.Writer.TryComplete();
          termCts.Cancel();
          wakeTimer?.Dispose();
          lostWake.Dispose();
          if (!destinationDisposed)
          {
              await DisposeDestinationWithinAsync(LossDisposeBound).ConfigureAwait(false);
          }
      }
      finally
      {
          // Waits for a running OnStopping, so StampStop never meets a disposed termCts. Runs on every exit path.
          stopRegistration.Dispose();
      }

      termCts.Dispose();
      status.TrackSendDeadline(null);
  }
  ```
- **Disposal guaranteed on all exit paths:** normal return, `OutboxSessionLostException` path, any fault from the loop, and a throw from any statement in the outer `finally` (`termCts.Cancel()` can throw `AggregateException` from token callbacks; timer, `lostWake` or destination dispose) all reach the inner `finally`. Same guarantee as `using var` today. `CancellationTokenRegistration.Dispose()` does not throw. Nothing runs between `UnsafeRegister` and the outer `try`, so no window before protection.
- **Ordering:** on the normal path the inner `finally` runs right before `termCts.Dispose()`, after `DisposeDestinationWithinAsync`. On a throw path `termCts.Dispose()` and `TrackSendDeadline(null)` are skipped, exactly as today (not moved into the inner `finally`, so no other behaviour changes); the registration is still disposed, so no `OnStopping` can reach that term later.
- **Registration live during destination dispose:** `DisposeDestinationWithinAsync` (`:938-944`) reads `StopSignalAt` to cap the loss dispose at `t0 + finalDeadline`. It sits inside the inner `try`, so a stop arriving during that dispose still stamps. Placement at the top of `finally` would break this.
- **Allocation:** none added. The registration was already hoisted into the async state machine as a field (`using var` across `await`); the nested `try`/`finally` is control flow in the same state machine, which is allocated once per term today. No closure, no extra box, no new `await`.
- `StampStop` `:807-813`: keep `try`/`catch (ObjectDisposedException)` unchanged in behaviour. Replace its comment: defensive, unreachable after the disposal-order fix; an exception thrown from a cancellation callback surfaces in the caller of `Cancel()` (`ApplicationStopping`), so a regression must not break host shutdown in production. Any hit still raises a first-chance `ObjectDisposedException`, which fails `DeliveryTermStopRegistrationTests` (C1.2) and `DeliveryTermWakeRaceTests` (foreman ruling).

**Other paths to `termCts` after dispose** (checked, none):

| Entry | Thread | Touches `termCts` | After `termCts.Dispose()`? |
|---|---|---|---|
| `OnStopping` (stop registration) | stop signaller | `StampStop` -> `CancelAfter` | Yes today. Closed by C1.1. |
| In-loop `StampStop` `:143` | loop | `CancelAfter` | No: loop ends before `finally`. |
| `Wake` (wake timer, `lostWake`) | timer / lost signaller | no, channel only | n/a. Both disposed earlier in `finally`; late call meets completed channel (`:112` comment). |
| `CancelAsync` `:886`, `:923` | loop (`FinishAsync`, `LoseAsync`) | yes | No: before `finally`. |
| `termCts.Token` `:131`, `:427` (`Dispatch`), `:735` (dead-letter send) | loop | yes | No: loop-driven. |
| `PendingSend` send completions | pool | captured `CancellationToken` (`:1044`), not CTS | Token reads are safe after dispose. |
| `DisposeOffLoop` tasks abandoned by bound | pool | no | n/a. |

**Blocking and deadlock:** `CancellationTokenRegistration.Dispose()` waits for a callback running on another thread. `OnStopping` holds no lock the term thread owns: `StampStop` (`Interlocked`, `CancelAfter` on a live, already-cancelled CTS is a no-op), `Wake` (`TryWrite` on the completed channel returns false). If the callback runs on the term thread itself, `Dispose` does not wait (runtime same-thread check). Channel is `SingleReader` with default async continuations off; an inline continuation that ends the loop inside `OnStopping`'s `Wake` reaches `Dispose` on the callback thread, which is the same-thread case. Worst-case wait = one `OnStopping` execution (µs).

**Allocation (ADR 0005):** none added. `CancellationTokenRegistration` is a struct; `Dispose()` returns `bool`; same single dispose as today, only earlier. Runs once per term, not per message. `AllocationGuardTests` ceilings unchanged (C5).

**C1.2 Failing-first unit test** (new `tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermStopRegistrationTests.cs`):
- Deterministic hold of `OnStopping` inside the window via the injected `TimeProvider`: test-only `GatedClock : TimeProvider` delegating to `TimeProvider.System`, overriding `GetUtcNow()` to block on a gate when called on one armed thread id. `OnStopping` calls `time.GetUtcNow()` first (`:795`), so the callback is held as "running" before it touches `termCts`.
- Steps:
  1. Term over `FakeOutboxSession` (rows inserted) and a destination whose `DisposeAsync` sets `disposed`.
  2. Dedicated `Thread` arms the gate for itself, calls `stopping.Cancel()`, records any exception. Test waits until the gate is entered.
  3. `session.SignalLost()`. Loop sees `Lost` first (`:134`), `LoseAsync` disposes the destination, `finally` runs.
  4. After `disposed` is set, hold the gate 200 ms more, then release.
  5. Assert: `stopping.Cancel()` threw nothing; no first-chance `ObjectDisposedException` on the stop thread (the defensive catch swallows it, so the first-chance hook is the detector) (hook filtered by that thread id, so no cross-test attribution); term result `Lost` within 10 s.
- Base code: `termCts.Dispose()` runs microseconds after the destination dispose, then method exit blocks on the `using` registration waiting for the held callback. Release -> `CancelAfter` on disposed CTS -> first-chance `ObjectDisposedException` (caught by today's catch, seen by the thread-filtered hook). Test fails.
- Fixed code: `finally` blocks in `stopRegistration.Dispose()` before `termCts.Dispose()`. Release -> `CancelAfter` on live CTS. Test passes.
- 200 ms hold only affects detection on base code (starvation > 200 ms gives a false pass there). Fixed code cannot fail on timing.

**C1.3 `DeliveryTermWakeRaceTests`:** unchanged. Full `InvalidOperationException` first-chance filter kept, so it also guards the window. AC4 holds trivially (no bound or size change).

**AC6:** recorded #132230 symptom (test header) is process abort, exit 134, which fails the run regardless of filters. Verified by C5 reintroduction, not assumed.

**Rejected: narrowed test filter** (ignore `ObjectDisposedException` whose stack has `DeliveryTerm.StampStop`). Leaves the window open; filter couples the test to a frame name. Product fix is three lines, no alloc, no new lock, so the narrower test-side option is not needed.

### C2 `RelayStopClock` (Req 2 AC1)
- **File:** new `tests/Pernix.OutboxRelay.Integration.Tests/Delivery/RelayStopClock.cs`.
- **Interface:**
  ```csharp
  internal readonly record struct RelayStop(TimeSpan Relay, TimeSpan Host);

  internal static class RelayStopClock
  {
      // Call after start: every OutboxRuntimeStatus.Loop is set.
      // Relay = ApplicationStopping -> last Loop end. Host = host.StopAsync wall time.
      public static Task<RelayStop> StopAsync(IHost host);
  }
  ```
- **Behaviour:** resolves `IHostApplicationLifetime` and `OutboxRuntimeState` from `host.Services`. Stopwatch started before `ApplicationStopping.Register(() => t0 = clock.Elapsed)`. `Task.WhenAll(loops).ContinueWith(_ => end = clock.Elapsed, ExecuteSynchronously)`. Awaits `host.StopAsync(CancellationToken.None)`, then the continuation with `WaitAsync(1 s)` (as `EmbeddedStopOrderTests` does).
- **Replaces:** `DeliveryStopTests.StopAsync(IHost)` (removed) and the inline clock in `EmbeddedStopOrderTests`.
- **Dependencies:** `Microsoft.Extensions.Hosting`, `Pernix.OutboxRelay.Core.Leadership.OutboxRuntimeState`.

### C3 Assert table (Req 2 AC1, AC2, Usability NFR)

| Site | Today | New | Bound source |
|---|---|---|---|
| `DeliveryStopTests.cs:108` paused broker, budget | `host < budget` | `stop.Relay < budget` | Drain abandoned at 20/27, commits+dispose by 25/27, close fast. Margin 2/27 budget (0.59 s at 8 s) now covers relay timers only, not host teardown. |
| `HttpStopTests.cs:42` held responses, budget | `host < budget` | `stop.Relay < budget` | Same. |
| `EmbeddedStopOrderTests.cs:69` | inline clock `< budget` | `stop.Relay < budget` via C2 | Same; already correct, now shared. |
| `DeliveryStopTests.cs:153` paused PostgreSQL | `host < ShutdownTimeout` | `stop.Relay < budget + CloseAbandonTolerance` | Session close abandoned at `CloseDeadline` = budget exactly; loop ends just after. `CloseAbandonTolerance = RelayStopBudget.HostTeardownMargin` (1 s), named constant, comment cites product margin. Equals test `ShutdownTimeout`, so an overrun past the host kill still fails. |
| `DeliveryStopTests.cs:40,73` default budget | `host < 28 s` | `stop.Relay < RelayStopBudget.Default.Budget` | Default 27 s budget; tighter than today, real slack ≥ 2 s (drain/commit paths). |
| `StatsMetricsTests.cs:125` | `host < 27 s` | unchanged, comment added | Purpose is host stop not blocked by a hanging stats read (stats service is a separate hosted service, not in `Loop`). Slack ≥ 16 s past `ReadBound` 10 s + teardown. |

- Failure message format for every changed assert: `$"relay stop T0+{stop.Relay}, host stop {stop.Host}, bound {bound}, tolerance {tolerance}"`.
- No other tolerance added. Budget asserts keep zero tolerance: relay end before `budget` is the product contract (ADR 0016, Cloud Run SIGKILL).

### C4 Isolation fallback (Req 2 AC3)
- Default: none. Isolating the 10 stop-timing tests in a `DisableParallelization` collection runs them serially after the parallel phase: est. +2 min CI wall, breaks Performance NFR (+1 min).
- Apply only if C5 load runs still fail after C2/C3. Then isolate only the failing class, with comment citing the run, and re-measure CI wall against the NFR. If NFR breaks, escalate; do not widen tolerance.

### C5 Verification recipes (Req 1 AC5, AC6; Req 2 AC4, AC5)
- **Load:** 24 `yes > /dev/null` on a 12-core host (2x cores). Kill after.
- **Req 1 AC2 failing-first:** run C1.2 on base `95038f0` (test only, product unchanged): fails with first-chance `ObjectDisposedException` from `StampStop`. Then apply C1.1: passes. Record both outputs in tasks notes.
- **Req 1 AC5:** C1 applied, `DeliveryTermWakeRaceTests` run 100x under load (~4 min), and C1.2 run 100x under load. Pass 100/100 each. Unfixed rate 2/40 gives P(100 clean by chance) < 1%. 20x is the floor from AC5; 100x recommended, cheap.
- **Req 1 AC6:** temporarily reintroduce #132230 trigger (base `2e8f4c0` shape, per test header comment) and confirm `DeliveryTermWakeRaceTests` fails. Not committed. Record outcome in tasks notes.
- **ADR 0005:** `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests -- --filter-class "Pernix.OutboxRelay.Unit.Tests.Allocation.AllocationGuardTests" --explicit only` green, `AllocationCeilings` unchanged.
- **Req 2 AC5:** under load, 10x `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests -- --filter-class` for `*.DeliveryStopTests`, `*.HttpStopTests`, `*.EmbeddedStopOrderTests`, `*.StatsMetricsTests`. Pass 10/10.
- **Req 2 AC4:** temporary mutation `RelayStopBudget.FinalDeadline => Budget * 26.5 / 27` and `CloseDeadline => Budget + 2 s`; run the classes once; budget asserts and the PostgreSQL assert must fail. Revert, not committed. Record in tasks notes.
- **Req 2 AC6:** PR CI, both units 0 failed.
- Run test binaries from the repo output path. Running from a scratch `--artifacts-path` fails 14 docs tests (`OutboxRelay.slnx not found above ...`); unrelated to load.

### C6 docs (Req 3)
- **File:** `docs/development.md`, CI/CD section, after the `ci.yml` bullet. Facts only:
  - Every PR and push to `main` runs all test projects of each release unit, incl. Testcontainers integration suites. `ubuntu-latest` provides Docker.
  - `tests/Pernix.OutboxRelay.Integration.Tests` references `Pernix.OutboxRelay.Client.PostgreSql`, so it runs in both `relay` and `client` units.
  - `Explicit` facts and env-gated tests (`OUTBOX_RELAY_BROKER_OUTAGE_TEST`, `OUTBOX_RELAY_LEADER_KILL_TEST`) do not run in CI.
  - A tag build that reuses image `sha-<L>` skips tests; they ran on the `main` push that built it.
  - Links: pernix-ci `actions/dotnet-test/README.md` and `actions/release-units/README.md` at `v1.0.1`.

## Data Models

None.

## Error Handling

### Error Scenarios
1. **C5 load run of WakeRace still fails after C1.**
   - **Handling:** new failure mode; record message, re-open root cause. No `TermBound` raise, no filter narrowing without a new ruling.
   - **User Impact:** none; spec blocked until resolved.
2. **Regression reopens the window after C1** (e.g. registration disposed after `termCts` again).
   - **Handling:** defensive catch swallows the `ObjectDisposedException`; the first-chance hooks in C1.2 and `DeliveryTermWakeRaceTests` fail in CI.
   - **User Impact:** none in production: host shutdown unaffected, stop stamp on an ended term has nothing to arm.
3. **`stop.Relay` past budget under load.**
   - **Handling:** genuine relay lateness under starvation. Check message (`Relay` vs `Host`). Apply C4 for that class only, re-check NFR.
   - **User Impact:** none in production; signals the 2/27 margin is thin on that runner.
4. **`Loop` null at `RelayStopClock.StopAsync`.**
   - **Handling:** throw `InvalidOperationException("call after start")`; test bug.

## Testing Strategy

### Unit Testing
- C1.2 `DeliveryTermStopRegistrationTests`: new, failing-first on base, deterministic on fixed code. `DeliveryTermWakeRaceTests` unchanged, guards the window under load. Both detect any hit of the defensive `StampStop` catch via first-chance hooks. Existing `DeliveryTerm*Tests` (incl. `DeliveryTermStopBudgetTests`) must stay green: stop stamping, loss-dispose cap and stop guard semantics unchanged. `AllocationGuardTests` ceilings unchanged (C5).

### Integration Testing
- C2/C3 applied to the four classes. C5 recipes give load and mutation evidence.

### End-to-End Testing
- PR CI run: `unit (relay)` and `unit (client)` green, wall time within +1 min of run 46493061356 (10m12s).

## Links

- ADRs: [0016 configurable stop budget](../../adr/0016-configurable-stop-budget.md), [0005 allocation-conscious hot path](../../adr/0005-allocation-conscious-hot-path.md), [0013 pernix-ci adoption](../../adr/0013-adopt-pernix-ci-and-tag-only-versions.md)
- Related specs: [2026-11-30-cloud-run-stop-budget](../2026-11-30-cloud-run-stop-budget/requirements.md)
- Architecture docs: none changed.
