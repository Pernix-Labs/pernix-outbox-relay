---
status: approved
createdAt: 2026-11-30T19:57:30Z
updatedAt: 2026-11-30T22:39:44Z
approvedAt: 2026-11-30T19:58:48Z
completedAt: 2026-11-30T22:39:44Z
---

# Tasks: CI integration tests

**Spec ID:** 2026-11-30-ci-integration-tests
**Requirements:** [requirements.md](./requirements.md)
**Design:** [design.md](./design.md)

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

Common rules for every task:
- Base `main` `95038f0`. Names, comments, assert texts: design.md C1-C6. Requirement refs (ReqN ACm) point to requirements.md. Design wins on wording.
- No change to `.github/workflows/*`, `.github/release-units.yml`, pernix-ci pin `v1.0.1` (G4). No new package references.
- Build gate: `TreatWarningsAsErrors`, `NuGetAuditMode=all`, `NuGetAuditLevel=high` (`Directory.Build.props`).
- No retries, no `[Fact(Skip)]`, no quarantine, no raised timeouts or bounds to reach green (requirements NFR Reliability).
- Load recipe (design C5): 24 `yes > /dev/null` processes on a 12-core host (2x cores; scale to 2x `sysctl -n hw.ncpu` / `nproc`). Kill them after. Run test binaries from the repo build output, not a scratch `--artifacts-path` (14 docs tests then fail with `OutboxRelay.slnx not found above ...`; unrelated).
- Temporary mutations for evidence are never committed. Revert, confirm `git diff` clean for that file.
- Evidence (failing-first output, run counts, mutation outcomes) goes in the worker_done body; coordinator records it in `journal.md`. Do not edit spec docs.
- Commit only your own task's files: stage explicit paths and `git commit -- <paths>`.

## Product fix (Req 1)

- [ ] 1 `DeliveryTerm` stop-registration disposal order, failing-first unit test
  - Files: src/Pernix.OutboxRelay.Core/Delivery/DeliveryTerm.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermStopRegistrationTests.cs
  - Agent: any
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green; worker_done body shows C1.2 failing on base and passing after C1.1, `DeliveryTermWakeRaceTests` 100/100 and `DeliveryTermStopRegistrationTests` 100/100 under load, #132230 reintroduction failing `DeliveryTermWakeRaceTests`, `AllocationGuardTests` green on an idle machine with `AllocationCeilings` unchanged
  - Purpose: Req1 AC1-AC6. Design C1 (C1.1, C1.2, C1.3), C5 Req 1 recipes, root cause record.
  - Root cause (design "Root cause record"): stop signal lands after `RunAsync`'s `finally` disposed `termCts`; `OnStopping` -> `StampStop` -> `termCts.CancelAfter` on disposed CTS -> first-chance `ObjectDisposedException`, caught at `DeliveryTerm.cs:811`, counted by `DeliveryTermWakeRaceTests.OnFirstChance`. Window: `termCts.Dispose()` to method exit, where `using var stopRegistration` is disposed.
  - Step 1, failing-first (Req1 AC2): write `DeliveryTermStopRegistrationTests` (design C1.2) against unchanged product code. Test-only `GatedClock : TimeProvider` delegating to `TimeProvider.System`, `GetUtcNow()` blocks on a gate only on one armed thread id. Term over `FakeOutboxSession` (rows inserted) and a destination whose `DisposeAsync` sets `disposed`. Dedicated `Thread` arms gate, calls `stopping.Cancel()`, records any exception; wait until gate entered; `session.SignalLost()`; after `disposed`, hold gate 200 ms more, release. Assert: `stopping.Cancel()` threw nothing; no first-chance `ObjectDisposedException` on the stop thread (hook filtered by that thread id); result `DeliveryTermResult.Lost` within 10 s. Run it on base: must fail with the first-chance `ObjectDisposedException` from `StampStop`. Capture output. Run on an idle machine (detection on base assumes < 200 ms starvation).
  - Step 2, fix (design C1.1): `using var stopRegistration` (line 88) -> plain local `var stopRegistration = stopping.UnsafeRegister(...)`, still immediately before the outer `try`. Outer `finally` becomes nested: inner `try` holds the existing statements in existing order (`results.Writer.TryComplete()`, `termCts.Cancel()`, `wakeTimer?.Dispose()`, `lostWake.Dispose()`, `if (!destinationDisposed) await DisposeDestinationWithinAsync(LossDisposeBound)`); inner `finally` holds only `stopRegistration.Dispose()` with comment `// Waits for a running OnStopping, so StampStop never meets a disposed termCts. Runs on every exit path.`; then `termCts.Dispose()` and `status.TrackSendDeadline(null)` as today. Registration must stay live during `DisposeDestinationWithinAsync` (it reads `StopSignalAt` to cap loss dispose) — do not move the dispose to the top of `finally`. No allocation added; no other statement moved.
  - `StampStop`: keep `try`/`catch (ObjectDisposedException)`, behaviour unchanged. Replace comment: defensive, unreachable after the disposal-order fix; an exception from a cancellation callback surfaces in the `Cancel()` caller (`ApplicationStopping`), so a regression must not break host shutdown; any hit still fails `DeliveryTermStopRegistrationTests` and `DeliveryTermWakeRaceTests` via first-chance hooks.
  - `DeliveryTermWakeRaceTests`: no edit (C1.3). Full `InvalidOperationException` first-chance filter stays.
  - Step 3, evidence: C1.2 passes after fix. Under load: `DeliveryTermWakeRaceTests` class 100x, `DeliveryTermStopRegistrationTests` class 100x, all pass (base rate was 2/40 failing). Req1 AC6: temporarily reintroduce dotnet/runtime#132230 trigger (base `2e8f4c0` shape per `DeliveryTermWakeRaceTests` header comment: cancelled `WaitToReadAsync(token)` completed again by a send result), confirm `DeliveryTermWakeRaceTests` fails, revert. ADR 0005: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests -- --filter-class "Pernix.OutboxRelay.Unit.Tests.Allocation.AllocationGuardTests" --explicit only` green on an idle machine, `tests/Pernix.OutboxRelay.Unit.Tests/Allocation/AllocationCeilings.cs` unchanged.
  - Existing `DeliveryTerm*Tests` (incl. `DeliveryTermStopBudgetTests`) stay green unedited.

## Stop-budget timing (Req 2)

- [ ] 2 `RelayStopClock` and stop-budget asserts measured T0 to relay loop end
  - Deps: 1
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/Delivery/RelayStopClock.cs, tests/Pernix.OutboxRelay.Integration.Tests/Delivery/DeliveryStopTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Http/HttpStopTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Embedded/EmbeddedStopOrderTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Delivery/StatsMetricsTests.cs
  - Agent: any
  - Verify: `dotnet build OutboxRelay.slnx` clean; full `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests` green (Docker); worker_done body shows the four classes 10/10 under load and the mutation run failing the budget asserts and the PostgreSQL assert; `git diff --stat -- src` empty
  - Purpose: Req2 AC1-AC5, Usability NFR. Design C2, C3, C4, C5 Req 2 recipes.
  - Deps reason: task 1's load runs and `AllocationGuardTests` need the machine to themselves; this task's load runs must not overlap them.
  - `RelayStopClock.cs` (design C2): `internal readonly record struct RelayStop(TimeSpan Relay, TimeSpan Host);` and `internal static class RelayStopClock { public static Task<RelayStop> StopAsync(IHost host); }`. Resolve `IHostApplicationLifetime` and `OutboxRuntimeState` from `host.Services`. Stopwatch started, `ApplicationStopping.Register(() => t0 = clock.Elapsed)`, `Task.WhenAll(loops).ContinueWith(_ => end = clock.Elapsed, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default)` over every `OutboxRuntimeStatus.Loop`. Any `Loop` null -> `throw new InvalidOperationException("call after start")`. Await `host.StopAsync(CancellationToken.None)`, then the continuation with `WaitAsync(TimeSpan.FromSeconds(1))`. `Relay = end - t0`, `Host` = `host.StopAsync` wall time. Pattern source: `EmbeddedStopOrderTests.cs:52-69`. Product T0 is the same signal (`OutboxWorkerService.cs:32-35`).
  - Remove `DeliveryStopTests.StopAsync(IHost)`; callers use `RelayStopClock.StopAsync`.
  - Asserts (design C3 table), every changed message `$"relay stop T0+{stop.Relay}, host stop {stop.Host}, bound {bound}, tolerance {tolerance}"`:
    - `DeliveryStopTests` paused-broker budget theory (today `:108`) -> `stop.Relay < budget`, tolerance zero.
    - `HttpStopTests` held-responses theory (today `:42`) -> `stop.Relay < budget`, tolerance zero.
    - `EmbeddedStopOrderTests` (today inline clock, `:69`) -> `RelayStopClock` via the app's `IHost`, `stop.Relay < budget`, tolerance zero. Keep slow-service and other asserts.
    - `DeliveryStopTests` paused-PostgreSQL theory (today `:153`) -> `stop.Relay < budget + CloseAbandonTolerance`; `private static readonly TimeSpan CloseAbandonTolerance = RelayStopBudget.HostTeardownMargin;` with comment: session close abandoned at `CloseDeadline` = budget, loop ends just after; product's own host-teardown margin; equals test `ShutdownTimeout`, so an overrun past the host kill still fails.
    - `DeliveryStopTests` default-budget facts (today `:40`, `:73`) -> `stop.Relay < RelayStopBudget.Default.Budget`, tolerance zero.
    - `StatsMetricsTests.cs:125`: keep host-level `elapsed.Elapsed < StopBudget`; add comment: measures host stop on purpose (stats service is a separate hosted service, not in `Loop`); slack ≥ 16 s past `ReadBound` 10 s.
  - No other tolerance. No `DisableParallelization` collection by default (design C4: est. +2 min CI wall breaks +1 min NFR).
  - Evidence: under load, 10x each of `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests -- --filter-class` `Pernix.OutboxRelay.Integration.Tests.Delivery.DeliveryStopTests`, `Pernix.OutboxRelay.Integration.Tests.Http.HttpStopTests`, `Pernix.OutboxRelay.Integration.Tests.Embedded.EmbeddedStopOrderTests`, `Pernix.OutboxRelay.Integration.Tests.Delivery.StatsMetricsTests`: all pass (Req2 AC5). Req2 AC4: temporary mutation in `src/Pernix.OutboxRelay.Core/Leadership/RelayStopBudget.cs` (`FinalDeadline => Budget * 26.5 / 27`, `CloseDeadline => Budget + 2 s`), run the classes once, budget asserts and the PostgreSQL assert fail; revert.
  - Fallback (design C4): only if a class still fails under load after the measurement change, isolate that class alone in a `DisableParallelization` collection with a comment citing the run, and report the full integration run time. If the +1 min CI NFR would break, escalate; do not widen tolerance.

## Docs (Req 3)

- [ ] 3 `docs/development.md` CI test facts
  - Files: docs/development.md
  - Agent: any
  - Verify: diff limited to the CI/CD section of `docs/development.md`; every fact below present; links resolve to pernix-ci `v1.0.1`
  - Purpose: Req3 AC1-AC3. Design C6.
  - Insert after the `.github/workflows/ci.yml` bullet in `## CI/CD`, facts only, repo doc style (short plain sentences):
    - Every PR and push to `main` runs all test projects of each release unit, incl. Testcontainers integration suites; `ubuntu-latest` provides Docker.
    - `tests/Pernix.OutboxRelay.Integration.Tests` references `Pernix.OutboxRelay.Client.PostgreSql`, so it runs in both the `relay` and `client` units.
    - `Explicit` facts and env-gated tests (`OUTBOX_RELAY_BROKER_OUTAGE_TEST`, `OUTBOX_RELAY_LEADER_KILL_TEST`, see `docs/delivery.md`) do not run in CI.
    - A tag build that reuses image `sha-<L>` skips tests; they ran on the `main` push that built it.
    - Links: `https://github.com/Pernix-Labs/pernix-ci/blob/v1.0.1/actions/dotnet-test/README.md` and `https://github.com/Pernix-Labs/pernix-ci/blob/v1.0.1/actions/release-units/README.md`.
  - No restatement of pernix-ci internals beyond these facts.

Closeout (coordinator, not a task): PR CI run shows `unit (relay)` and `unit (client)` with 0 failed and wall time within +1 min of run 46493061356 (10m12s) (Req2 AC6, Performance NFR).
