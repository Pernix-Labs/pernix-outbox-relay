---
status: approved
createdAt: 2026-11-30T08:50:00Z
updatedAt: 2026-11-30T08:47:59Z
approvedAt: 2026-11-30T07:20:50Z
completedAt: 2026-11-30T08:47:59Z
---

# Tasks: Cloud Run stop budget

**Spec ID:** 2026-11-30-cloud-run-stop-budget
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
- Names, defaults, derivation, event ids and texts: design.md (approved). Rulings Q1 (D3 accepted, behaviour change for embedders) and Q2 (minimum `00:00:04`, derived from 3.375 s) are final.
- Core dir `src/Pernix.OutboxRelay.Core/` (below: `Core/`). Unit tests `tests/Pernix.OutboxRelay.Unit.Tests/`. Integration tests `tests/Pernix.OutboxRelay.Integration.Tests/`.
- No public API change except additive `RelayOptions.StopBudget` (design D7). `OutboxWorker`, `OutboxWorkerService`, `RelayStartupValidator` public constructors stay unchanged.
- No per-row or per-send work or allocation (ADR 0005, `docs/adr/0005-allocation-conscious-hot-path.md`). Budget read on stop path and at startup only.
- Default budget behaviour stays identical: phases 20/25/27 s, `ShutdownTimeout` failure text `HostOptions.ShutdownTimeout: must be at least 00:00:28 to cover the 27 s stop budget`.
- Build: `dotnet build OutboxRelay.slnx`. Unit tests: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests`.
- Commit only your own task's files: stage explicit paths and `git commit -- <paths>`.

## Core

- [ ] 1 `RelayStopBudget`, `OutboxRelay:StopBudget` binding, validation, `ShutdownTimeout` check
  - Files: src/Pernix.OutboxRelay.Core/Leadership/RelayStopBudget.cs, src/Pernix.OutboxRelay.Core/Configuration/RelayOptions.cs, src/Pernix.OutboxRelay.Core/Configuration/RelayOptionsBinder.cs, src/Pernix.OutboxRelay.Core/Configuration/RelayConfigurationValidator.cs, src/Pernix.OutboxRelay.Core/Configuration/RelayStartupValidator.cs, src/Pernix.OutboxRelay.Core/Leadership/ValidatedOutboxes.cs, tests/Pernix.OutboxRelay.Unit.Tests/Leadership/RelayStopBudgetTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayOptionsBinderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayConfigurationValidatorTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayStartupValidatorTests.cs
  - Verify: build and unit tests green; `RelayStopBudgetTests` asserts the design "Derived values" table to the tick; existing default `ShutdownTimeout` assertions in `RelayStartupValidatorTests` pass unchanged
  - Purpose: Req1, Req4. Design refs: D1, D2, D7, C1-C5, "Minimum budget", "Data Models", "Error Handling" scenarios 1-4.
  - `RelayStopBudget` (internal `readonly record struct`, `Core/Leadership/`): `DefaultBudget` 27 s, `MinimumBudget` 4 s, `HostTeardownMargin` 1 s, `Default`, `DrainDeadline = Budget.Ticks * 20 / 27`, `FinalDeadline = Budget.Ticks * 25 / 27`, `CloseDeadline = Budget`, `MinShutdownTimeout = Budget + 1 s`, `IsDefault`. XML comment on `MinimumBudget` states the derivation: session close share 2/27 must be >= 250 ms -> 3.375 s, rounded up to whole seconds -> 4 s.
  - `RelayOptions`: `public TimeSpan? StopBudget { get; set; }`.
  - `RelayOptionsBinder.Bind`: read `configuration["StopBudget"]`. Absent/empty -> null. Not `IsDuration` -> binding failure `StopBudget: must be a duration in hh:mm:ss form` (value never echoed). Any child key under `StopBudget` -> `StopBudget: unknown setting '<child>'`.
  - `RelayConfigurationValidator`: `StopBudget: must be at least 00:00:04` when value <= 0 or < `MinimumBudget`. Skipped when binding already failed on that path (existing `boundPaths` rule).
  - `RelayStartupValidator`: remove `MinShutdownTimeout`. Budget valid -> check `ShutdownTimeout >= budget.MinShutdownTimeout`, text `HostOptions.ShutdownTimeout: must be at least {min:c} to cover the {seconds:0.###} s stop budget`. Budget invalid -> no `ShutdownTimeout` failure (Req4 AC4). On success set `validatedOutboxes.StopBudget`. No logger added (public ctor unchanged). Event 133 is task 3.
  - `ValidatedOutboxes`: `internal RelayStopBudget StopBudget { get; set; } = RelayStopBudget.Default;`.
  - Do not touch `OutboxWorker.StopCloseDeadline` or `DeliveryTerm` constants here (tasks 2, 3).
  - Tests: deadlines at 27/9/8/4 s; binder JSON form and `EnvironmentVariablesConfigurationProvider` form (`OutboxRelay__StopBudget`); bare `8` refused; `StopBudget:Drain` refused; validator below minimum, zero, negative; startup 8 s needs `00:00:09`, 9 s needs `00:00:10`; invalid budget reports only the budget failure.

- [ ] 2 `DeliveryTerm` stop deadlines from budget, stop guard, capped loss dispose, cut events
  - Deps: 1
  - Files: src/Pernix.OutboxRelay.Core/Delivery/DeliveryTerm.cs, src/Pernix.OutboxRelay.Core/Delivery/DeliveryLog.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermStopBudgetTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermPendingSendTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermWaitExceptionTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermWakeRaceTests.cs, benchmarks/Pernix.OutboxRelay.Benchmarks/Infrastructure/TermHost.cs
  - Verify: build and unit tests green; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests --filter-namespace "Pernix.OutboxRelay.Unit.Tests.Allocation"` green with unchanged `AllocationCeilings`
  - Purpose: Req2 AC1-AC5, AC9-AC10, Req3 AC1-AC3, AC5-AC6, Req5. Design refs: D1, D4, D5, D6, C8, C9, "Error Handling" scenarios 5-7.
  - Constructor: add trailing optional `RelayStopBudget? stopBudget = null` (null -> `RelayStopBudget.Default`), after `deadLetter`. Remove `StopDrainDeadline`, `StopFinalDeadline`. Existing callers compile unchanged. Update tests that read the removed constants to `RelayStopBudget.Default.DrainDeadline` / `.FinalDeadline`. Touch `TermHost.cs` only if it reads them.
  - `termCts = new CancellationTokenSource(Timeout.InfiniteTimeSpan, time)`. On stop stamp (both `OnStopping` and in-loop stamp), once: `termCts.CancelAfter(Positive(t0 + FinalDeadline - now))` (D4).
  - `LoopAsync`: `OperationCanceledException` while stopping with `termCts` cancelled -> `FinishAsync`, not propagate. Outcomes of the cancelled commit group count as uncommitted.
  - Drain cap (`WaitAsync`, loop exit) uses `DrainDeadline`. `FinishAsync` uses `FinalDeadline` and observes commits and dispose separately: commits left -> 115; each destination (main, dead letter) still disposing -> new 134 `DeliveryStopDisposeIncomplete`. Stop step no longer logs 116.
  - `DisposeDestinationWithinAsync` (loss and fault paths): bound `min(LossDisposeBound, Positive(t0 + FinalDeadline - now))` when `StopSignalAt` set (D5).
  - `DeliveryLog`: 114 and 115 templates per design C9 table (add `{Deadline}`, `{StopBudget}`, "rows stay in the table for redelivery"). New 134 per C9. Ids and names of existing events unchanged.
  - New `DeliveryTermStopBudgetTests` (`FakeTimeProvider`, `FakeOutboxSession`, `ControlledSendDestination`), theory over 27/9/8 s and `None`/`PerKey`/`Strict`: drain cut at `DrainDeadline` logs 114 with budget; commit cut at `FinalDeadline` logs 115; hung dispose logs 134 per destination; hung `CommitAsync` started during drain cancelled at `FinalDeadline`, term returns `Stopped`; loss during stop caps dispose at `FinalDeadline`; abandoned and uncommitted rows never reach a committed outcome.

- [ ] 3 `OutboxWorker` close from budget, `OutboxWorkerService` T0 at `ApplicationStopping`, event 133
  - Deps: 1, 2
  - Files: src/Pernix.OutboxRelay.Core/Leadership/OutboxWorker.cs, src/Pernix.OutboxRelay.Core/Leadership/OutboxWorkerService.cs, src/Pernix.OutboxRelay.Core/Leadership/LeadershipLog.cs, src/Pernix.OutboxRelay.Core/OutboxRelayCoreServiceCollectionExtensions.cs, tests/Pernix.OutboxRelay.Unit.Tests/Leadership/OutboxWorkerTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Leadership/OutboxWorkerServiceStopTests.cs
  - Verify: build and unit tests green; existing 27 s `OutboxWorkerTests` pass reading `RelayStopBudget.Default.CloseDeadline`
  - Purpose: Req2 AC6-AC8, Req3 AC4, AC6-AC8. Design refs: D3 (ruling Q1 accepted), D7, C6, C7, C9, "Error Handling" scenario 8.
  - `OutboxWorker`: remove `StopCloseDeadline`. `internal RelayStopBudget StopBudget { get; init; } = RelayStopBudget.Default;`. `WaitStopCloseAsync` uses `t0 + StopBudget.CloseDeadline`. `NewTerm` passes `StopBudget` to `DeliveryTerm`. Stop-cut reason for 107: `session close abandoned at stop deadline T0 + {close:c} (stop budget {budget:c})`. Re-cap rule in `AwaitSessionDisposeAsync` unchanged, budget-derived.
  - `OutboxWorkerService`: public ctor unchanged. `internal IHostApplicationLifetime? Lifetime { get; init; }`. `StartAsync` registers `Lifetime.ApplicationStopping` -> `stopping.Cancel()` (dispose the registration in `Dispose`), sets `StopBudget = validatedOutboxes.StopBudget` on each worker, logs 133 `StopBudgetConfigured` once when `!StopBudget.IsDefault` (logged here because `RelayStartupValidator` has no logger). Null `Lifetime` keeps T0 at `StopAsync`.
  - `AddOutboxRelayCore`: register `OutboxWorkerService` via factory: `ActivatorUtilities.CreateInstance<OutboxWorkerService>(sp)` with `Lifetime = sp.GetService<IHostApplicationLifetime>()`. Keep it a hosted service at the same position in registration order.
  - `LeadershipLog`: 133 `StopBudgetConfigured` (Information) per design C9.
  - Tests: theory 27/9/8 s: close capped at T0 + budget; re-cap mid-dispose; non-leader stop during `OpenSessionAsync`, `TryLockAsync`, retry delay ends by T0 + budget. `OutboxWorkerServiceStopTests`: `ApplicationStopping` stamps T0 before `StopAsync`; 133 logged only for non-default budget; DI resolves `Lifetime`.

## Integration tests

- [ ] 4 Stop under 8 s and 9 s budgets: Kafka, Http, paused PostgreSQL, embedded slow service
  - Deps: 3
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/Delivery/DeliveryStopTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Delivery/StatsMetricsTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Http/HttpStopTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Embedded/EmbeddedStopOrderTests.cs
  - Verify: `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests --filter-class "Pernix.OutboxRelay.Integration.Tests.Delivery.DeliveryStopTests"`, same for `HttpStopTests`, `EmbeddedStopOrderTests`, `StatsMetricsTests`, all green (Docker required)
  - Purpose: Req6 AC4-AC7, Req5. Design ref: "Testing Strategy / Integration Testing".
  - Budget pairs (`OutboxRelay:StopBudget`, `HostOptions:ShutdownTimeout`): (`00:00:08`, `00:00:09`), (`00:00:09`, `00:00:10`). Existing default-budget cases stay and keep asserting 28 s.
  - `DeliveryStopTests` (Kafka): broker paused with sends in flight -> host stop ends by T0 + budget (measure from stop call), logs 114 and 134, rows kept; then unpause and a second relay (pattern `LeaderKillFixture`) delivers every row.
  - `HttpStopTests` (new, uses `HttpTestEndpoint`): endpoint holds responses -> same assertions as Kafka case.
  - Paused PostgreSQL container after leadership acquired (in `DeliveryStopTests`): host stops within `ShutdownTimeout`, logs 107 with the stop-deadline reason; after unpause a second relay delivers every row.
  - `EmbeddedStopOrderTests` (new, pattern `EmbeddedRelayHost`): keep per ruling Q1. A hosted service registered after `AddOutboxRelay()` whose `StopAsync` takes 3 s does not push the relay past T0 + 8 s; T0 is `ApplicationStopping`.
  - `StatsMetricsTests`: `StopBudget` constant reads `RelayStopBudget.Default.Budget`.

## Docs

- [ ] 5 README release status
  - Files: README.md
  - Verify: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests --filter-class "Pernix.OutboxRelay.Unit.Tests.Configuration.ReadmeConfigExampleTests"` green
  - Purpose: Req7 AC1.
  - `README.md` line ~149 (paragraph after the package table): replace "No version is released yet. The first tags will be `client/v1.0.0` and `relay/v1.0.0`" with: released `relay/v1.1.0` (image and the five relay packages) and `client/v1.0.0` (the three client packages), linking `https://github.com/Pernix-Labs/pernix-outbox-relay/releases/tag/relay/v1.1.0` and `https://github.com/Pernix-Labs/pernix-outbox-relay/releases/tag/client/v1.0.0`. Keep the tag-scheme sentence and the `docs/development.md#release` link. Touch no other README line (stop-budget wording is task 6).

- [ ] 6 Stop budget docs, ADR 0016, ADR 0011 amendment, embedding stop-order line
  - Deps: 3, 5
  - Files: README.md, docs/delivery.md, docs/configuration.md, docs/embedding.md, docs/runbook.md, docs/architecture/outbox-relay-host.md, docs/adr/0016-configurable-stop-budget.md, docs/adr/0011-relay-config-section-and-hosting-package.md, docs/adr/README.md
  - Verify: unit tests green including `ReadmeConfigExampleTests` and `RunbookExampleTests`; `grep -rn "27 s\|00:00:28" README.md docs --include='*.md' | grep -v docs/specs` shows only default-budget statements
  - Purpose: Req7 AC2-AC6, rulings Q1 and Q2. Design refs: "Docs (Req7)", D1-D3, D6, D8, "Minimum budget", C9 table.
  - `docs/delivery.md` Graceful stop: `OutboxRelay:StopBudget`, D1 rule, derived-values table (27/9/8/4 s), T0 = `ApplicationStopping`, cut events 114, 115, 107, 121, 133, 134, `ShutdownTimeout >= StopBudget + 1 s`. Events table rows 133, 134 and updated 114, 115 text.
  - `docs/configuration.md`: `StopBudget` row (TimeSpan, default `00:00:27`, minimum `00:00:04`, env `OutboxRelay__StopBudget`) and the two failure texts under Startup validation.
  - `docs/embedding.md:162`: budget-relative wording. Add one line: the relay stops concurrently with other hosted services from `ApplicationStopping` (ruling Q1).
  - `docs/runbook.md:85` budget-relative; new Cloud Run subsection: `OutboxRelay:StopBudget` `00:00:08` + `HostOptions:ShutdownTimeout` `00:00:09` for the 10 s SIGTERM-to-SIGKILL window. Keep any JSON example valid for `RunbookExampleTests`.
  - `README.md:332`, `docs/architecture/outbox-relay-host.md:107`: budget-relative, default 27 s, T0 at `ApplicationStopping`.
  - `docs/adr/0016-configurable-stop-budget.md` (template `docs/adr/_template.md`, status Accepted, date 2026-11-30): D1 proportional derivation, D2 minimum `00:00:04` with the 3.375 s derivation (ruling Q2), D3 T0 at `ApplicationStopping` recorded as a behaviour change for embedders even with the default budget: relay stop starts sooner, rows stay safe, DI singletons disposed after all hosted services stop (ruling Q1), D7 no public API break. Alternatives: fixed reserves, per-phase settings, keep T0 at `StopAsync` + `ServicesStopConcurrently`.
  - ADR 0011: append dated amendment line (2026-11-30) that the `≥ 00:00:28` rule is now `≥ StopBudget + 1 s`, see ADR 0016. No rewrite of accepted text. `docs/adr/README.md`: index row for 0016.
