---
status: approved
createdAt: 2026-11-30T19:44:00Z
updatedAt: 2026-11-30T19:45:19Z
approvedAt: 2026-11-30T19:45:19Z
---

# Requirements: CI integration tests

**Spec ID:** 2026-11-30-ci-integration-tests
**Author:** Architect (Orca task task_5c02bc9a5a5b)

## Introduction

Base: `main` `95038f0`. Brief premise "CI runs only unit tests" is false. Scope corrected and approved by foreman (msg_7cc60a55dc8f): fix `DeliveryTermWakeRaceTests` flake at root cause, make stop-budget timing asserts reliable under load, document that integration tests run in CI. No pernix-ci change, no `.github/workflows/ci.yml` change.

Current state, verified:
- `.github/workflows/ci.yml` calls `Pernix-Labs/pernix-ci/.github/workflows/ci.yml@v1.0.1` on every PR and push to `main`. Job `unit` runs `actions/dotnet-test` over every test project of each release unit. `release-units` rule: test project joins unit when it directly references a non-test project of the unit closure.
- Run 46493061356 (`main` `95038f0`, 10m12s wall):
  - `unit (relay)`: `tests/Pernix.OutboxRelay.Unit.Tests`, `tests/Pernix.OutboxRelay.Integration.Tests` (6m06s), `client/tests/Pernix.OutboxRelay.Client.Docs.Unit.Tests`. 2426 total, 0 failed, 18 skipped.
  - `unit (client)`: all 5 `client/tests/*` projects incl. `*Integration*`, plus relay `Unit.Tests` and `Integration.Tests` again (`Integration.Tests` references `Pernix.OutboxRelay.Client.PostgreSql`). 2908 total, 0 failed, 18 skipped.
  - Secure Kafka (`Kafka/Security`), PostgreSQL token auth (`PostgreSql/TokenAuth`), Http, stop-budget suites run. Not skipped.
  - Skipped = opt-in only: `AllocationGuardTests` x8, `Pilot*` x6, `NanovZeroLengthTests` x1 (`Explicit = true`); `BrokerOutageTests`, `StrictLeaderKillTests` (env opt-in, `docs/delivery.md:238-244`).
- `cd.yml` `ci` job: same shared workflow with `tag`. When image `sha-<L>` exists, tests are skipped (reuse, pernix-ci Req 4.5). Tests ran on the `main` push that built `sha-<L>`.
- Last 100 `ci` runs: 27 success, 7 cancelled, 4 failure (all gitleaks `secret-scan`), 0 test failures.
- `tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermWakeRaceTests.cs` is a unit test (8 lanes x 60 terms, 1 ms poll, `TermBound` 10 s, process-wide exception hooks, `DisableParallelization = true` collection). Failed locally under host load (load ~16, concurrent worktrees), passed alone 3/3 and 5/5 (journals `2026-11-30-kafka-oauthbearer-auth`, `2026-11-30-cloudsql-iam-auth`). Failing assertion and message not recorded.
- Stop-budget asserts (`RelayStopBudget`: `DrainDeadline` = budget x 20/27, `FinalDeadline` = budget x 25/27, `CloseDeadline` = budget). Budget 8 s: final 7.41 s, assert `elapsed < 8 s`, slack ~0.6 s between final deadline and assert. Sites: `Delivery/DeliveryStopTests.cs:108`, `Http/HttpStopTests.cs:42`, `Embedded/EmbeddedStopOrderTests.cs:69`. `elapsed < ShutdownTimeout` sites (1 s slack past budget): `DeliveryStopTests.cs:40,73,153`. `StatsMetricsTests.cs:125` (`< RelayStopBudget.Default.Budget`).
- `docs/development.md:32` says ci.yml runs "test". Does not say which suites or that Docker/Testcontainers runs on the runner.

## Alignment with Product Vision

`docs/product.md` principle 2 "At least once, never lost": stop-budget and race tests guard it. A flaky gate gets ignored or retried blind; a reliable one keeps the guarantee checked on every PR.

## Goals

- **G1.** `DeliveryTermWakeRaceTests` failure root cause identified, written down and fixed. No blind timeout raise.
- **G2.** Stop-budget timing asserts pass reliably on GitHub-hosted `ubuntu-latest` and on a loaded dev host, while still failing when a stop phase overruns the budget.
- **G3.** `docs/development.md` states which test suites CI runs, that they need Docker, and when a tag build skips them.
- **G4.** CI and release unchanged: `.github/workflows/ci.yml`, `.github/workflows/cd.yml`, `.github/release-units.yml`, pernix-ci pin `v1.0.1` untouched.

## Non-goals

- **NG1.** pernix-ci building-block change. Integration tests already run per unit. Foreman ruling.
- **NG2.** Dedupe relay `Integration.Tests` from `unit (client)`. Saves runner CPU, not wall time (units run in parallel). Needs pernix-ci rule change or moving `ClientContract` tests. Foreman ruling.
- **NG3.** Run opt-in tests in CI (`BrokerOutageTests`, `StrictLeaderKillTests`, `Explicit` facts). Foreman ruling.
- **NG4.** CI wall-time reduction. ~10 min today, acceptable.
- **NG5.** Product code behaviour change beyond a defect the G1 root cause proves. Stop budget semantics (ADR 0016) fixed.
- **NG6.** Other timing asserts (`PostgreSql*Tests` `< 6 s`, `KafkaOAuthBearerTests`). No flake evidence. Revisit on evidence.

## Requirements

### Requirement 1: WakeRace flake root cause

**User Story:** As a maintainer, I want `DeliveryTermWakeRaceTests` to fail only on a real defect, so that a red unit run means a bug.

#### Acceptance Criteria

1. WHEN the flake is investigated THEN the implementer SHALL reproduce it under load (e.g. CPU stress alongside repeated runs) and record failing assertion, message and root cause in `docs/specs/2026-11-30-ci-integration-tests/` design or tasks notes.
2. IF the root cause is a defect in `DeliveryTerm` or other product code THEN the fix SHALL land in product code with a unit test that fails before and passes after.
3. IF the root cause is in the test (attribution of exceptions from other tests via process-wide hooks, `TermBound` under starvation, assertion on scheduling) THEN the test SHALL be corrected so it asserts the same property (every term ends cleanly as `Lost` or `Stopped`, no unhandled, unobserved or `InvalidOperationException` from the term) without depending on scheduling speed.
4. The fix SHALL NOT only raise `TermBound`, lower `Lanes`/`TermsPerLane`/`RowsPerTerm`, or add retries.
5. WHEN the fixed test runs 20 times in a row under the same load that reproduced the flake THEN it SHALL pass every run.
6. WHEN the original dotnet/runtime#132230 regression (cancelled `WaitToReadAsync` completed again) is reintroduced THEN the test SHALL still fail.

### Requirement 2: Stop-budget timing reliability

**User Story:** As a maintainer, I want stop-budget integration tests to pass on slow or loaded runners without losing their meaning, so that CI stays green only when stop ends within budget.

#### Acceptance Criteria

1. Each stop-budget timing assert in `DeliveryStopTests`, `HttpStopTests`, `EmbeddedStopOrderTests`, `StatsMetricsTests` SHALL measure the interval the product bounds (T0 = stop signal to relay stop end), not test-harness overhead outside it.
2. IF an assert keeps a tolerance past the bound THEN the tolerance SHALL be a named constant with a comment stating its source (e.g. host teardown margin, timer resolution) and SHALL stay below the next phase or `ShutdownTimeout`, so a phase overrun still fails.
3. IF a test cannot be made reliable under parallel load by measurement alone THEN it SHALL run isolated (`DisableParallelization` collection) with a comment saying why.
4. WHEN a stop phase overruns its deadline (fault injected in test or code) THEN the corresponding assert SHALL fail.
5. WHEN `tests/Pernix.OutboxRelay.Integration.Tests` stop-budget classes run 10 times under CPU load on a dev host THEN all runs SHALL pass.
6. WHEN the PR for this spec runs in CI THEN both `unit (relay)` and `unit (client)` SHALL pass with 0 failed tests.

### Requirement 3: CI test documentation

**User Story:** As a contributor, I want docs to say which tests CI runs, so that I know a green PR covered integration suites.

#### Acceptance Criteria

1. `docs/development.md` CI/CD section SHALL state: every PR and push to `main` runs all test projects per release unit, incl. Testcontainers integration suites (Docker on `ubuntu-latest`); relay `Integration.Tests` runs in both units; opt-in tests (`Explicit`, env-gated) do not run in CI.
2. `docs/development.md` SHALL state that a tag build reusing image `sha-<L>` skips tests, which ran on the `main` push that built it.
3. Docs SHALL NOT restate pernix-ci internals beyond these facts; link pernix-ci `actions/dotnet-test` and `actions/release-units` READMEs at `v1.0.1`.

## Non-Functional Requirements

### Code Architecture and Modularity
- Changes confined to `tests/`, `docs/development.md`, and product code only if Req 1 AC2 applies.

### Performance
- CI wall time SHALL not grow more than 1 min over the ~10 min baseline (run 46493061356).

### Security
- No new secrets, permissions or workflow changes.

### Reliability
- No retries, no `[Fact(Skip)]`, no quarantine of failing tests to reach green.

### Usability
- Timing-assert failure messages SHALL print measured elapsed, bound and tolerance.
