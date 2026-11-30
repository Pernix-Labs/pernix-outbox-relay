# 0016. Make the relay stop budget one setting, derive every stop deadline from it and count from `ApplicationStopping`

**Status:** Accepted
**Date:** 2026-11-30
**Deciders:** Apostolos Stephanou
**Related specs:** [2026-11-30-cloud-run-stop-budget](../specs/2026-11-30-cloud-run-stop-budget/design.md)
**Amends:** the `HostOptions.ShutdownTimeout` (≥ `00:00:28`) consequence of [0011](./0011-relay-config-section-and-hosting-package.md).

## Context

The leader stop used three fixed deadlines from the stop signal T0: drain sends until 20 s, commits and destination dispose until 25 s, session close until 27 s. `RelayStartupValidator` required `HostOptions.ShutdownTimeout` ≥ `00:00:28`. Cloud Run sends SIGKILL 10 s after SIGTERM, so a relay host there could not pass startup with a timeout that fits, and with the .NET default it was killed mid-stop.

T0 was the moment `OutboxWorkerService.StopAsync` ran. In an embedding host, services registered after `AddOutboxRelay()` stop first, one after another, and their stop time used up the relay budget before T0.

Constraints:

- Product principle "configured only": an adopter sets the budget in configuration, no relay code.
- At-least-once: a shorter budget may cut work, never lose a row. Every stop wait is already a Core-side `WaitAsync` that abandons the inner task, and abandoned work leaves rows in the table.
- [ADR 0005](./0005-allocation-conscious-hot-path.md): no per-row work or allocation for the budget.
- Default behaviour for existing configurations stays as it is.

## Decision

One `TimeSpan` setting, `OutboxRelay:StopBudget` (default `00:00:27`, minimum `00:00:04`), bounds the whole leader stop, every stop deadline derives from it by one proportional rule, the host check becomes `ShutdownTimeout ≥ StopBudget + 1 s`, and T0 moves to `IHostApplicationLifetime.ApplicationStopping`.

- **D1. Proportional derivation.** Drain = budget × 20/27, final = budget × 25/27, close = budget, in integer ticks. The default reproduces 20, 25 and 27 s exactly. One internal type, `RelayStopBudget`, owns the rule. No per-phase setting.
- **D2. Minimum `00:00:04`.** Each phase share is a fixed fraction of the budget, so the tightest floor decides. Session close (2/27) needs 250 ms for one unlock round trip and the connection close, which forces 250 ms × 27/2 = 3.375 s. Commits and dispose (5/27) need 500 ms, which forces 2.7 s. Drain needs only a non-zero share. 3.375 s rounds up to `00:00:04` for a readable setting. At 4 s: drain 2.963 s, final 3.704 s, close 4 s. The minimum is not tied to Cloud Run. A cut at any floor stays safe: an abandoned unlock frees the lock when the process exits.
- **D3. T0 = `ApplicationStopping`.** `OutboxWorkerService` registers on `ApplicationStopping` and starts the relay stop there, concurrently with the host's other hosted services. This is a behaviour change for embedders, even with the default budget: the relay stop starts sooner than before. Rows stay safe, because only the start of the stop moves and every cut leaves rows in the table. DI singletons the relay uses are disposed only after all hosted services stop, so nothing the stop needs is torn down under it. `docs/embedding.md` states the stop order.
- **D7. No public API break.** The public surface gains only `RelayOptions.StopBudget` (`TimeSpan?`). `OutboxWorker` and `OutboxWorkerService` public constructors stay unchanged. The budget travels through internal members.

Cut work is logged with the deadline and the budget: 114 and 115 gain both, new 134 `DeliveryStopDisposeIncomplete` names each destination still disposing at the final deadline, new 133 `StopBudgetConfigured` logs the derived offsets at startup when the budget is not the default.

## Alternatives considered

- **Fixed reserves (close and final keep a fixed number of seconds, drain takes the rest)** — the reserves sized for 27 s (2 s close, 5 s commits and dispose) leave a small budget almost no drain, and smaller reserves change the default deadlines. Two numbers to justify instead of one rule.
- **Per-phase settings (`StopBudget:Drain`, `:Final`, `:Close`)** — three knobs whose valid combinations depend on each other and on `ShutdownTimeout`. Operators need one number that fits the platform window. Refused by the requirements (single `TimeSpan`).
- **Keep T0 at `StopAsync` and set `HostOptions.ServicesStopConcurrently`** — a host-wide option the relay does not own (ADR 0011), and an image-only fix would leave embedders exposed. Counting from `ApplicationStopping` bounds the relay whatever the host's stop order.

## Consequences

- A Cloud Run host sets `OutboxRelay:StopBudget` `00:00:08` and `HostOptions:ShutdownTimeout` `00:00:09` and stops inside the 10 s window. The runbook carries this pair.
- Unset, the budget is 27 s and the phase deadlines and failure text are unchanged. The image default `00:00:28` still passes.
- A shorter budget cuts more in-flight work on stop. Cut rows are sent again by the next leader, so a short budget costs duplicates, never loss.
- Embedders see the relay stop begin at `ApplicationStopping`, before the host reaches the relay's `StopAsync`. Services that depend on the relay still running during their own stop cannot rely on it.
- `ShutdownTimeout` stays host-owned. The relay only checks it against the budget.
