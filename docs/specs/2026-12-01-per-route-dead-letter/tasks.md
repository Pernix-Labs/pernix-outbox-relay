---
status: approved
createdAt: 2026-12-01T04:51:52Z
updatedAt: 2026-12-01T05:26:32Z
approvedAt: 2026-12-01T04:53:45Z
completedAt: 2026-12-01T05:26:32Z
---

# Tasks: Per-route dead letters

**Spec ID:** 2026-12-01-per-route-dead-letter
**Requirements:** [requirements.md](./requirements.md) (rev 2, approved)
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

Shape: 1-4 parallel roots (Core runtime, startup, Kafka, Http) + 5 ADR root. 6-8 tests/harness after code. 9 docs last.
Base `main` `94b0c09`. Every worker: read requirements.md + design.md sections named in its block. Commit only own Files (`git commit -- <paths>`).

- [ ] 1 Core: routed dead letter in DeliveryTerm, unmapped -> dead-letter pending
  - Files: src/Pernix.OutboxRelay.Core/Abstractions/IDestination.cs, src/Pernix.OutboxRelay.Core/Delivery/FailurePolicy.cs, src/Pernix.OutboxRelay.Core/Delivery/DeliveryTerm.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermRoutingTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Delivery/FailurePolicyTests.cs
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Unit.Tests --filter "FullyQualifiedName~Delivery"` green; `dotnet build` warning-free
  - Purpose: design C1 + C3. Req1 AC8, Req3 AC1-AC7, Req4 AC1-AC3, Req5 AC1-AC2, Req7 AC4.
  - Steps:
    - `IDestination.cs`: comment-only rewrite of `Routes` and `SendAsync` docs, text per design C1. No member added/renamed.
    - `FailurePolicy.cs`: `internal const string UnmappedDeadLetterPrefix = "dead-letter route not mapped: ";` + `internal static string UnmappedDeadLetterError(string? route) => UnmappedDeadLetterPrefix + HoldRoute(route);`.
    - `DeliveryTerm.cs`: field `IReadOnlySet<string>? deadLetterRoutes`, set in `RunAsync` beside `deadLetterBound` (`deadLetterDestination?.Routes`). `SendDeadLetter` top: if `deadLetterRoutes is not null && !RouteAcceptance.Accepts(deadLetterRoutes, message.Route)` -> `row.DeadLetter = info; RetryDeadLetter(row, FailurePolicy.UnmappedDeadLetterError(message.Route)); return;` before `row.State = RowState.DeadLettering`. Code per design C3.
  - Acceptance (unit tests, `FakeDestination` with `Routes`):
    - Mapped routed dead letter: one `SendAsync` to dead-letter destination, row removed, `outbox.dead_lettered` tags `outbox`, `destination` only.
    - Unmapped (NULL route, route `x`) for `None`, `PerKey`, `Strict`, and `OnPermanentFailure` `Block`: zero `SendAsync`; settle `Outcome.Fail`; `last_error` = original reason, not starting `route not mapped: `; `retry_count`/delay per `OnDeadLetterFailed`; event 119 error `dead-letter route not mapped: (none)` / `dead-letter route not mapped: x`; event 122 logged; no pause; no `outbox.dead_lettered`.
    - Foreman gate: event 119 logged at EACH attempt (test: two successive terms/reads of same unmapped row -> 119 logged twice, once per attempt, same rate as `MessageHeld` for a held row). No fault metric recorded.
    - Foreman gate: settled row is counted in failed-row stats: assert written `retry_count > 0` and `next_attempt_at` finite (not `infinity`), i.e. stats predicate for `outbox_retrying` (`retry_count > 0 AND next_attempt_at <> 'infinity'`); never counted in `outbox_blocked`.
    - `PerKey`/`Strict`: same-key row behind unmapped dead letter not sent in the term.
    - Long route truncated as `MessageHeld` (63 chars + `...(truncated)`).
    - `FailurePolicyTests`: `UnmappedDeadLetterError` for null, short, 63+ chars, surrogate cut.
    - Single-address dead letter (`Routes` null): behavior unchanged, existing tests green unmodified.

- [ ] 2 Startup: dead-letter Routes coverage check
  - Files: src/Pernix.OutboxRelay.Core/Configuration/RelayStartupValidator.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayStartupValidatorTests.cs
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Unit.Tests --filter "FullyQualifiedName~Configuration"` green
  - Purpose: design C2. Req1 AC1, Req1 AC7, Req2 AC1-AC6, AC8-AC10.
  - Steps:
    - Replace two `CheckTermDestinationAsync` calls per outbox with one `CheckTermDestinationsAsync(outbox, ...)`: create main + optional dead-letter instance (same `DestinationContext`), `SendBound` check each (unchanged texts), `CheckRoutes` each, `CheckDeadLetterCoverage`, dispose dead letter then main in `finally`, each awaited.
    - `CheckRoutes`: drop `deadLetter` param and refusal branch `... declares Routes. A dead-letter destination has one address.` Empty-set and key-pattern rules apply to dead-letter `Routes` with existing texts.
    - New private static `CheckDeadLetterCoverage`, code per design C2. Texts after `Prefixed`:
      - `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' has no dead-letter route for '<k1>', '<k2>' of destination '<main>'` (missing keys ordinal).
      - `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' declares Routes but destination '<main>' has one address; name a separate single-address dead-letter destination`.
    - Bounds-and-routes stage only. No new stage, no network I/O. Texts carry only setting paths, names, route keys.
  - Acceptance (unit tests):
    - Old refusal test replaced by acceptance of covering dead-letter `Routes`.
    - Main `{a,b,c}` + dead letter `{b}` -> one message, `'a', 'c'`. Two outboxes sharing one dead-letter destination -> one message each.
    - Single-address main + dead-letter `Routes` -> exact AC2 text.
    - Four Req2 AC5 examples: single main + DL `Routes` refused; main `{a,b}` + DL `{a}` refused listing `'b'`; main `{a}` + DL `{a,b}` accepted; main `{a}` + single DL accepted unchanged.
    - Empty dead-letter `Routes`, bad dead-letter key -> existing texts.
    - Two dead-letter keys mapped to one address accepted.

- [ ] 3 Kafka: routed dead-letter resolve + compaction over every mapped topic
  - Files: src/Pernix.OutboxRelay.Destination.Kafka/KafkaAddressMap.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestination.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestinationFactory.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/KafkaAddressMapTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/KafkaDestinationTests.cs
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Unit.Tests --filter "FullyQualifiedName~Kafka"` green
  - Purpose: design C4 + C6 (Kafka). Req1 AC2-AC4, AC6, Req2 AC7, Req4 AC5, Req5 AC3, Req8 AC5.
  - Steps:
    - `KafkaAddressMap.Resolve`: `ByRoute` branch resolves by route for main and dead letter alike, code per design C4. `ByRoute is null` branch unchanged. Zero allocation.
    - `KafkaDestination.ValidateAsync`: compaction check loops `addresses.Distinct` when `deadLetterOf.Count > 0`; each compacted topic -> `TopicFailureText(topic, "is compacted and cannot hold dead letters of outbox '<outbox>'")`; joined `; ` in `Distinct` order; one `DestinationValidationException`. `Topic` destination text byte-identical to today.
    - `ContractViolation`: drop `dead letter on a Routes destination` branch.
    - Rewrite comment at `KafkaDestination.cs:84` ("Every mapped topic of a dead-letter destination applies.") and any "dead-letter destination has one address" comment in `KafkaDestinationFactory.cs`. No factory logic change.
  - Acceptance (unit tests):
    - `KafkaAddressMapTests`: dead letter on `ForRoutes` resolves mapped key; null for unmapped and NULL route; `ForTopic` dead letter unchanged.
    - `KafkaDestinationTests`: routed dead letter produced to mapped topic with dead-letter headers incl. `x-original-route`; size limit from resolved topic's `max.message.bytes`; compaction refusal for one and two mapped topics (`; ` join); `Topic` compaction text unchanged; `ContractViolation` text for unmapped.
    - Main send path unchanged: existing Kafka tests green unmodified.

- [ ] 4 Http: routed dead-letter resolve
  - Files: src/Pernix.OutboxRelay.Destination.Http/HttpEndpointMap.cs, src/Pernix.OutboxRelay.Destination.Http/HttpDestination.cs, src/Pernix.OutboxRelay.Destination.Http/HttpDestinationFactory.cs, tests/Pernix.OutboxRelay.Unit.Tests/Http/HttpEndpointMapTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Http/HttpDestinationSendTests.cs
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Unit.Tests --filter "FullyQualifiedName~Http"` green
  - Purpose: design C5 + C6 (Http). Req1 AC2, AC3, AC5, AC6, Req8 AC5.
  - Steps:
    - `HttpEndpointMap.Resolve`: drop `message.DeadLetter is null &&` in `ByRoute` branch. Same lookup as main, zero allocation.
    - `HttpDestination.ContractViolation`: drop dead-letter branch.
    - Rewrite any "dead-letter destination has one address" comment in `HttpDestinationFactory.cs`. No compile change (per-outbox variant for `DeadLetter.Destination` already built, `HttpDestinationFactory.cs:87-91`).
  - Acceptance (unit tests):
    - Routed dead letter uses route-level `Url`, `Method`, `Headers`, `ContentType` and per-outbox variant; `{route}` placeholder folded; `HttpDeadLetterHeaders.Apply` headers present incl. `x-original-route`.
    - Unmapped/NULL route on routed dead letter -> no endpoint, `ContractViolation` text without dead-letter branch.
    - Single-address dead letter unchanged: existing Http tests green unmodified.

- [ ] 5 ADR 0019 + ADR 0009 D8 superseded line
  - Files: docs/adr/0019-per-route-dead-letter-destinations.md, docs/adr/0009-explicit-per-row-routing.md, docs/adr/README.md
  - Agent: any
  - Verify: ADR follows format of `docs/adr/0018-*.md`; 0009 diff = one added header line only
  - Purpose: Req8 AC4, design § Docs and ADR.
  - Steps:
    - New `docs/adr/0019-per-route-dead-letter-destinations.md`, Status Accepted, supersedes ADR 0009 D8 (O36) only. Record: O1 chosen over O2-O7 (table in requirements.md § Options analysed); O1a withdrawn (gate rev 2: D7 change beyond goal); no fallback (Q1, O5); superset allowed (Q2); single-address main refusal (O6); held dead letter on drift answers O37 (startup coverage limits it to drift, row stays pending, nothing lost, visible via event 119 each attempt + `outbox_retrying`). ADR 0009 D7 untouched. Consequences: no new config keys, no DDL, no `IDestination` member, rollback rule (Req7 AC3).
    - `0009`: add `**Superseded in part by:** [0019](./0019-per-route-dead-letter-destinations.md) (D8, single-address dead-letter destination).` beside existing superseded line. Accepted text otherwise untouched.
    - `README.md`: index row for 0019, one-line summary in existing style.

- [ ] 6 Integration: Kafka routed dead letter + startup coverage failure
  - Deps: 1, 2, 3
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/Delivery/KafkaRoutesTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Startup/StartupValidationTests.cs
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Integration.Tests --filter "FullyQualifiedName~KafkaRoutesTests|FullyQualifiedName~StartupValidationTests"` green (Docker required)
  - Purpose: Req8 AC2, design § Integration Testing, E1.
  - Acceptance:
    - `KafkaRoutesTests`: main `Routes {a,b}` forced to fail permanently (oversize record or injected permanent fault), dead-letter destination `Routes {a: a.dlq, b: b.dlq}`. Each row lands in its own DLQ topic with key, payload, original headers and all seven dead-letter headers; `x-original-route` per row; `x-original-destination` = main destination. Existing single dead-letter test (`Routed_row_dead_letter_lands_on_the_single_dead_letter_topic_with_original_route`) unchanged and green.
    - `StartupValidationTests`: one E1 config (main `Routes {alerts, audit}`, DL `Routes {alerts}`) logs `StartupFailed` with exact text `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' has no dead-letter route for 'audit' of destination '<main>'`, exit 1.

- [ ] 7 Integration: unmapped dead letter visible in failed-row stats
  - Deps: 1, 2
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/Delivery/UnmappedDeadLetterStatsTests.cs
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Integration.Tests --filter "FullyQualifiedName~UnmappedDeadLetterStatsTests"` green (Docker required)
  - Purpose: foreman design-gate condition: unmapped dead letter stays visible without a fault metric. Req3 AC2, AC5.
  - Setup: PostgreSQL outbox, relay via `RelayFactory`, fake/recording destinations (`RecordingDestinationFactory`) with main `Routes {a}` and dead-letter `Routes {a}`. Seed a dead-letter pending row simulating config drift: route `b`, `retry_count > Retry.MaxRetryAttempts`, `last_error` = original reason. Pattern from `StatsMetricsTests` (gauge read) and `RoutingHoldTests`.
  - Acceptance:
    - Row never sent to any destination; row stays in table; `last_error` unchanged original reason (not `route not mapped: ` prefix); `next_attempt_at` finite.
    - `outbox.retrying` gauge counts the row (stats SQL `retry_count > 0 AND next_attempt_at <> 'infinity'`); `outbox.blocked` excludes it; no `outbox.dead_lettered`, no destination-fault metric.
    - Event 119 `DeadLetterFailed` with `dead-letter route not mapped: b` logged at each attempt (at least two attempts observed with short `Retry` delays), each followed by 122.
    - Fix-and-restart (Req3 AC5): restart relay with dead-letter `Routes {a, b}` -> row dead-lettered on next due read, no operator action.

- [ ] 8 Harness `kafka-dlq-routes` + allocation guard cells
  - Deps: 1, 3
  - Files: benchmarks/Pernix.OutboxRelay.Benchmarks/Scenarios/TermScenario.cs, benchmarks/Pernix.OutboxRelay.Benchmarks/Scenarios/KafkaOnlyScenario.cs, benchmarks/Pernix.OutboxRelay.Benchmarks/Infrastructure/KafkaMock.cs, benchmarks/Pernix.OutboxRelay.Benchmarks/Infrastructure/TestDestinations.cs, benchmarks/Pernix.OutboxRelay.Benchmarks/Infrastructure/Workload.cs, tests/Pernix.OutboxRelay.Unit.Tests/Allocation/AllocationGuardTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Allocation/AllocationCeilings.cs, BENCHMARKS.md, docs/development.md
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Unit.Tests --filter "FullyQualifiedName~Allocation"` green; `dotnet run -c Release --project benchmarks/Pernix.OutboxRelay.Benchmarks -- kafka-dlq-routes` exits 0
  - Purpose: design C7. Req6 AC1-AC4, G4.
  - Steps:
    - `TermScenario`: dest `dlq-routes`: main `PermanentFaultDestination` declaring `Routes {bench}`, rows route `bench`, dead letter `KafkaMock.CreateDeadLetterRoutes(mode)` built with `KafkaAddressMap.ForRoutes({ "bench": "bench-dlq" })`, non-compacted `Config` preset. Unit `dlq-msg`, same `n`/`warm` as `dlq`.
    - `KafkaOnlyScenario`: verb `kafka-dlq-routes`, same cells as `kafka-dlq` on routed mock.
    - `PermanentFaultDestination`, `Workload`: optional route parameter, default NULL so existing cells byte-identical.
    - `AllocationGuardTests`: cells `term <Mode> dlq-routes b500 h1` for `None`, `PerKey`, `Strict`. `AllocationCeilings`: three rows from 5 measured runs, median + margin rule as existing rows; record measurements in commit message.
    - `BENCHMARKS.md`, `docs/development.md`: `kafka-dlq-routes` verb row, `dlq-routes` in `--dests`; `all` order list updated if verb joins it.
  - Acceptance:
    - Each routed ceiling's median <= matching `term <Mode> dlq b500 h1` limit (Req6 AC2).
    - Existing `dlq`, `kafka`, `kafka-dlq` ceilings unchanged (Req6 AC1, AC3).

- [ ] 9 Docs: configuration, delivery, runbook
  - Deps: 1, 2, 3, 4, 5
  - Files: docs/configuration.md, docs/delivery.md, docs/runbook.md
  - Agent: any
  - Verify: `dotnet test tests/Pernix.OutboxRelay.Unit.Tests --filter "FullyQualifiedName~RunbookExampleTests|FullyQualifiedName~ReadmeConfigExampleTests"` green; every quoted message text matches code byte-for-byte
  - Purpose: Req8 AC3, Req7 AC3, design § Docs and ADR, foreman runbook condition.
  - Steps:
    - `docs/configuration.md`: `DeadLetter.Destination` row (may declare `Routes`, coverage rule, superset allowed, no fallback); Http `{route}` placeholder note (applies to dead letters on routed dead-letter destination); Startup validation stage text; Refused list: remove `... declares Routes. A dead-letter destination has one address.`, add E1 and E2 texts (requirements.md Req2 AC1, AC2); compaction bullet "every mapped topic"; one example (design § Data Models); note that outboxes with and without routes cannot share one dead-letter destination, with the two-destination setup (routed outbox -> DL with `Routes`, single-address outbox -> separate single-address DL). Link ADR 0019.
    - `docs/delivery.md`: § Dead letters routed addressing, unmapped -> dead-letter pending with 119 text `dead-letter route not mapped: <route>`; same sharing note + two-destination setup; § Routing line 198 ("A dead-letter destination always has one address") rewritten; § Rolling back: before rollback point `DeadLetter.Destination` at a single-address destination, pending rows stay pending.
    - `docs/runbook.md` (foreman gate): section 6c bullet "Dead-letter route not mapped": symptom `DeadLetterFailed` (event 119) with `dead-letter route not mapped: <route>` at each attempt, then 122; no destination-fault metric, no pause; row counted in `outbox_retrying` (Failed rows alert); cause config drift since startup coverage check; fix: map the route in the dead-letter destination's `Routes`, restart, row dead-letters on next due read. Section 5: in First actions item 7 (Failed rows) name unmapped dead letters as counted failed rows, link 6c. Distinguish from held rows (`route not mapped: ` prefix in `last_error`): `last_error` keeps original reason.
  - Acceptance:
    - Every Req8 AC3 item present. Runbook symptom line present in 6c and referenced from §5.
    - No doc claims a dead-letter destination always has one address.
