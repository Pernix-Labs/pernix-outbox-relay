---
status: approved
createdAt: 2026-12-01T04:39:31Z
updatedAt: 2026-12-01T04:47:06Z
approvedAt: 2026-12-01T04:47:06Z
---

# Requirements: Per-route dead letters

**Spec ID:** 2026-12-01-per-route-dead-letter
**Author:** Architect (Orca tasks task_be1b8c075530, task_21a5758b9b76, task_47fb2c6436d5)
**Revision:** 2. Gate rev 2 applied: Q3 amendment (O1a) withdrawn, ADR 0009 D7 xor kept, rev 1 Req9 and `IDestination.HasRoutelessAddress` dropped. Rev 1 gate: O1, Q1, Q2 approved as recommended.

## Introduction

Base: `main` `94b0c09`. Let one outbox dead-letter each route to its own address (e.g. `risk.alerts` -> `risk.alerts.dlq`), while today's single dead-letter destination keeps working unchanged.

Current state, relevant facts:

- Destination is one address xor `Routes` map (ADR 0009 D7). Kafka: `Topic` xor `Kafka.Routes` (route -> topic), both set refused `... Kafka: Topic and Routes are both set; set exactly one` (`KafkaDestinationFactory.cs:93`). Http: `Url` xor `Http.Routes` (route -> endpoint object), both set refused `... Url and Routes are both set; set exactly one` (`HttpPlanCompiler.cs:578`). ADR 0009 rejected O31 (reserved NULL key mixed with real routes, "single address and map in one destination under another name"). This spec keeps D7 untouched.
- `IDestination.Routes`: null = single address, takes NULL-route rows only. Set = takes rows whose route is a key only. Core holds every other row (ADR 0009 "one acceptance rule"). Held rows are never dead-lettered. Factories get no dead-letter role (`DestinationContext` carries `Mode` only).
- `Outboxes[].DeadLetter.Destination` names one destination. Startup refuses one that declares `Routes`: `RelayStartupValidator.CheckRoutes` (`src/Pernix.OutboxRelay.Core/Configuration/RelayStartupValidator.cs:145`), message `... declares Routes. A dead-letter destination has one address.` ADR 0009 D8 (O36) chose this. ADR 0009 rejected O37 (dead letter through the dead-letter destination's own `Routes`): unmapped route would need a held dead letter.
- `IDestination.SendAsync` contract: `DeadLetter` set -> `Routes` null, single address, `Route` data only. `KafkaAddressMap.Resolve` and `HttpEndpointMap` return no address for a dead letter on a `Routes` map. Both transports have `ContractViolation` branch `dead letter on a Routes destination`.
- `DeliveryTerm` holds one dead-letter `IDestination` per term. Kafka: one producer per outbox and destination.
- Kafka refuses a compacted dead-letter topic at validation, today only for a `Topic` destination (`KafkaDestination.cs:85`). A `Routes` destination describes every distinct mapped topic in one request.
- Dead-letter send failure -> row dead-letter pending: `last_error` keeps original reason, backoff from `Retry`, `DeadLetterFailed` (event 119), no pause. PerKey/Strict: dead-letter send is the scope's one send. Pending row holds its scope until confirmed.
- Dead-letter headers: `x-dead-letter-reason`, `x-retry-attempts`, `x-original-destination`, `x-original-outbox`, `x-original-id`, `x-failed-at`, `x-original-route`.
- Metric `outbox.dead_lettered` tags `outbox`, `destination`. Logs 118/119/122 name the dead-letter destination.
- ADR 0005 allocation guard: `tests/Pernix.OutboxRelay.Unit.Tests/Allocation/`. Harness cell `kafka-dlq`.

### Terms

- **Routed main.** Main destination that declares `Routes`.
- **Single-address main.** Main destination with `Routes` null.
- **Covers.** A dead-letter destination with `Routes` covers a routed main when every main route key is a dead-letter route key. Extra dead-letter keys allowed (Q2).

### Options analysed

| Id | Option | Verdict |
|---|---|---|
| O1 | Dead-letter destination may declare `Routes`. Dead letter addressed by its original route. | **Chosen** (gate). Zero new config keys. One dead-letter destination, one producer, one term object. Core decides by key sets. Lookup = same frozen-dictionary hit as main sends. Cross-transport works. |
| O1a | Amendment (rev 1 gate): uniform resolvability rule needing a destination with both a single address and `Routes`. | **Withdrawn** (gate rev 2). Changing main-destination routing semantics (ADR 0009 D7) is beyond the goal. A second dead-letter destination covers the shared case. |
| O2 | Per-route override on outbox: `DeadLetter.Routes: { "<route>": "<destination>" }`. | Rejected. Config bloat, N dead-letter destinations per term, N Kafka producers per outbox, N disposes in stop budget. |
| O3 | Outbox maps route -> topic name (`DeadLetter.Topics`). | Rejected. Kafka addressing in Core outbox config. No Http story. |
| O4 | Naming convention (`<topic>.dlq`). | Rejected. Opinionated, implicit, unvalidatable. |
| O5 | Catch-all key as fallback for unmapped routes. | Rejected (gate, Q1). ADR 0009 bans catch-all. Shared DLQ = several keys mapped to one topic. |
| O6 | Refuse single-address main + dead-letter destination with `Routes` (rev 0 Req2 AC1). | **Chosen** (gate rev 2). Rev 1 "superseded by O1a" withdrawn with O1a. Refusal names the fix: a separate single-address dead-letter destination. |
| O7 | Reserved or null key inside `Routes` for NULL-route rows. | Rejected. ADR 0009 O31. `IReadOnlySet<string>` null element breaks nullability and `RouteKeyRule`. Implicit. |

Unmapped dead letter (only by config drift after startup rule, Req3): handled as a dead-letter send failure, row stays pending, nothing lost. This is the "held dead letter" ADR 0009 O37 named. Startup rule keeps it rare. Needs ADR (Req8).

## Alignment with Product Vision

`docs/product.md` "Configured only": per-route DLQs are config, no code. "At least once, never lost": an unmapped dead letter stays pending. "Transports added as modules": Core decides by key sets.

## Goals

- **G1.** An outbox can dead-letter each route to its own address via a dead-letter destination that declares `Routes`.
- **G2.** Every config valid on `94b0c09` starts and behaves identically (addresses, headers, logs, metrics, failure messages).
- **G3.** Startup fails fast when a dead-letter destination with `Routes` does not cover its main destination.
- **G4.** No allocation regression on any dead-letter or main path. Routed dead letter allocates no more than single-address dead letter.
- **G5.** Tests, docs, ADR updated. No DDL change.

## Non-goals

- **NG1.** Fallback for unmapped routes (O5, Q1 decided).
- **NG2.** Several dead-letter destinations per outbox (O2).
- **NG3.** New metric tags (route, topic) on `outbox.dead_lettered` or logs.
- **NG4.** Per-route pause or retry policy.
- **NG5.** Changes to ordering semantics, headers set, DDL, leadership, health.
- **NG6.** Topic creation or partition-count checks for DLQ topics.
- **NG7.** Exact key-set equality between main and dead-letter `Routes` (Q2 decided: superset allowed, Req2 AC2).
- **NG8.** Changes to main-destination routing or ADR 0009 D7 xor (O1a withdrawn).

## Requirements

### Requirement 1: Dead-letter destination with Routes

**User Story:** As producing team with one outbox feeding several topics, I want each route's dead letters in their own topic, so that each consumer team owns its DLQ.

#### Acceptance Criteria

1. WHEN `Outboxes[].DeadLetter.Destination` names a destination that declares `Routes` AND Req2 passes THEN startup SHALL accept it. Refusal `... declares Routes. A dead-letter destination has one address.` SHALL be removed.
2. WHEN a row is dead-lettered on a dead-letter destination with `Routes` AND its route is a key THEN relay SHALL send to the address mapped for that route. Otherwise Req3.
3. WHEN dead-letter destination declares `Routes` THEN key, payload, headers and dead-letter headers SHALL equal those of a single-address dead letter, `x-original-route` included.
4. WHEN dead-letter destination is Kafka with `Routes` THEN every dead letter of the outbox SHALL go through that destination's one producer, with forced settings of the outbox's `Ordering.Mode`.
5. WHEN dead-letter destination is Http with `Routes` THEN route-level `Url`, `Method`, `Headers`, `ContentType` SHALL apply exactly as to a main send of that route.
6. WHEN dead-letter destination declares `Routes` THEN main and dead-letter destination MAY use different transports or clusters.
7. WHEN two dead-letter route keys map to one address THEN startup SHALL accept it.
8. WHEN `IDestination` contract documented THEN it SHALL read: Core calls `SendAsync` only for a row the destination resolves. `Routes` null: single address, NULL-route rows (main) or any row with `Route` as data (`DeadLetter` set). `Routes` set: only a row whose route is a key, sent to its mapped address. Same rule for main and dead letter.

### Requirement 2: Startup validation

**User Story:** As operator, I want config mistakes refused at start, so that no dead letter waits on a missing mapping in production.

#### Acceptance Criteria

1. IF dead-letter destination declares `Routes` AND main is routed AND dead-letter `Routes` does not cover it THEN startup SHALL fail with one message per outbox naming every missing key in ordinal order: `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' has no dead-letter route for '<k1>', '<k2>' of destination '<main>'`.
2. IF dead-letter destination declares `Routes` AND main is single-address THEN startup SHALL fail with one message per outbox: `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' declares Routes but destination '<main>' has one address; name a separate single-address dead-letter destination`.
3. WHEN dead-letter `Routes` has keys the main destination lacks THEN startup SHALL accept it (Q2 decided).
4. WHEN dead-letter destination has no `Routes` THEN startup SHALL accept it for any main, as today.
5. Examples that SHALL hold. Single-address main + dead-letter `Routes`: refused (AC2). Main `Routes {a,b}` + dead-letter `Routes {a}`: refused, lists `'b'`. Main `Routes {a}` + dead-letter `Routes {a,b}`: accepted. Main `Routes {a}` + single-address dead letter: accepted, unchanged.
6. WHEN dead-letter destination declares `Routes` THEN existing route key rules (non-empty set, key pattern) SHALL apply to it.
7. IF any mapped topic of a Kafka dead-letter destination with `Routes` is compacted THEN destination stage SHALL fail with existing text `OutboxRelay.Destinations[<name>]: topic '<topic>' is compacted and cannot hold dead letters of outbox '<outbox>'`, joined per existing multi-topic rule.
8. WHEN one dead-letter destination serves several outboxes THEN Req2 SHALL run per outbox.
9. WHEN checks run THEN they SHALL run in existing stages (key-set checks in bounds-and-routes stage, compaction in destination stage). No new stage, no network I/O beyond today's describe.
10. WHEN failure text built THEN it SHALL contain only setting paths, outbox and destination names and route keys. Never row data.

### Requirement 3: Unmapped dead letter at runtime

**User Story:** As operator, I want a dead letter whose route has no dead-letter address kept, so that config drift never loses or misdelivers a message.

Reachable only when a dead-letter pending row survives a config change.

#### Acceptance Criteria

1. IF dead-letter destination declares `Routes` AND row route is not a key (NULL included) THEN Core SHALL NOT call `SendAsync`.
2. WHEN AC1 applies THEN Core SHALL treat it as a failed dead-letter send: row dead-letter pending, `last_error` keeps original reason, `retry_count` and `next_attempt_at` per existing dead-letter retry rule, `DeadLetterFailed` (event 119) with error text `dead-letter route not mapped: <route>` (`(none)` for NULL, truncation as `MessageHeld`), `DeadLetterRetryScheduled` (event 122), no pause, no `outbox.dead_lettered`.
3. WHEN AC1 applies THEN `last_error` SHALL NOT start with `route not mapped: `.
4. WHEN AC1 applies under `PerKey`/`Strict` THEN row SHALL hold its scope as any dead-letter pending row.
5. WHEN config fixed and relay restarted THEN pending row SHALL dead-letter on its next due read with no operator action.
6. WHEN dead-letter destination has no `Routes` THEN dead-letter behavior SHALL be unchanged, any route accepted as data.
7. Cases that SHALL hold. NULL route on dead-letter `Routes`: unmapped (AC2). Route `x` not a key on dead-letter `Routes`: unmapped (AC2).

### Requirement 4: Ordering, stop, headers

**User Story:** As consumer of ordered topics, I want per-route DLQs to keep today's ordering guarantees.

#### Acceptance Criteria

1. WHEN `PerKey`/`Strict` THEN a routed dead-letter send SHALL count as the scope's one unconfirmed send.
2. WHEN `OnPermanentFailure` is `Block` THEN routed dead letter SHALL precede block as single-address dead letter does.
3. WHEN relay stops THEN stop budget, `DeadLetterDeferredByStop`, dispose of the one dead-letter destination SHALL be unchanged.
4. WHEN routed dead letter sent THEN `x-original-destination` SHALL name main destination and `x-original-route` SHALL carry the route.
5. WHEN Kafka routed dead letter sent THEN pre-send size check SHALL use the resolved topic's `max.message.bytes`, added headers counted.

### Requirement 5: Observability

#### Acceptance Criteria

1. WHEN routed dead letter confirmed THEN `outbox.dead_lettered` SHALL record tags `outbox`, `destination` only.
2. WHEN events 118, 119, 122 logged THEN they SHALL keep current fields.
3. WHEN dead-letter send fails on a routed dead-letter destination THEN error text SHALL come from the transport or Req3 AC2 only, never key, payload, header values.

### Requirement 6: Performance (ADR 0005)

#### Acceptance Criteria

1. WHEN single-address dead letter sent THEN allocations per message SHALL NOT rise above current guard ceiling.
2. WHEN routed dead letter sent THEN address resolution SHALL be one lookup in a map built at startup, no allocation, and allocations per message SHALL NOT exceed single-address dead-letter ceiling.
3. WHEN main send runs THEN its path SHALL be unchanged.
4. WHEN allocation guard runs THEN it SHALL cover routed dead letter (Kafka) with a ceiling from measurement. Harness SHALL expose a routed dead-letter variant (e.g. `kafka-dlq-routes`).

### Requirement 7: Backward compatibility and rollback

#### Acceptance Criteria

1. WHEN config valid on `94b0c09` THEN relay SHALL start and behave identically (G2).
2. WHEN schema checked THEN V001 SHALL be unchanged.
3. WHEN rolling back to a build before this spec with a dead-letter destination that declares `Routes` THEN that build refuses it at startup with the existing message. Docs SHALL say: point `DeadLetter.Destination` at a single-address destination before rollback. Pending rows stay pending.
4. WHEN public Core API reviewed THEN no member SHALL be removed or renamed. `IDestination` SHALL gain no member.

### Requirement 8: Tests, docs, ADR

#### Acceptance Criteria

1. WHEN tests run THEN unit tests SHALL cover: Req2 AC1 message (every missing key, ordering, one message per outbox), Req2 AC2 message, every Req2 AC5 example, removal of the old dead-letter `Routes` refusal (`RelayStartupValidatorTests`), Kafka and Http dead-letter address by route, compaction of each mapped DLQ topic, Req3 AC7 cases in `DeliveryTerm` for `None`, `PerKey`, `Strict`, `Block`.
2. WHEN integration tests run THEN one Kafka test SHALL dead-letter two routes through a dead-letter destination with `Routes` and assert topic and headers per row.
3. WHEN docs updated THEN `docs/configuration.md` (`DeadLetter.Destination` row, `{route}` placeholder, Startup validation, Refused list, one dead-letter `Routes` example) and `docs/delivery.md` (§ Dead letters, rollback note) SHALL describe Req1-Req3, Req7 AC3. Both SHALL note that outboxes with and without routes cannot share one dead-letter destination, and show the two-destination setup: a routed outbox naming a dead-letter destination with `Routes`, a single-address outbox naming a separate single-address dead-letter destination.
4. WHEN ADR written THEN a new ADR SHALL supersede ADR 0009 D8 (O36) only, and record O1 over O2-O7, O1a withdrawn with gate rev 2 reason, the no-fallback rule (Q1), superset rule (Q2) and the single-address main refusal (O6). ADR 0009 D7 SHALL stay untouched. ADR 0009 SHALL get a `Superseded in part by` line for D8, Accepted text otherwise untouched.
5. WHEN comments reference "dead-letter destination has one address" in code THEN they SHALL be updated (`IDestination`, `KafkaDestination.cs:84`, `ContractViolation` in both transports, both factories).

## Non-Functional Requirements

### Code Architecture and Modularity
- Core decides by `IDestination.Routes` key sets. No transport type in Core.
- Address resolution stays inside `KafkaAddressMap`, `HttpEndpointMap`.
- No new config keys. No new `DeliveryResult`, `FailureDecision` or row state.

### Performance
- Req6. ADR 0005 guard enforced in CI.

### Security
- No secret, key, payload or header value in any new message, log or fault text.

### Reliability
- At least once unchanged. Dead letter never dropped or sent to an address its route was not mapped to (Req3).

### Usability
- One startup failure per outbox lists every missing key, or names the separate single-address fix.
- Docs give copy-paste examples: Kafka main `Routes` + Kafka dead-letter `Routes`, and the two-destination setup for outboxes with and without routes.
