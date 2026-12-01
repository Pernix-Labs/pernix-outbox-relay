# 0019. Let a dead-letter destination declare `Routes` and address each dead letter by its original route

**Status:** Accepted
**Date:** 2026-12-01
**Deciders:** Apostolos Stephanou
**Related specs:** [2026-12-01-per-route-dead-letter](../specs/2026-12-01-per-route-dead-letter/)
**Supersedes:** in [0009](./0009-explicit-per-row-routing.md), D8 (O36, single-address dead-letter destination). The rest of 0009 stands, D7 included.

## Context

[ADR 0009](./0009-explicit-per-row-routing.md) routes each row explicitly inside its destination. D7 makes a destination single-address xor a `Routes` map, with no default and no catch-all. D8 (O36) refused at startup any dead-letter destination that declares `Routes`, so every dead letter of an outbox went to one address with the original route as data (`x-original-route`). ADR 0009 rejected O37 (route the dead letter through the dead-letter destination's own `Routes`) because an unmapped route would need a dead letter for the dead letter, or a held dead letter.

One outbox table often feeds several topics owned by different consumer teams (e.g. `risk.alerts`, `risk.scores`). Each team wants its own DLQ (`risk.alerts.dlq`). Under D8 the outbox has one DLQ for all routes.

Constraints:

- Product principle "configured only": per-route DLQs need configuration, no relay code.
- "At least once, never lost": a dead letter is never dropped or sent to an address its route was not mapped to.
- ADR 0009 D7 xor and its acceptance rule stay unchanged for main destinations.
- [ADR 0005](./0005-allocation-conscious-hot-path.md): no allocation regression on any dead-letter or main path.
- Every configuration valid before this change starts and behaves identically.

## Decision

A dead-letter destination may declare `Routes`, and a dead letter on it goes to the address mapped for the row's original route through the same frozen map a main send uses (O1). Startup refuses a dead-letter `Routes` map that does not cover its routed main destination, and refuses it for a single-address main.

- **D1. O1: dead letter addressed by its original route.** `Outboxes[].DeadLetter.Destination` may name a destination with `Kafka.Routes` or `Http.Routes`. Core applies the one acceptance rule (`RouteAcceptance.Accepts`) to the dead-letter destination's `Routes`, and the transport resolves the address in `KafkaAddressMap` or `HttpEndpointMap` with one lookup in a map built at startup. Key, payload, headers and dead-letter headers equal those of a single-address dead letter. `x-original-destination` names the main destination, `x-original-route` carries the route. Http route-level `Url`, `Method`, `Headers` and `ContentType` apply as for a main send of that route. Main and dead-letter destination may use different transports or clusters. Two keys may map to one address, so several routes can share a DLQ.
- **D2. Coverage at startup, no fallback (Q1).** When the main destination is routed and the dead-letter destination declares `Routes`, every main route key must be a dead-letter route key. Otherwise the bounds-and-routes stage fails once per outbox naming every missing key in ordinal order: `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' has no dead-letter route for '<k1>', '<k2>' of destination '<main>'`. There is no catch-all or fallback key (O5 rejected, same stance as ADR 0009 D7).
- **D3. Superset allowed (Q2).** Dead-letter `Routes` may hold keys the main destination lacks, so one dead-letter destination can serve several routed outboxes. The check runs per outbox. Existing route key rules (non-empty set, key pattern) apply to dead-letter `Routes`.
- **D4. Single-address main with a routed dead-letter destination is refused (O6).** Startup fails once per outbox: `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' declares Routes but destination '<main>' has one address; name a separate single-address dead-letter destination`. Outboxes with and without routes therefore cannot share one dead-letter destination. A dead-letter destination without `Routes` keeps today's behavior for any main.
- **D5. Held dead letter on drift (answers ADR 0009 O37).** D2 limits an unmapped dead letter to configuration drift after startup, i.e. a dead-letter pending row that survives a config change. Core does not call `SendAsync`. It treats the row as a failed dead-letter send: the row stays dead-letter pending, `last_error` keeps the original reason, `retry_count` and `next_attempt_at` follow the existing dead-letter retry rule, event 119 `DeadLetterFailed` logs `dead-letter route not mapped: <route>` (`(none)` for NULL, truncated as `MessageHeld`) on each attempt, event 122 `DeadLetterRetryScheduled` follows, and the row counts in `outbox.retrying`. No pause, no `outbox.dead_lettered`. Under `PerKey` and `Strict` the row holds its scope as any dead-letter pending row. Nothing is lost, and after the config is fixed and the relay restarted the row dead-letters on its next due read with no operator action. No dead letter for the dead letter is needed.
- **D6. Kafka compaction refusal covers every mapped topic.** A Kafka dead-letter destination with `Routes` fails the destination stage when any mapped topic is compacted, with the existing text per topic, joined by the existing multi-topic rule. Pre-send size check uses the resolved topic's `max.message.bytes`.
- **D7. `IDestination` contract text.** Core calls `SendAsync` only for a row the destination resolves. `Routes` null: single address, NULL-route rows for a main send, any row with `Route` as data for a dead letter. `Routes` set: only a row whose route is a key, sent to its mapped address. Same rule for main and dead letter.

Gate rulings (2026-12-01):

- **Q1.** No fallback for unmapped routes. A shared DLQ is several keys mapped to one topic.
- **Q2.** Dead-letter `Routes` may be a superset of the main destination's `Routes`. Exact key-set equality is not required.
- **Rev 2.** O1a withdrawn, ADR 0009 D7 kept, O6 restored.

## Alternatives considered

- **O1a Uniform resolvability rule with a destination holding both a single address and `Routes`** — approved as a rev 1 amendment, then withdrawn at gate rev 2: changing main-destination routing (ADR 0009 D7) is beyond the goal, and a second dead-letter destination covers the shared case.
- **O2 Per-route override on the outbox (`DeadLetter.Routes: { "<route>": "<destination>" }`)** — config bloat, N dead-letter destinations per term, N Kafka producers per outbox and N disposes inside the stop budget.
- **O3 Outbox maps route to topic name (`DeadLetter.Topics`)** — Kafka addressing in Core outbox config, and no Http story.
- **O4 Naming convention (`<topic>.dlq`)** — opinionated, implicit and cannot be validated at startup.
- **O5 Catch-all key as fallback for unmapped routes** — ADR 0009 bans a catch-all (Q1). A shared DLQ is several keys mapped to one topic.
- **O7 Reserved or null key inside `Routes` for NULL-route rows** — ADR 0009 O31 under another name. A null element in `IReadOnlySet<string>` breaks nullability and `RouteKeyRule`, and the rule is implicit.
- **Keep ADR 0009 D8** — one DLQ per outbox, so consumer teams of different routes share and filter one DLQ.

## Consequences

- **No new config keys.** `Kafka.Routes` and `Http.Routes` already bind for any destination. One dead-letter destination, one Kafka producer per outbox and destination, one dead-letter `IDestination` per term, as before.
- **No DDL change.** V001 is unchanged and `last_error` semantics are unchanged.
- **No `IDestination` member** added, removed or renamed. Only its contract comments change (D7). No new `DeliveryResult`, `FailureDecision`, `Outcome` or row state. Core decides by key sets and names no transport.
- **Compatibility.** Every configuration valid before this change has a single-address dead-letter destination and takes the unchanged path. Addresses, headers, logs (118, 119, 122), metrics (`outbox.dead_lettered` tags `outbox`, `destination` only) and failure texts are identical.
- **Rollback.** A build before this change refuses a dead-letter destination that declares `Routes` at startup with the old message. Before rolling back, point `DeadLetter.Destination` at a single-address destination. Dead-letter pending rows stay pending and dead-letter on the old build.
- **Allocation.** Routed dead-letter resolution is one frozen-map lookup with no allocation and stays within the single-address dead-letter ceiling. The harness gains verb `kafka-dlq-routes` and `term` dest `dlq-routes`. The allocation guard gains cells `term <Mode> dlq-routes b500 h1` for `None`, `PerKey` and `Strict`. The main send path is unchanged. <!-- [adr-honest-edit] guard cells were misnamed as kafka-dlq-routes -->
- **Routed dead-letter cost.** A routed dead letter costs about +48 B/msg over a NULL-route dead letter (`term` `dlq-routes` vs `dlq` guard medians). All of it is the existing `x-original-route` header, which any dead letter with a non-null route already pays. Route resolution allocates nothing.
- **Drift is visible, not silent.** An unmapped dead letter repeats event 119 on every attempt and stays in `outbox.retrying` until the config is fixed. Under `PerKey` and `Strict` it holds its scope meanwhile.
- A mixed deployment (outboxes with and without routes) needs two dead-letter destinations: a routed one for routed outboxes and a single-address one for the rest.
