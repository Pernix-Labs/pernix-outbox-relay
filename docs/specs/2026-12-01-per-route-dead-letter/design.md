---
status: approved
createdAt: 2026-12-01T04:48:41Z
updatedAt: 2026-12-01T04:50:51Z
approvedAt: 2026-12-01T04:50:51Z
---

# Design: Per-route dead letters

**Spec ID:** 2026-12-01-per-route-dead-letter
**Requirements:** [requirements.md](./requirements.md) (rev 2, approved)
**Base:** `main` `94b0c09`

## Overview

Implements O1: a dead-letter destination may declare `Routes`. A dead letter resolves by its original route through the same frozen map a main send uses. No new config key, no new `IDestination` member, no DDL.

Change is four small cuts:

1. **Transports.** `KafkaAddressMap.Resolve` and `HttpEndpointMap.Resolve` stop rejecting `DeadLetter` on a `Routes` map. Same lookup as main.
2. **Startup.** `RelayStartupValidator` drops the dead-letter `Routes` refusal and adds one coverage check per outbox (Req2 AC1, AC2).
3. **Core runtime.** `DeliveryTerm.SendDeadLetter` applies `RouteAcceptance.Accepts` to the dead-letter destination's `Routes`. Unmapped -> existing dead-letter failure path, no send (Req3).
4. **Kafka validation.** Compaction refusal covers every distinct mapped topic of a dead-letter destination (Req2 AC7).

Rest is comments, tests, harness cell, docs, ADR 0019.

## Code Reuse Analysis

### Existing Components to Leverage

- **`RouteAcceptance.Accepts`** (`src/Pernix.OutboxRelay.Core/Delivery/RouteAcceptance.cs`): the one acceptance rule. Reused verbatim for dead letters when dead-letter `Routes` is set. Null `Routes` path skipped, so single-address dead letter keeps "route is data".
- **`FailurePolicy.OnDeadLetterFailed` + `DeliveryTerm.RetryDeadLetter`**: unmapped dead letter enters as a dead-letter failure with a fixed error. Writes `last_error` = original reason, `retry_count`/`next_attempt_at` per existing rule, logs 119 + 122. No new `FailureDecision`, `Outcome` or row state.
- **`FailurePolicy.HoldRoute`**: route text and truncation for the unmapped error (`(none)` for NULL, 63 chars + `...(truncated)`), as `MessageHeld`.
- **`KafkaAddressMap` / `HttpEndpointMap`**: frozen `ByRoute` maps already built at startup. Http map already compiles a variant per outbox that names the destination as `DeadLetter.Destination` (`HttpDestinationFactory.cs:87-91`), so `Source.Outbox` lookup works for routed dead letters with no compile change.
- **`KafkaDestination.ValidateAsync` describe**: already describes every `addresses.Distinct` topic in one request and joins topic failures with `; `. Compaction check moves onto the same `Distinct` loop and join.
- **`KafkaDestinationFactory` `deadLetterOf`**: already computed for every destination named by any `DeadLetter.Destination`, regardless of `Routes`.
- **`KafkaDeadLetterHeaders.Merge`, `HttpDeadLetterHeaders.Apply`**: unchanged. `x-original-route` already set from `Route`.
- **`KafkaRecordSize.Limit(topicConfig, ...)`**: already per resolved address, so routed dead letter checks the resolved topic (Req4 AC5) with no change.
- **Benchmark `TermScenario` `dlq` cell, `KafkaMock.CreateDeadLetter`**: extended with a routed variant.

### Integration Points

- **Config binding:** none. `Kafka.Routes` / `Http.Routes` already bind for any destination.
- **Database:** none. V001 unchanged. `last_error` semantics unchanged (Req3 AC3).
- **`OutboxWorker.NewTerm` / `DeadLetterTarget`:** unchanged. Still one dead-letter `IDestination` per term, one producer per outbox and destination.
- **Metrics/logs:** unchanged signatures and tags (Req5).

## Architecture

```mermaid
graph TD
    subgraph Startup
        V1[Config stage<br/>RelayConfigurationValidator<br/>unchanged] --> V2[Store stage<br/>unchanged]
        V2 --> V3[Destination stage<br/>ProbeAsync -> ValidateAsync]
        V3 --> V4[Bounds and routes stage<br/>CheckTermDestinationsAsync]
        V3 -. Kafka .-> C1[compaction check over<br/>addresses.Distinct]
        V4 --> R1[CheckRoutes main]
        V4 --> R2[CheckRoutes dead letter<br/>refusal removed]
        V4 --> R3[CheckDeadLetterCoverage<br/>new]
    end
    subgraph Runtime[DeliveryTerm]
        F[FailureDecision.DeadLetter] --> S{deadLetterRoutes null?}
        S -- yes --> SEND[SendAsync dead letter<br/>single address]
        S -- no --> A{RouteAcceptance.Accepts}
        A -- yes --> SENDR[SendAsync dead letter]
        A -- no --> U[RetryDeadLetter<br/>'dead-letter route not mapped: r'<br/>no SendAsync]
        SENDR --> M[Resolve: ByRoute.TryGetValue<br/>Kafka / Http]
    end
```

Design rules held:

- Core decides by key sets only. No transport type in Core.
- Address resolution stays in `KafkaAddressMap` / `HttpEndpointMap`.
- ADR 0009 D7 xor untouched. Main routing (`Dispatch`, `routes`) untouched.

## Components and Interfaces

### C1. `IDestination` contract comment

- **File:** `src/Pernix.OutboxRelay.Core/Abstractions/IDestination.cs`
- **Change:** comment only (Req1 AC8, Req7 AC4). Text:
  - `Routes`: "Null: single address. Otherwise the ordinal, non-empty set of routes it maps, fixed for the instance's lifetime. Core calls SendAsync only for a row the destination resolves."
  - `SendAsync`: "Routes null: send to the single address; main sends carry NULL-route rows only, dead letters (DeadLetter set) any row, Route as data. Routes set: only a row whose Route is a key, sent to its mapped address. Same rule for main and dead letter."
- No member added or renamed.

### C2. `RelayStartupValidator` bounds and routes stage

- **File:** `src/Pernix.OutboxRelay.Core/Configuration/RelayStartupValidator.cs`
- **Change:** replace two independent `CheckTermDestinationAsync` calls per outbox with one `CheckTermDestinationsAsync(outbox, ...)` that:
  1. Creates main instance and, if configured, dead-letter instance (same `DestinationContext` as today).
  2. Runs `SendBound` check on each (unchanged text).
  3. Runs `CheckRoutes(outbox, name, routes, failures)` on each. `deadLetter` parameter and its refusal branch deleted (Req1 AC1). Empty-set and key-pattern rules now apply to dead-letter `Routes` too (Req2 AC6), same texts.
  4. Runs `CheckDeadLetterCoverage` (below) while both instances live.
  5. Disposes both in `finally` (dead letter first, then main; each awaited, as today).
- **New private static:**

```csharp
// Keys come from config, never row data. Superset allowed (Q2). No fallback (Q1).
private static void CheckDeadLetterCoverage(
    string outbox, string? main, IReadOnlySet<string>? mainRoutes,
    string? deadLetter, IReadOnlySet<string>? deadLetterRoutes, List<string> failures)
{
    if (deadLetterRoutes is not { Count: > 0 })
    {
        return; // null: any main (Req2 AC4). Empty: already refused by CheckRoutes.
    }

    if (mainRoutes is null)
    {
        failures.Add($"Outboxes[{outbox}].DeadLetter.Destination: destination '{deadLetter}' declares Routes but destination '{main}' has one address; name a separate single-address dead-letter destination");
        return;
    }

    var missing = mainRoutes.Where(k => k is not null && !deadLetterRoutes.Contains(k)).Order(StringComparer.Ordinal).ToList();
    if (missing.Count > 0)
    {
        failures.Add($"Outboxes[{outbox}].DeadLetter.Destination: destination '{deadLetter}' has no dead-letter route for '{string.Join("', '", missing)}' of destination '{main}'");
    }
}
```

- `Prefixed` adds `OutboxRelay.` so texts match Req2 AC1, AC2 exactly.
- Runs per outbox, so one dead-letter destination shared by several outboxes is checked against each (Req2 AC8). One message per outbox.
- Startup-only. Allocation irrelevant. No network I/O (Req2 AC9).
- Main `Routes` empty: `CheckRoutes` refuses it already; coverage then reports nothing extra (empty `missing`).

### C3. `DeliveryTerm` routed dead letter

- **File:** `src/Pernix.OutboxRelay.Core/Delivery/DeliveryTerm.cs`
- **New field:** `private IReadOnlySet<string>? deadLetterRoutes;` set in `RunAsync` next to `deadLetterBound = deadLetterDestination?.SendBound;`: `deadLetterRoutes = deadLetterDestination?.Routes;`. Read once per term, as `routes` is.
- **`SendDeadLetter(row, info)`**, at top, before `row.State = RowState.DeadLettering`:

```csharp
// Unmapped only through config drift since the startup coverage check (Req3). No send: the row stays dead-letter pending.
if (deadLetterRoutes is not null && !RouteAcceptance.Accepts(deadLetterRoutes, message.Route))
{
    row.DeadLetter = info;
    RetryDeadLetter(row, FailurePolicy.UnmappedDeadLetterError(message.Route));
    return;
}
```

- **`FailurePolicy`** gains `internal const string UnmappedDeadLetterPrefix = "dead-letter route not mapped: ";` and `internal static string UnmappedDeadLetterError(string? route) => UnmappedDeadLetterPrefix + HoldRoute(route);`. Error text only. Never written to `last_error`: `OnDeadLetterFailed` writes `Escape(reason)` from `row.DeadLetter.Reason` (Req3 AC3).
- **Behavior per Req3 AC2:** `RetryDeadLetter` logs 119 (`DeadLetterFailed`, error = unmapped text) and 122, settles `Outcome.Fail`. No `SendAsync`, no `inFlight`, no deadline, no `deadLetterValidation` start, no metric (no send happened, same as `Hold`), no pause.
- **Ordering (Req3 AC4, Req4 AC1):** `Settle` with `Outcome.Fail` calls `ordering.Fail`, so `PerKey`/`Strict` hold the scope and evict queued rows exactly as for any dead-letter failure. A mapped routed dead letter takes the existing `RowState.DeadLettering` path: the scope's one unconfirmed send.
- **Block (Req4 AC2):** mapped path unchanged, `HandleDeadLetter` -> `AfterDeadLetter` -> `Block`. Unmapped never reaches `Block` (row stays pending, as with a failed single-address dead letter).
- **Reentrancy:** `SendDeadLetter` is called from `ApplyDecision` inside `Dispatch` (pending read) or after a main fault in `Apply`. Settling inline there is the same shape as `Hold` in `Dispatch`, already safe for the `sendable` loop (row state guard `RowState.Queued`).
- **Stop (Req4 AC3):** `ApplyDecision` defers dead letters by stop before `SendDeadLetter`, so stop path is unchanged. One dead-letter destination disposed as today.
- **Fix-and-restart (Req3 AC5):** row has `retry_count > Max`, `last_error` = original reason, so `IsDeadLetterPending` is true on next read and the new term resolves it with the fixed map.

### C4. Kafka address resolution and validation

- **File:** `src/Pernix.OutboxRelay.Destination.Kafka/KafkaAddressMap.cs`

```csharp
// Null: the send breaks the IDestination contract. Allocates nothing. Same rule for main and dead letter on a Routes map.
public KafkaAddress? Resolve(OutgoingMessage message) =>
    ByRoute is null
        ? (message.DeadLetter is not null || message.Route is null ? Single : null)
        : (message.Route is { } route && ByRoute.TryGetValue(route, out var a) ? a : null);
```

- **File:** `src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestination.cs`
  - `ValidateAsync` compaction check (line 83-88) becomes a loop over `addresses.Distinct` when `deadLetterOf.Count > 0`. Each compacted topic -> `TopicFailureText(topic, $"is compacted and cannot hold dead letters of outbox '{...}'")`. Texts joined with `; ` in `Distinct` order, thrown as one `DestinationValidationException` (same rule as describe failures, Req2 AC7). `Topic` destination: `Distinct` = `[Single]`, text identical to today (G2).
  - `ContractViolation`: drop the `dead letter on a Routes destination` branch. Remaining text (`route '<r>' is not accepted by this destination`) covers any unresolved row.
  - `Produce` already prefixes faults with `route '<r>' topic '<t>': ` when `ByRoute` is set. Routed dead-letter faults get that prefix in 119 error text. Route is a config key here (resolved), so no row data beyond what main faults already show.
  - Comment at line 84 rewritten: "Every mapped topic of a dead-letter destination applies."
- Producer, forced mode settings, slot pool, size check: unchanged. One producer per outbox and destination (Req1 AC4).

### C5. Http address resolution

- **File:** `src/Pernix.OutboxRelay.Destination.Http/HttpEndpointMap.cs` `Resolve`: same edit as C4 (drop `message.DeadLetter is null &&` in the `ByRoute` branch).
- **File:** `src/Pernix.OutboxRelay.Destination.Http/HttpDestination.cs` `ContractViolation`: drop the dead-letter branch.
- Route-level `Url`, `Method`, `Headers`, `ContentType` live on the compiled `HttpEndpoint`, so they apply to dead letters with no further change (Req1 AC5). `{route}` placeholder already folds per route entry at compile.
- `HttpDeadLetterHeaders.Apply` unchanged.

### C6. Factory comments

- `KafkaDestinationFactory.cs`, `HttpDestinationFactory.cs`: any comment stating a dead-letter destination has one address is rewritten (Req8 AC5). No logic change: both already resolve `Routes` for dead-letter destinations.

### C7. Allocation guard and harness

- **Harness:** `TermScenario` gains dest `dlq-routes`: main = `PermanentFaultDestination` declaring `Routes {bench}`, rows with route `bench`, dead letter = `KafkaMock.CreateDeadLetterRoutes(mode)` built with `KafkaAddressMap.ForRoutes({ "bench": "bench-dlq" })`, `Config` preset non-compacted. Unit `dlq-msg`, same `n`/`warm` as `dlq`. `KafkaOnlyScenario` gains verb `kafka-dlq-routes` (Req6 AC4 example name): same cells as `kafka-dlq` on the routed mock. `PermanentFaultDestination` and `Workload` gain an optional route parameter; default stays NULL so existing cells are byte-identical.
- **Guard:** `AllocationGuardTests` adds `term <Mode> dlq-routes b500 h1` cells for `None`, `PerKey`, `Strict`. `AllocationCeilings` gains three rows from 5 measured runs (median + margin rule as existing rows). Acceptance: each routed ceiling's median <= the matching `term <Mode> dlq b500 h1` limit (Req6 AC2). Existing `dlq` and `kafka` rows unchanged (Req6 AC1, AC3).
- Expected cost: routed dead letter adds one `FrozenSet.Contains` in Core and one `FrozenDictionary.TryGetValue` in the transport, zero allocation. Main sends already pay the same pair.

## Data Models

No new types. Changed or new members:

```
FailurePolicy (internal)
- const string UnmappedDeadLetterPrefix = "dead-letter route not mapped: "
- static string UnmappedDeadLetterError(string? route)

DeliveryTerm (internal)
- IReadOnlySet<string>? deadLetterRoutes   // read once per term

RelayStartupValidator (public type, private members only)
- CheckTermDestinationsAsync(...)          // replaces CheckTermDestinationAsync
- CheckRoutes(outbox, destination, routes, failures)   // deadLetter param removed
- CheckDeadLetterCoverage(...)             // new
```

Config shape (no new keys). Example:

```json
"Destinations": [
  { "Name": "risk", "Transport": "Kafka",
    "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts", "audit": "risk.audit" } } },
  { "Name": "risk-dlq", "Transport": "Kafka",
    "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts.dlq", "audit": "risk.audit.dlq" } } }
],
"Outboxes": [ { "Name": "risk", "Destination": "risk", "DeadLetter": { "Destination": "risk-dlq" } } ]
```

## Error Handling

### Error Scenarios

1. **E1. Dead-letter `Routes` misses a main key.**
   - **Handling:** bounds and routes stage, C2. One message per outbox, missing keys ordinal.
   - **User Impact:** `StartupFailed`, exit 1: `OutboxRelay.Outboxes[risk].DeadLetter.Destination: destination 'risk-dlq' has no dead-letter route for 'audit' of destination 'risk'`.
2. **E2. Single-address main + dead-letter `Routes`.**
   - **Handling:** C2.
   - **User Impact:** `... destination '<dl>' declares Routes but destination '<main>' has one address; name a separate single-address dead-letter destination`.
3. **E3. Mapped DLQ topic compacted.**
   - **Handling:** destination stage, C4. Every compacted topic named, `; `-joined.
   - **User Impact:** existing text per topic.
4. **E4. Mapped DLQ topic missing / not describable.**
   - **Handling:** existing describe failures, unchanged.
5. **E5. Unmapped dead letter at runtime (config drift).**
   - **Handling:** C3. No send. Row dead-letter pending, backoff from `Retry`.
   - **User Impact:** 119 warning `... failed at retry count N: dead-letter route not mapped: <route>`, then 122. Scope held under `PerKey`/`Strict`. Fix config, restart, row dead-letters on next due read.
6. **E6. Routed dead-letter send fails (transport).**
   - **Handling:** existing `HandleDeadLetter` -> `RetryDeadLetter`.
   - **User Impact:** 119 with Kafka `route '<r>' topic '<t>': <code>: <reason>` or Http fault text.
7. **E7. Rollback to a pre-spec build with dead-letter `Routes`.**
   - **Handling:** old build refuses at startup with the old message (Req7 AC3).
   - **User Impact:** docs say: point `DeadLetter.Destination` at a single-address destination before rollback. Pending rows stay pending.

## Testing Strategy

### Unit Testing

- **`tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayStartupValidatorTests.cs`**
  - Replace old refusal test with acceptance of covering dead-letter `Routes` (Req1 AC1).
  - Req2 AC1: main `{a,b,c}`, dead letter `{b}` -> one message, `'a', 'c'` ordinal. Two outboxes sharing one dead-letter destination -> one message each (Req2 AC8).
  - Req2 AC2 exact text.
  - Req2 AC5 four examples.
  - Req2 AC6: empty dead-letter `Routes`, bad key -> existing texts.
  - Req2 AC7 two dead-letter keys to one topic accepted (Req1 AC7).
- **`tests/Pernix.OutboxRelay.Unit.Tests/Kafka/KafkaAddressMapTests.cs`**: dead letter on `ForRoutes` resolves mapped key, null for unmapped and NULL route. `ForTopic` dead letter unchanged.
- **`tests/Pernix.OutboxRelay.Unit.Tests/Kafka/KafkaDestinationTests.cs`**: routed dead letter produced to mapped topic, dead-letter headers present, size limit from resolved topic; compaction refusal for one and for two mapped topics (`; ` join); `Topic` destination compaction text unchanged; `ContractViolation` text for unmapped.
- **`tests/Pernix.OutboxRelay.Unit.Tests/Http/HttpEndpointMapTests.cs`, `HttpDestinationSendTests.cs`**: routed dead letter uses route-level `Url`, `Method`, `Headers`, `ContentType`, per-outbox variant; dead-letter headers applied.
- **`tests/Pernix.OutboxRelay.Unit.Tests/Delivery/DeliveryTermRoutingTests.cs`** (new cases, `FakeDestination` with `Routes`):
  - Mapped routed dead letter: one `SendAsync` to dead-letter destination, row removed, `outbox.dead_lettered` tags `outbox`, `destination` only.
  - Req3 AC7: NULL route and route `x` on dead-letter `Routes`: zero `SendAsync`, `Outcome.Fail` with `last_error` = original reason (not starting `route not mapped: `), `retry_count`/delay per `OnDeadLetterFailed`, 119 error `dead-letter route not mapped: (none)` / `...: x`, 122 logged, no pause, no metric. Run for `None`, `PerKey`, `Strict`, and `Block`.
  - `PerKey`/`Strict`: same-key row behind an unmapped dead letter is not sent in the term.
  - Long route truncated as `MessageHeld`.
- **`tests/Pernix.OutboxRelay.Unit.Tests/Delivery/FailurePolicyTests.cs`**: `UnmappedDeadLetterError` for null, short, 63+ chars, surrogate cut.
- **Allocation:** C7 cells.

### Integration Testing

- **`tests/Pernix.OutboxRelay.Integration.Tests/Kafka/KafkaDestinationIntegrationTests.cs`** (or a new `KafkaRoutedDeadLetterTests.cs` beside it): main `Routes {a,b}` to a failing setup (e.g. oversize record or permanent fault), dead-letter `Routes {a: a.dlq, b: b.dlq}`. Assert each row lands in its DLQ topic with key, payload, original headers and all seven dead-letter headers, `x-original-route` per row (Req8 AC2).
- Startup integration (`tests/Pernix.OutboxRelay.Integration.Tests/Startup`): one E1 config logs `StartupFailed` with exact text.

### End-to-End Testing

- None beyond integration. Harness `kafka-dlq-routes` run recorded in the ceilings commit.

## Docs and ADR

- **`docs/configuration.md`**: `DeadLetter.Destination` row (may declare `Routes`, coverage rule, superset allowed, no fallback); Http `{route}` placeholder note (applies to dead letters on a routed dead-letter destination); Startup validation stage text; Refused list: remove old text, add E1, E2; compaction bullet "every mapped topic"; one example (Data Models above); note that outboxes with and without routes cannot share one dead-letter destination, with the two-destination setup.
- **`docs/delivery.md`** § Dead letters: routed addressing, unmapped -> pending with 119 text; same sharing note and two-destination setup; § Rolling back: Req7 AC3 note.
- **`docs/adr/0019-per-route-dead-letter-destinations.md`**: supersedes ADR 0009 D8 (O36) only. Records O1 over O2-O7, O1a withdrawn (gate rev 2: D7 change beyond goal), no fallback (Q1), superset (Q2), single-address main refusal (O6), held dead letter on drift (answers O37's objection: startup coverage keeps it to drift, row stays pending, nothing lost).
- **`docs/adr/0009-explicit-per-row-routing.md`**: add `Superseded in part by` line for D8 -> ADR 0019. D7 and Accepted text untouched. `docs/adr/README.md` index row.
- **`BENCHMARKS.md`, `docs/development.md`**: `kafka-dlq-routes` verb and `dlq-routes` dest.

## Compatibility

- G2: every `94b0c09`-valid config has a single-address dead-letter destination, so `deadLetterRoutes` is null, `SendDeadLetter` skips the new branch, `Resolve` takes the unchanged `ByRoute is null` branch, compaction loop sees `[Single]`. Texts, headers, logs, metrics identical.
- No public member removed or renamed. `IDestination` unchanged except comments.

## Open questions

None. Design follows rev 2 requirements. Two choices made within them, flag on review if disagreed:

1. [x] Unmapped dead letter records no fault metric (no send, matches `Hold`). Req3 AC2 lists only "no `outbox.dead_lettered`".
2. [x] Routed Kafka dead-letter fault text carries existing `route '<r>' topic '<t>': ` prefix (existing `Produce` behavior for `Routes` maps).

## Links

- ADRs: 0005 (allocation guard), 0009 (D7 kept, D8 superseded in part), new 0019.
- Related specs: none.
- Architecture docs: `docs/configuration.md`, `docs/delivery.md`.
