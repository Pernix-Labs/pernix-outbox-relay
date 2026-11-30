---
status: approved
createdAt: 2026-11-30T09:58:00Z
updatedAt: 2026-11-30T12:30:42Z
approvedAt: 2026-11-30T09:55:36Z
completedAt: 2026-11-30T12:30:42Z
---

# Tasks: Kafka authentication (SASL_SSL, OAUTHBEARER, pluggable token providers)

**Spec ID:** 2026-11-30-kafka-oauthbearer-auth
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
- Names, keys, failure texts, event ids: design.md C1-C10 and "Data Models". Requirement refs (ReqN ACm) point to requirements.md.
- Kafka dir `src/Pernix.OutboxRelay.Destination.Kafka/` (below `Kafka/`). Core dir `src/Pernix.OutboxRelay.Core/` (below `Core/`). Google dir `src/Pernix.OutboxRelay.Credentials.Google/` (below `Google/`).
- Send hot path (`KafkaRawProducer.Produce`, report crossing, `KafkaDestination.SendAsync`) is not changed (ADR 0005, `docs/adr/0005-allocation-conscious-hot-path.md`). `AllocationCeilings` values are not changed.
- No password, token, access token, credential value, `Producer` value or `CaFile` content in any log, fault, validation message or exception text the relay logs (Req7).
- Unit test command: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` (narrow with `--filter-namespace`). Integration: `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests` (Docker needed).
- Build gate is the repo's: `TreatWarningsAsErrors`, `NuGetAuditMode=all`, `NuGetAuditLevel=high` (`Directory.Build.props`). That NuGet audit is the CI vulnerability gate.
- Commit only your own task's files: stage explicit paths and `git commit -- <paths>`.

## Core

- [ ] 1 Core token provider contract, `TokenProviders` section, shared cache
  - Files: src/Pernix.OutboxRelay.Core/Abstractions/AccessToken.cs, src/Pernix.OutboxRelay.Core/Abstractions/ITokenProvider.cs, src/Pernix.OutboxRelay.Core/Abstractions/ITokenProviderFactory.cs, src/Pernix.OutboxRelay.Core/Configuration/TokenProviderSection.cs, src/Pernix.OutboxRelay.Core/Configuration/CachedTokenProvider.cs, src/Pernix.OutboxRelay.Core/Configuration/TokenFailure.cs, src/Pernix.OutboxRelay.Core/Configuration/TokenProviderServiceCollectionExtensions.cs, src/Pernix.OutboxRelay.Core/OutboxRelayCoreServiceCollectionExtensions.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/TokenProviderSectionTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/CachedTokenProviderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/TokenFailureTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green
  - Purpose: Req3. Design C1, C2, C3.
  - Public `AccessToken` record struct (`Value`, `ExpiresAt`, `Principal`, `ToString()` returns `"AccessToken"`), `ITokenProvider`, `ITokenProviderFactory` exactly as design C1. Namespace `Pernix.OutboxRelay.Core.Abstractions`. No Kafka or cloud type.
  - `TokenProviderSection` (public sealed, `IRelaySectionValidator`, `IAsyncDisposable`): binding and failure texts as design C2 (entry keys `Kind` + `<Kind>` block, `Kind: required`, `token provider kind '<kind>' is not registered`, `unknown setting '<key>'`, duplicate kind throws `InvalidOperationException`). `Contains(name)`, `Get(name)` returns one `CachedTokenProvider` per name, created lazily. Unused entries are never created (Req3 AC7). Names `OrdinalIgnoreCase`.
  - `CachedTokenProvider` (internal): design C3 rules. Fresh = `ExpiresAt - now > min(5 min, lifetime/2)`. Fresh path returns a completed `ValueTask` with no lock and no allocation. Single-flight via `SemaphoreSlim(1,1)`. Failure is not cached. Expired-on-arrival is a failure. Waiter cancel does not cancel the shared fetch. Uses `TimeProvider`.
  - `TokenFailure.Describe(Exception)` (public static): exception type name + `SocketError` / `HttpRequestError` / HTTP status only, never `Message`. Logic as `OAuth2TokenCache.Describe` in `src/Pernix.OutboxRelay.Destination.Http/OAuth2TokenCache.cs` (copy, do not touch Http, NG8).
  - `AddTokenProviders(this IServiceCollection)`: idempotent (`TryAddSingleton` section + `TryAddEnumerable` validator). `AddOutboxRelayCore()` calls it.
  - Tests: every C2 failure text with exact path, unused entry never created, same instance per name, kind block case-insensitive. Cache: `FakeTimeProvider` margin math (1 h token and 15 s token), 50 concurrent callers → 1 fetch, failure retried on next call, waiter cancel isolation, fresh path zero allocation (`GC.GetAllocatedBytesForCurrentThread` delta 0). `Describe` drops message text.

## Kafka

- [ ] 2 Kafka `Security` block, `KafkaCredentials`, validation, security plan
  - Deps: 1
  - Files: src/Pernix.OutboxRelay.Destination.Kafka/KafkaClusterOptions.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaSecurityOptions.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaCredential.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaCredentialSection.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaSecurityValidator.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaSecurityPlan.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaClusterSection.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaClientSettings.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestinationFactory.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestinationServiceCollectionExtensions.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/Security/KafkaSecurityValidatorTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/Security/KafkaSecurityPlanTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/Security/KafkaCredentialSectionTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green with existing Kafka, Readme and Runbook example tests unchanged
  - Purpose: Req1, Req2 AC1-AC4, Req4 AC1-AC3, Req5. Design C4.
  - Model types, enums `KafkaSecurityProtocol` and `KafkaSaslMechanism`, and `KafkaCredential` exactly as design C4. Bound strictly via `RelayOptionsBinder.BindSection<T>`. No binder change.
  - `KafkaCredentialSection` (`OutboxRelay:KafkaCredentials`): copy of `src/Pernix.OutboxRelay.Destination.Http/HttpCredentialSection.cs` shape. `IRelaySectionValidator`.
  - `KafkaSecurityValidator`: every rule and failure text in design C4 table. Owned-key list exactly as design C4 (including `sasl.mechanisms` alias and the `sasl.oauthbearer.` prefix). Refused only when `Security` is present. `CaFile` check = `File.OpenRead` + dispose, contents not parsed.
  - `KafkaSecurityPlan` + `KafkaOAuthBearer(Cluster, ProviderName, Provider)`: mapping table in design C4 (`ssl.ca.location=probe` when TLS and no `CaFile`). Built once per cluster in `KafkaClusterSection` after validation passes. `Provider` from `TokenProviderSection.Get` (lazy, no I/O).
  - `KafkaClusterSection` gains the sections it needs. Keep the existing `KafkaClusterSection(RelayConfiguration)` constructor working (it builds an empty `KafkaCredentialSection`/`TokenProviderSection` view from the same config, no kinds), so existing tests and the Readme/Runbook example tests compile unchanged.
  - `KafkaClientSettings.Build`: order Producer entries → `bootstrap.servers` → plan keys (producer and admin) → forced set. Exposes `OAuthBearer` (`KafkaOAuthBearer?`). Keep the existing `Build(KafkaClusterOptions, OrderingMode)` signature (plan read from the cluster's resolved plan, or none).
  - `KafkaDestinationFactory`: `ResolvedDestination` carries the plan. No producer or refresh wiring here (task 3).
  - `AddKafkaDestination`: registers `KafkaCredentialSection` (+ validator) and calls `AddTokenProviders()`.
  - Tests: one per C4 table row with exact path and no sentinel value. Owned keys refused only with `Security`. `ssl.certificate.location` passes through. Mapping for every protocol × mechanism, CA probe vs file. Forced keys still win. Admin config carries the same security keys. `Security` absent → client config byte-identical to today (Req1 AC1).

- [ ] 3 OAUTHBEARER refresher on raw producer and admin client
  - Deps: 2
  - Files: src/Pernix.OutboxRelay.Destination.Kafka/KafkaOAuthBearerRefresher.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestinationFactory.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaRawProducer.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaDestination.cs, src/Pernix.OutboxRelay.Destination.Kafka/KafkaLog.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/Security/KafkaOAuthBearerRefresherTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Kafka/Security/KafkaOAuthBearerDeadLetterTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green including `AllocationGuardTests` with `AllocationCeilings` unchanged, the allocation guard run on an idle machine (no concurrent integration tests or Docker work); `git diff --stat` shows no change to `KafkaRawProducer.Produce` body
  - Purpose: Req4 AC4-AC10, Req7 AC1-AC2. Design C5.
  - `KafkaOAuthBearerRefresher` with `ISink`, `NanovSink` (`Nanov.Kafka.ClientExtensions.OAuthBearerSetToken/OAuthBearerSetTokenFailure`) and `ConfluentSink` (`Confluent.Kafka.ClientExtensions...`). Algorithm steps 1-7 of design C5: inline set when the `ValueTask` is already complete, otherwise complete on the thread pool. Set/fail under `gate` lock, skipped once detached. `principal = token.Principal ?? ProviderName`. Extensions `null`. A native set that throws = failure. Failure reason `token provider '<name>': <TokenFailure.Describe>`. Never throws into librdkafka.
  - `KafkaLog` event 205 Warning `KafkaTokenRefreshFailed` with the design C5 message.
  - Producer: `BuildProducer` overload taking `KafkaOAuthBearer?` sets `SetOAuthBearerTokenRefreshHandler` on `Nk.RawProducerBuilder`. `KafkaRawProducer` owns the refresher and its `Dispose()` = refresher first, then raw. Keep the existing producer-factory delegate shape and the existing 4-arg `BuildProducer`: `KafkaDestinationFactory.Create` closes over the destination's `KafkaOAuthBearer` when the default factory is in use. Existing tests, benchmarks (`benchmarks/Pernix.OutboxRelay.Benchmarks/Infrastructure/KafkaMock.cs`) and integration tests compile unchanged (refinement of design C5 "delegate gains parameter", same behavior).
  - Admin: `KafkaDestination.DescribeAsync` sets the same handler on `AdminClientBuilder` when `settings.OAuthBearer` is set. `finally` = refresher `Dispose()` then `DisposeClientAsync(admin)`.
  - Tests (fake sink, fake `ITokenProvider`): inline set, async set, failure → `Fail` + 205 with `Describe` text only (sentinel exception message absent), principal fallback, native set throw → failure, no sink call after `Dispose` while a fetch is pending, callback never blocks (pending provider: `Refresh` returns before completion).
  - Dead-letter producer (Req1 AC9, Req4 AC4): a dead-letter destination is a Kafka destination built through the same `KafkaDestinationFactory.Create` → `KafkaClientSettings.Build` → `BuildProducer` path. So a dead-letter producer on an OAUTHBEARER cluster gets the same refresh handler and shares the cluster's `CachedTokenProvider`. No separate wiring. `KafkaOAuthBearerDeadLetterTests`: with an OAuthBearer cluster and an outbox whose `DeadLetter.Destination` is a Kafka destination on it, the producer built for the dead-letter destination has the refresher attached (the factory passes the cluster's `KafkaOAuthBearer` to `BuildProducer`, asserted through the test seam), and its provider is the same instance as the main destination's.

## Google

- [ ] 4 `Pernix.OutboxRelay.Credentials.Google` package
  - Deps: 1
  - Isolation: worktree
  - Files: src/Pernix.OutboxRelay.Credentials.Google/Pernix.OutboxRelay.Credentials.Google.csproj, src/Pernix.OutboxRelay.Credentials.Google/AssemblyInfo.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCredentialsServiceCollectionExtensions.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleManagedKafkaOptions.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleManagedKafkaTokenProviderFactory.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleManagedKafkaTokenProvider.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleManagedKafkaToken.cs, src/Pernix.OutboxRelay.Credentials.Google/IGoogleAccessTokenSource.cs, src/Pernix.OutboxRelay.Credentials.Google/ApplicationDefaultAccessTokenSource.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleLog.cs, Directory.Packages.props, OutboxRelay.slnx, tests/Pernix.OutboxRelay.Unit.Tests/Pernix.OutboxRelay.Unit.Tests.csproj, tests/Pernix.OutboxRelay.Unit.Tests/PackageGraphTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleManagedKafkaTokenTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleManagedKafkaTokenProviderFactoryTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleManagedKafkaTokenProviderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/ApplicationDefaultAccessTokenSourceTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean (NuGet audit included); `dotnet list src/Pernix.OutboxRelay.Credentials.Google package --vulnerable --include-transitive` reports none; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green; `dotnet pack OutboxRelay.slnx -o <tmp>` yields `Pernix.OutboxRelay.Credentials.Google.*.nupkg` whose nuspec lists Core and `Google.Apis.Auth` only
  - Purpose: Req6 (except AC8), Req7 AC2. Design C6.
  - csproj: imports `..\RelayPackage.props`, `RootNamespace`/assembly/`PackageId` `Pernix.OutboxRelay.Credentials.Google`, `PackageTags` `$(PackageTags);google;gcp`, references Core and `Google.Apis.Auth`. No AspNetCore framework reference. `InternalsVisibleTo` the unit test project (AssemblyInfo.cs, same as Kafka).
  - **Gate condition 1:** `Google.Apis.Auth` pinned in `Directory.Packages.props` (exact version, a release at least 2 weeks old). If NuGet audit flags a transitive (`Newtonsoft.Json`, `Google.Apis.Core`), pin a fixed version centrally (transitive pin, as done for SSH.NET) rather than suppress. `PackageGraphTests` gains: `Credentials_google_depends_on_core_and_google_apis_auth_only` (deps.json, lockstep version), and `Google_dependencies_stay_in_credentials_google`: the dependency closures of `Pernix.OutboxRelay.Core`, `Destination.Kafka`, `Destination.Http`, `Outbox.PostgreSql` and `Hosting` contain no `Google.Apis*` and no `Newtonsoft.Json`.
  - Registration: `AddGoogleCredentials()` on `IServiceCollection` and `TBuilder : IHostApplicationBuilder`. Calls `AddTokenProviders()`, `TryAddEnumerable` the factory. Repeat calls add nothing.
  - Factory `Kind = "GoogleManagedKafka"`. Options `Principal`, `Scopes` (strict bind, scopes absolute https URIs, principal non-empty when set). Default scope `https://www.googleapis.com/auth/cloud-platform`.
  - `ApplicationDefaultAccessTokenSource`: design C6 (lazy ADC, `CreateScoped`, expiry from the underlying credential's `Token`, fallback `now + 5 min`, account email from service account / impersonated / metadata server `.../service-accounts/default/email` with `Metadata-Flavor: Google`, host honoring `GCE_METADATA_HOST`). If the pinned library ignores `GCE_METADATA_HOST` for ADC, add an internal credential-factory seam for tests (design R3).
  - `GoogleManagedKafkaTokenProvider`: principal precedence and the missing-principal error text from design C6.
  - `GoogleManagedKafkaToken.Encode`: header, claims order and integer seconds per design C6, base64url without padding, `Utf8JsonWriter`.
  - `GoogleLog` event 400 Information, once per provider on first success, credential type + principal only.
  - **Gate condition 2 (R1):** `GoogleManagedKafkaTokenTests` carries a fixed-input vector (fixed `exp`, `iat`, `sub`, access token `fake-access-token-for-vector`, never a `ya29.` prefix). The test asserts the exact token string and a decode round trip (header `typ`/`alg`, claims `exp`/`iat`/`iss`=`Google`/`scope`=`kafka`/`sub`, third part = access token). A comment above the vector cites `https://cloud.google.com/managed-service-for-apache-kafka/docs/quickstart-python` (`token_provider.py`) and `https://cloud.google.com/managed-service-for-apache-kafka/docs/authentication-kafka`.
  - Other tests: factory validation paths, provider over fake `IGoogleAccessTokenSource`, ADC source against an in-process fake metadata server (token, expiry, email). No GCP access.

- [ ] 5 Image: register Google package, CA bundle check
  - Deps: 4
  - Files: src/Pernix.OutboxRelay.Host/Program.cs, src/Pernix.OutboxRelay.Host/Pernix.OutboxRelay.Host.csproj, Dockerfile
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet list src/Pernix.OutboxRelay.Host package --vulnerable --include-transitive` reports none; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green; `docker build .` succeeds; `docker build --build-arg BASE_IMAGE=busybox .` fails at the CA check step
  - Purpose: Req6 AC8, Req2 AC5. Design C7. Gate conditions 1 and 3.
  - `Program.cs`: `builder.AddOutboxRelay().AddPostgreSqlOutbox().AddKafkaDestination().AddHttpDestination().AddGoogleCredentials();`. Host csproj references the Google project.
  - Dockerfile: `COPY` of the Google csproj in the restore layer.
  - **C7 decision: Dockerfile check, not a CI image step.** CI is the pinned reusable `Pernix-Labs/pernix-ci` workflow (`.github/workflows/ci.yml`), so the repo has no image step of its own. The check needs no shell in the final image (works for chiseled `BASE_IMAGE`): add stage `FROM ${BASE_IMAGE} AS runtime-base`, and in the `build` stage `COPY --from=runtime-base /etc/ssl/certs/ca-certificates.crt /tmp/runtime-ca-check.crt` + `RUN test -s /tmp/runtime-ca-check.crt` with a comment: "librdkafka ssl.ca.location=probe needs the system CA bundle (spec 2026-11-30-kafka-oauthbearer-auth Req2 AC5)". The build fails when the bundle is missing or empty. Final stage unchanged otherwise.

## Integration tests

- [ ] 6 Secure Kafka integration tests (OAUTHBEARER refresh, PLAIN, SSL, TLS negative, log secrecy)
  - Deps: 3
  - Isolation: worktree
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/SecureKafkaFixture.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/TestCertificates.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/TestUnsecuredJwtTokenProvider.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/KafkaOAuthBearerTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/KafkaSaslPlainTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/KafkaTlsTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/KafkaSecurityLogSecrecyTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/KafkaOAuthBearerDeadLetterTests.cs
  - Verify: run alone, with no other integration tests or Docker-heavy work running at the same time; `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests --filter-namespace "Pernix.OutboxRelay.Integration.Tests.Kafka.Security"` green 3 runs in a row; full integration suite green once
  - Purpose: Req8 AC1-AC7, Req7 AC4, Req4 AC8-AC9. Design "Integration Testing".
  - `SecureKafkaFixture`: own container `apache/kafka:4.3.1`, startup-script pattern of `tests/Pernix.OutboxRelay.Integration.Tests/Kafka/KafkaFixture.cs`. Listeners `OAUTH` (SASL_SSL OAUTHBEARER, broker default unsecured-JWT validator, `connections.max.reauth.ms=10000` on that listener), `PLAIN` (SASL_SSL PLAIN, user `relay`, random per-run password), `TLS` (SSL), `INTERNAL` (PLAINTEXT, fixture admin only), `CONTROLLER`. PEM keystore (`ssl.keystore.type=PEM`).
  - `TestCertificates`: per-run CA + broker cert (`CertificateRequest`, SAN `localhost`, container hostname and IP), plus one unrelated CA. Written to a temp dir, deleted on dispose.
  - `TestUnsecuredJwtTokenProvider`: an `ITokenProviderFactory` kind `TestUnsecuredJwt` registered by the test host (proves pluggability, Req8 AC2). Issues `{"alg":"none"}.{"sub":"relay","iat":..,"exp":..}.` with configurable lifetime, counts fetches, can be switched to throw. Fake token values carry a per-run random marker for the secrecy assertion.
  - Tests: (1) OAUTHBEARER delivery with `CaFile`, startup topic describe passes. (2) Refresh: 15 s tokens, ≥ 45 s continuous delivery, ≥ 2 fetches, all rows delivered, no `DestinationFault`. (3) Provider throws → `None` destination faults and event 205 logged, recovery after switch back without restart. (4) `CaFile` = unrelated CA → startup fails at the probe. (5) PLAIN via `KafkaCredentials`. (6) `Ssl` only. (7) Captured logs of 1-3, 5 and 8 contain no token marker and no PLAIN password. (8) Dead-letter over OAUTHBEARER (`KafkaOAuthBearerDeadLetterTests`): an outbox on the `OAUTH` listener with `DeadLetter.Destination` = a Kafka destination on the same `OAUTH` cluster. A poison row (or one that exhausts retries) is dead-lettered and arrives on the dead-letter topic with the dead-letter headers.

## Docs

- [ ] 7 Docs: Security, TokenProviders, KafkaCredentials, Cloud Run + Managed Kafka example
  - Deps: 3, 5
  - Files: docs/configuration.md, docs/runbook.md, docs/embedding.md, README.md, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/CloudRunManagedKafkaExampleTests.cs
  - Verify: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green including `CloudRunManagedKafkaExampleTests`, `ReadmeConfigExampleTests`, `RunbookExampleTests`
  - Purpose: Req9 AC1-AC3, Req7 AC3. Design C8, C10. Gate ruling Q3 and gate condition 3.
  - `docs/configuration.md` Kafka: replace "v1 supports `PLAINTEXT` only..." with a Security subsection (keys, owned-key list, mapping table, refresh and failure behavior, event 205). Add KafkaCredentials and TokenProviders sections (`Kind` + `<Kind>` block, `GoogleManagedKafka` settings `Principal`/`Scopes`, required role `roles/managedkafka.client`). Restate that librdkafka `debug` output is the domain's. Add events 205 and 400 wherever events are listed.
  - `docs/runbook.md`: new section "Cloud Run + GCP Managed Kafka" with the `gcloud run deploy` command and `relay.env.yaml` block from design C10, completed with the remaining outbox keys from runbook 2b so it is copy-paste complete. State when to set `Security.Tls.CaFile`: not for Managed Kafka (public CA, image system bundle via `ssl.ca.location=probe`). Set it for a private/self-signed broker CA, or as fallback `/etc/ssl/certs/ca-certificates.crt` if `probe` fails to find the bundle (design R2). Include a troubleshooting table: 205 + `InvalidOperationException` (no ADC / principal unknown → set `Principal`), 202 authentication errors (missing role / wrong format), `describe timed out` at start.
  - `docs/embedding.md`: `AddGoogleCredentials()`, writing a custom `ITokenProviderFactory`.
  - `README.md`: package list and `dotnet add package` line for `Pernix.OutboxRelay.Credentials.Google`.
  - `CloudRunManagedKafkaExampleTests`: extracts the `relay.env.yaml` block from `docs/runbook.md`, loads it as env-style config (`__` → `:`), and validates with Core + Kafka + Google registered (same approach as `RunbookExampleTests`): no failures, cluster plan = `SaslSsl`/`OAuthBearer`/provider `Gcp` of kind `GoogleManagedKafka`, `ssl.ca.location=probe`. No network.

## Closeout

- [ ] 8 ADR 0017 and architecture doc
  - Deps: 6, 7
  - Files: docs/adr/0017-kafka-security-block-and-core-token-providers.md, docs/adr/README.md, docs/architecture/outbox-relay-host.md
  - Verify: none
  - Purpose: Req9 AC4. Design C9. Gate condition 4.
  - ADR 0017 from `docs/adr/_template.md`: requirements D1-D4 and design C2 (named section, `Kind` + `<Kind>` block), C3 (one cache per name), C5 (non-blocking refresh), C6 (`Google.Apis.Auth` over hand-rolled ADC), C7 (Dockerfile CA check). **Gate condition 4:** Consequences names the new third-party dependency `Google.Apis.Auth` and its transitive `Google.Apis.Core` and `Newtonsoft.Json`, confined to `Pernix.OutboxRelay.Credentials.Google` (enforced by `PackageGraphTests`), centrally pinned, NuGet audit gated, and pulled into the image.
  - `docs/adr/README.md` index row. `docs/architecture/outbox-relay-host.md`: token providers, Kafka security and the Google package in the component view.
