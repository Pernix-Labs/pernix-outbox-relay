---
status: approved
createdAt: 2026-11-30T15:02:38Z
updatedAt: 2026-11-30T17:16:45Z
approvedAt: 2026-11-30T15:04:53Z
completedAt: 2026-11-30T17:16:45Z
---

# Tasks: PostgreSQL token passwords for Cloud SQL IAM database authentication

**Spec ID:** 2026-11-30-cloudsql-iam-auth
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
- Names, keys, failure texts, event ids, file names: design.md C1-C10, "Data Models", "Error Handling" and R4. Requirement refs (ReqN ACm) point to requirements.md. Design wins on wording.
- Dirs: Core `src/Pernix.OutboxRelay.Core/`, PostgreSQL `src/Pernix.OutboxRelay.Outbox.PostgreSql/`, Google `src/Pernix.OutboxRelay.Credentials.Google/`.
- Hot path (`PostgreSqlOutboxSession` commands, `DeliveryTerm`, destinations) not changed (ADR 0005, `docs/adr/0005-allocation-conscious-hot-path.md`). `AllocationCeilings` values not changed.
- No token, password, connection string fragment, ADC material or `Root Certificate` content in any log, fault, validation message or exception text (Req7). Failure text from Npgsql only via `PostgreSqlErrors.Describe`, from providers only via `TokenFailure.Describe`.
- Without `Database.PasswordTokenProvider` observable behavior is as today (Req1 AC1, Req5 AC7).
- Unit tests: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` (narrow with `--filter-namespace`). Integration: `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests` (Docker needed).
- Build gate: `TreatWarningsAsErrors`, `NuGetAuditMode=all`, `NuGetAuditLevel=high` (`Directory.Build.props`). No new package references.
- Commit only your own task's files: stage explicit paths and `git commit -- <paths>`.

## Core

- [ ] 1 Core: `Database.PasswordTokenProvider` and `IOutboxStoreProvider.ValidateDatabase` hook
  - Files: src/Pernix.OutboxRelay.Core/Configuration/DestinationOptions.cs, src/Pernix.OutboxRelay.Core/Abstractions/IOutboxStoreProvider.cs, src/Pernix.OutboxRelay.Core/Configuration/RelayConfigurationValidator.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayConfigurationValidatorTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/RelayOptionsBinderTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green with every existing test unchanged except the two files above
  - Purpose: Req1 AC1, AC4. Design C1.
  - `DatabaseOptions` (in `DestinationOptions.cs`) gains `public string? PasswordTokenProvider { get; set; }`. Strict binding keeps refusing unknown sibling keys.
  - `IOutboxStoreProvider` gains default interface method `IReadOnlyList<string> ValidateDatabase(OutboxOptions outbox, string path, string? connectionString)`. Default: empty when `PasswordTokenProvider` null or whitespace, else `[$"{path}.PasswordTokenProvider: provider '{Name}' does not support PasswordTokenProvider"]`. Existing implementers (`FakeOutboxStore`-based providers, `StatsFaultingStoreProvider`) compile unchanged.
  - `RelayConfigurationValidator.DatabaseReferences`: when `Database.Provider` resolves to a registered provider, append `provider.ValidateDatabase(outbox, path, getConnectionString(connection))` where `path` = `Outboxes[<name>].Database` (same path form as existing failures). Pass null connection string when unset or empty.
  - Tests: binder accepts `PasswordTokenProvider`. Default hook: unset and whitespace → no failure; set on a provider without override → exact text above with `OutboxRelay.` prefix via the startup path. Hook receives resolved connection string.

## PostgreSQL

- [ ] 2 PostgreSQL config validation: reference, `Password` conflict, TLS floor, local hosts
  - Deps: 1
  - Files: src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlHosts.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlPasswordTokenValidator.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlOutboxStoreProvider.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlOutboxServiceCollectionExtensions.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlHostsTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlPasswordTokenValidatorTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlOutboxStoreProviderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Registration/ProviderRegistrationTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green
  - Purpose: Req1 AC2, AC3, AC5, Req5 AC1, AC2, AC4, AC6, AC7, Req9 AC7. Design C2, C3, C8 (ctor, `ValidateDatabase`, registration only).
  - `PostgreSqlHosts.AreLocal(string? hostList)` (internal static): exactly design C3 (split `,`, trim, `/` prefix local, port stripping incl. bracketed IPv6, `localhost` `OrdinalIgnoreCase`, `IPAddress.IsLoopback`, IPv4-mapped loopback remote, null/empty remote, any remote entry → remote). No DNS.
  - `PostgreSqlPasswordTokenValidator.Validate(path, tokenProvider, connectionString, TokenProviderSection, failures)` (internal static): rules 1-5 of design C2 in order, exact texts. Parse failure or null string → stop silently (existing paths report them). `Root Certificate` probe = `File.OpenRead` + dispose, no read of content.
  - `PostgreSqlOutboxStoreProvider`: keep public ctor `(RelayConfiguration)` (uses an empty `TokenProviderSection(configuration, [], TimeProvider.System)`, same as `KafkaClusterSection`), add public ctor `(RelayConfiguration, TokenProviderSection)`. Override `ValidateDatabase` → validator when `PasswordTokenProvider` set, else empty. Do not change `CreateStore` in this task.
  - `AddPostgreSqlOutbox(IServiceCollection)`: call `services.AddTokenProviders()`, register provider via factory resolving `RelayConfiguration` and `TokenProviderSection`, still `TryAddEnumerable` (idempotent).
  - Tests: `PostgreSqlHostsTests` = full case table of design Testing Strategy C3. Validator: one test per failure (missing provider name, `Password`, `Passfile`, `SSL Mode` `Disable`/`Allow`/`Prefer`/`Require`/unset on remote host, `Trust Server Certificate=true` remote, missing and unreadable `Root Certificate`), each asserting path and that a sentinel password value is absent. Local host (`/cloudsql/p:r:i`, `127.0.0.1`) with `SSL Mode=Disable` → no TLS failure. Token unset + weak TLS → no failure. Registration: `AddPostgreSqlOutbox()` alone resolves `TokenProviderSection`, repeat call adds nothing.

- [ ] 3 PostgreSQL data sources, password callback, store wiring, failure text
  - Deps: 2
  - Files: src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlDataSources.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlPasswordCallback.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlPasswordTokenException.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlErrors.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlOutboxStore.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlValidatedOutboxStore.cs, src/Pernix.OutboxRelay.Outbox.PostgreSql/PostgreSqlOutboxStoreProvider.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlDataSourcesTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlPasswordCallbackTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlErrorsTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlSqlBuildersTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PostgreSql/PostgreSqlOutboxStoreProviderTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green including `AllocationGuardTests` with `AllocationCeilings` unchanged, run on an idle machine (no concurrent integration or Docker work); acceptance gate (design R4): full `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests` green with zero edits under `tests/Pernix.OutboxRelay.Integration.Tests/` (`git diff --stat -- tests/Pernix.OutboxRelay.Integration.Tests` empty)
  - Purpose: Req2 all, Req3 all, Req4 all, Req7 AC1-AC3, Req8 all. Design C4, C5, C6, C7, C8 (`CreateStore`, disposal), R4.
  - `PostgreSqlDataSources` (internal sealed, `IAsyncDisposable`): design C4. Three `NpgsqlDataSource`s built from `PostgreSqlConnectionStrings.ForSession/ForValidation/ForStats` output, unchanged (no edit to `PostgreSqlConnectionStrings.cs`). No token → eager, no password callback. Token + `Username` set → eager with `UsePasswordProvider`. Token + `Username` unset → lazy single-flight build on first getter, `Username = token.Principal`, null/empty principal → `PostgreSqlPasswordTokenException(name, "reported no principal; set Username in the connection string")`, failure not cached. Built once per store; never rebuilt per term or reopen. Internal accessors for the three strings fed to the builders and a build counter (test seam). `ClearStats()` = stats `NpgsqlDataSource.Clear()`.
  - `PostgreSqlPasswordCallback`: design C5. Async delegate: completed `ValueTask` fast path returning `token.Value` with zero allocation; slow path `WaitAsync(TokenFetchBound)` (`PostgreSqlSessionSettings.Deadline - 1 s`, internal seam for tests), wraps any failure in `PostgreSqlPasswordTokenException(name, inner)`. Sync delegate never blocks (fresh cached value or throws wrapped `NotSupportedException`).
  - `PostgreSqlPasswordTokenException` + `PostgreSqlErrors.Describe`: design C7. Chain walk finds the token exception first and returns its `Message`. `Message` never contains inner `Message` or token. `IsServerRefusal` unchanged (false for it).
  - Stores: `OpenAndRunAsync` takes a data source getter, open = get data source → `CreateConnection()` → `OpenAsync(CancellationToken.None)` inside the existing single deadline, late-completing connection still disposed via existing abandon path. `ClearStatsPool` → `ClearStats()`. `DatabaseIdentity.Of` gets `ValidationConnectionString`. Session, lock and loss logic untouched; no token-expiry recycling (Req3 AC1).
  - `PostgreSqlOutboxStoreProvider.CreateStore`: builds one `PostgreSqlDataSources` per store (token via `TokenProviderSection.Get(name)` when set), tracks it; provider becomes `IAsyncDisposable`, `DisposeAsync` disposes every tracked instance once, idempotent. Sanitized `connection string is not valid` path unchanged.
  - `PostgreSqlSqlBuildersTests`: adapt only the direct `PostgreSqlValidatedOutboxStore` construction to the new ctor. No assertion change.
  - Tests (design Testing Strategy, Unit): derived strings per opener pinned equal to `PostgreSqlConnectionStrings.For*` output for session, validation, stats, token and non-token (token variant differs only by `Username` from principal, never `Password`); lifetime: repeated open attempts (e.g. against `Host=127.0.0.1;Port=1`) plus validation and stats calls keep the same three instances (reference equality, build count 3, lazy build count 1); provider dispose disposes all (`CreateConnection` throws `ObjectDisposedException`), second dispose no-op; `Username` precedence; concurrent first opens → one fetch; callback zero-alloc fresh path (`GC.GetAllocatedBytesForCurrentThread` delta 0); slow provider → `TimeoutException` wrapped, reason names provider; provider exception message sentinel absent from `Describe`; `Describe` through an `NpgsqlException` wrapper.

## Google

- [ ] 4 `Credentials.Google`: kind `GoogleCloudSql`
  - Isolation: worktree
  - Files: src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudSqlOptions.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudSqlTokenProviderFactory.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudSqlTokenProvider.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudSqlUser.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleOptionsValidation.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleManagedKafkaTokenProviderFactory.cs, src/Pernix.OutboxRelay.Credentials.Google/ApplicationDefaultAccessTokenSource.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleLog.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCredentialsServiceCollectionExtensions.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleCloudSqlTokenProviderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleCloudSqlTokenProviderFactoryTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleCloudSqlUserTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/ApplicationDefaultAccessTokenSourceTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/PackageGraphTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green with existing `GoogleManagedKafka*` tests unchanged and passing
  - Purpose: Req6 all. Design C9.
  - `GoogleCloudSqlOptions`: `Principal`, `Scopes`, `const DefaultScope = "https://www.googleapis.com/auth/sqlservice.login"`.
  - `GoogleOptionsValidation` (internal static): move `Principal` non-empty and `Scopes[i]` absolute https rules out of `GoogleManagedKafkaTokenProviderFactory.Validate`, same texts; both factories call it. Kafka factory behavior identical.
  - `ApplicationDefaultAccessTokenSource`: ctor gains `string defaultScope` and `bool requireOAuthAccessToken`. Kafka factory passes `GoogleManagedKafkaOptions.DefaultScope`, `false`. With `true`: underlying `ServiceAccountCredential { UseJwtAccessWithScopes: true }` is rewrapped with `WithUseJwtAccessWithScopes(false)` after `CreateScoped`. Test seam ctor extended the same way.
  - `GoogleCloudSqlUser.FromEmail`: trailing `.gserviceaccount.com` removed `OrdinalIgnoreCase`, else unchanged.
  - `GoogleCloudSqlTokenProvider`: `AccessToken(access.AccessToken, access.ExpiresAt, FromEmail(Principal ?? AccountEmail))`, null email → null principal (no throw). Event 402 `GoogleCloudSqlTokenProviderReady` (Information) once: `Google token provider {TokenProvider} uses {CredentialType} as {Principal}, Cloud SQL user {DatabaseUser}`. `IDisposable` disposes source.
  - `GoogleCloudSqlTokenProviderFactory`: `KindName = "GoogleCloudSql"`, strict bind, shared validation, `resolveAccountEmail: Principal is null`, `requireOAuthAccessToken: true`.
  - `AddGoogleCredentials()`: `TryAddEnumerable` the new factory beside `GoogleManagedKafka`. Idempotent.
  - Tests (no GCP): default and custom scope reach the source, trim cases (`a@p.iam.gserviceaccount.com` → `a@p.iam`, `A@P.IAM.GSERVICEACCOUNT.COM` trimmed, `dev@example.com` unchanged), `Principal` override trimmed, null email → null principal, expiry passthrough, OAuth guard rewraps only with the flag, event 402 once without token text, factory texts identical for both kinds, registration idempotent. `PackageGraphTests`: assert `Outbox.PostgreSql` closure contains no `Pernix.OutboxRelay.Credentials.Google` (Google.Apis case already covered).

## Tests

- [ ] 5 PostgreSQL token-auth integration tests (connect, rotation, failure, stale, slow, TLS, log secrecy)
  - Deps: 3
  - Isolation: worktree
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/TokenAuthPostgreSqlFixture.cs, tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/TestPasswordTokenProvider.cs, tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/PostgreSqlTokenAuthTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/PostgreSqlTokenRotationTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/PostgreSqlTokenFailureTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/PostgreSqlTlsTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/PostgreSqlTokenLogSecrecyTests.cs
  - Verify: run alone, no other integration or Docker-heavy work concurrently; `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests --filter-namespace "Pernix.OutboxRelay.Integration.Tests.PostgreSql.TokenAuth"` green 3 runs in a row; full integration suite green once; no file outside the TokenAuth dir changed
  - Purpose: Req9 AC1-AC6, AC9, Req7 AC4, Req3, Req4. Design Testing Strategy, Integration.
  - Leverage: `TestContainer.PostgreSql` + `StartBoundedAsync`, `PostgreSqlFixture` (schema, V001 table), `RelayFactory`, `Kafka/Security/TestCertificates.cs` (read-only reuse for CA + server cert), `Kafka/Security/TestUnsecuredJwtTokenProvider.cs` pattern for a test kind, `LogSecrecyTests` / `CapturingLoggerProvider`, `Leadership/ReadinessTests.cs` for `/readyz` and leader gauge assertions.
  - Fixture: role `relay_token` `LOGIN PASSWORD`, grants per `docs/runbook.md` section 3, scram-sha-256 host auth. Test kind `TestPassword` via `ITokenProviderFactory`: mutable value, principal, fail switch, delay, short lifetime (about 2 s), fetch counter.
  - Connect: no `Password`, no `Username` (principal `relay_token`); startup, leadership, delivery, stats succeed.
  - Rotation: `ALTER ROLE ... PASSWORD`, switch fake, leader keeps delivering on old session, `pg_terminate_backend` the session, reopen with new value, leadership regained, every row delivered at least once.
  - Failure/recovery: fail fake + terminate → event 104 naming provider, `/readyz` 503, leader 0; clear → 105, leadership, delivery, same process.
  - Stale: role password changed, fake still old → unreachable with `28P01`; switch → recovery.
  - Slow: delay > bound → open fails within deadline with provider-named `TimeoutException` reason; next attempt after fetch completes succeeds.
  - TLS: container `ssl=on` with server cert from the generated CA (SAN `localhost`, `127.0.0.1`, container host), key `0600` owned by `postgres`; `SSL Mode=VerifyFull;Root Certificate=<ca.pem>` connects; cert from a second CA → startup failure.
  - Log secrecy: capture all logs across connect, rotation, failure, recovery; no fake token value (old or new) in any line or exception text.

## Docs

- [ ] 6 Docs: configuration, runbook Cloud Run + Cloud SQL, embedding, example test
  - Deps: 3, 4
  - Files: docs/configuration.md, docs/runbook.md, docs/embedding.md, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/CloudRunCloudSqlExampleTests.cs
  - Verify: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green including `CloudRunCloudSqlExampleTests`, `CloudRunManagedKafkaExampleTests`, `ReadmeConfigExampleTests`, `RunbookExampleTests`
  - Purpose: Req10 AC1-AC3. Design C10.
  - `docs/configuration.md`: `Database.PasswordTokenProvider` row, username rule (Req2 AC3), TLS floor + local-host definition (design C3), new failure texts (C2, C7), `GoogleCloudSql` under Token providers (`Principal`, `Scopes`, trim rule, event 402), Cloud SQL TLS note (direct private IP needs `SSL Mode=VerifyCA` + instance server CA because the server certificate name does not match an IP, so `VerifyFull` fails; CAS-based CA via DNS name may use `VerifyFull`; Auth Proxy / Connector path uses the local-host exception). Startup validation paragraph: token failure at start = startup failure.
  - `docs/runbook.md`: new section 2f per design C10 (prerequisites, deploy, `relay.env.yaml` = 2e block plus the three pinned lines, proxy variants, startup rule, session note, troubleshooting rows for design Error Handling scenarios 2, 3, 6, 7, 8). Section 3 note: Auth Proxy is a TCP tunnel and keeps advisory locks. Event table adds 402.
  - `docs/embedding.md`: `AddPostgreSqlOutbox()` registers token providers; `AddGoogleCredentials()` registers `GoogleManagedKafka` and `GoogleCloudSql`.
  - `CloudRunCloudSqlExampleTests`: sibling of `CloudRunManagedKafkaExampleTests`, loads the 2f `relay.env.yaml` block from `docs/runbook.md`, substitutes placeholders, makes the `Root Certificate` path a temp file, passes configuration-stage validation with the image registrations.

- [ ] 7 ADR 0018 and architecture doc
  - Deps: 5, 6
  - Files: docs/adr/0018-postgresql-password-from-named-token-provider.md, docs/adr/README.md, docs/architecture/outbox-relay-host.md
  - Verify: none
  - Purpose: Req10 AC4.
  - ADR 0018 from `docs/adr/_template.md`, style of ADR 0017: records requirements D1-D6, design C3 local-host rule, R4 data source move with its accepted conditions, gate rulings Q1/Q2. Consequences: no new package, Core surface (`DatabaseOptions.PasswordTokenProvider`, `IOutboxStoreProvider.ValidateDatabase`), event 402, forvox smoke as the real Cloud SQL check.
  - `docs/adr/README.md` index row. `docs/architecture/outbox-relay-host.md`: `Outbox.PostgreSql` consumes Core `ITokenProvider`, `Credentials.Google` kinds `GoogleManagedKafka` and `GoogleCloudSql`, link ADR 0018.
