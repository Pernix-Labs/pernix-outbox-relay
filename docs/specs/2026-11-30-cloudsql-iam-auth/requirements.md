---
status: approved
createdAt: 2026-11-30T14:51:56Z
updatedAt: 2026-11-30T14:55:53Z
approvedAt: 2026-11-30T14:55:53Z
---

# Requirements: PostgreSQL token passwords for Cloud SQL IAM database authentication

**Spec ID:** 2026-11-30-cloudsql-iam-auth
**Author:** Architect (Orca task task_3a375472d16b)

## Introduction

Base: `main` `340abf2`. Adopter forvox gap C2: relay cannot log in to Google Cloud SQL for PostgreSQL with IAM database authentication, which blocks their GCP deploy. Spec P24b, follow-up to [2026-11-30-kafka-oauthbearer-auth](../2026-11-30-kafka-oauthbearer-auth/) and [ADR 0017](../../adr/0017-kafka-security-block-and-core-token-providers.md).

Spec adds: per-outbox reference from the PostgreSQL outbox to a named Core token provider, whose token is the password of every new physical connection (session, validation, stats). TLS verification rules for token-authenticated connections. New token provider kind `GoogleCloudSql` in `Pernix.OutboxRelay.Credentials.Google`. Image registers it, so Cloud Run needs config only.

Human principles (goal): flexible, unopinionated, low-alloc, declarative config, clear descriptive naming.

Current state, relevant facts:
- Connection strings: `OutboxRelay:ConnectionStrings:<name>`, plain strings, referenced by `Outboxes[].Database.Connection`. `DatabaseOptions` (Core) holds `Provider`, `Connection`, `Table`. Password today lives in the string, from a secret.
- `PostgreSqlOutboxStoreProvider.CreateStore` derives three strings via `PostgreSqlConnectionStrings`: `ForSession` (unpooled), `ForValidation` (unpooled), `ForStats` (pooled, `MaxPoolSize=1`, `ConnectionIdleLifetime=60`, `Application Name=outbox-relay-stats:<outbox>`). Parse failure text is sanitized (no inner exception).
- Connections opened with `new NpgsqlConnection(string)` in `PostgreSqlOutboxStore.OpenAndRunAsync`. Open + command share one 5 s deadline (`PostgreSqlSessionSettings.Deadline`). Leader-loss and lock-release bounds depend on it.
- Leadership: one long-lived unpooled session per outbox holds a session advisory lock (ADR 0003). `OutboxWorker` reopens on `OutboxDatabaseUnreachableException` / session loss after `RetryInterval()`, sets reachability (readiness `/readyz`, events 104/105).
- Startup: `RelayStartupValidator` runs `ValidateAsync` per outbox. Unreachable database or server refusal = startup failure, no retry (`docs/configuration.md` "Startup validation"). `PostgreSqlErrors.IsServerRefusal` maps server errors (e.g. `28P01`) to `could not be validated (<SqlState>)`.
- Runtime open failures all map to `OutboxDatabaseUnreachableException`. Stats failures map to `OutboxStatsUnavailableException` and clear the stats pool.
- `PostgreSqlErrors.Describe` logs type + SqlState/SocketError/timeout only, never `Message`.
- Core token providers (ADR 0017 D2, D5): `ITokenProvider`, `AccessToken(Value, ExpiresAt, Principal)` (`ToString()` hides value), `TokenProviderSection` (`OutboxRelay:TokenProviders:<name>`, `Kind` + `<Kind>` block, `Contains`, `Get`), one `CachedTokenProvider` per name: fresh token = completed `ValueTask`, no lock, no alloc. Stale = single-flight fetch, cached until expiry minus `min(5 min, lifetime/2)`. Failure not cached. Caller cancellation does not cancel shared fetch. `TokenFailure.Describe` for safe failure text.
- `Credentials.Google` (ADR 0017 D1, D7): `IGoogleAccessTokenSource` / `ApplicationDefaultAccessTokenSource` (ADC via `Google.Apis.Auth`, scopes, account email from SA / impersonated / metadata server or `Principal`), kind `GoogleManagedKafka`, `AddGoogleCredentials()`, log events 400/401.
- Npgsql `10.0.3`. Npgsql connection string already expresses TLS: `SSL Mode` (`Disable`, `Allow`, `Prefer`, `Require`, `VerifyCA`, `VerifyFull`), `Root Certificate` (PEM CA file, else system store), `Trust Server Certificate` (legacy). `NpgsqlDataSourceBuilder` offers per-physical-open password callbacks (`UsePasswordProvider`, sync + async).
- Cloud SQL IAM database auth (manual mode): password = OAuth2 access token with scope `https://www.googleapis.com/auth/sqlservice.login` (or `cloud-platform`). Token checked at login only, an open connection outlives token expiry. DB user name: service account email without `.gserviceaccount.com`, user account email unchanged. Cloud SQL server CA modes: per-instance CA (cert CN `<project>:<instance>`, no IP SAN, so only `VerifyCA` works against an IP) and CAS-based CA (SAN carries instance DNS name, `VerifyFull` works via that name). Neither chains to a public root.
- Existing Cloud Run + Managed Kafka runbook section 2e and `CloudRunManagedKafkaExampleTests` validate a copy-paste env example.
- ADR 0005 allocation guard: `tests/Pernix.OutboxRelay.Unit.Tests/Allocation/` (`AllocationGuardTests`, `AllocationCeilings`).

Decisions taken here:
- **D1. Reference lives on the outbox: `Outboxes[].Database.PasswordTokenProvider`.** Names an `OutboxRelay:TokenProviders` entry. Reason: `ConnectionStrings` is a flat string map with no room for settings. Name says what it does: token used as password. Rejected: `Database.TokenProvider` (reads as provider of `Database.Provider`), new `PostgreSqlConnections:<name>` section (second place to define a connection, more surface for one key), Npgsql connection-string keyword (Npgsql refuses unknown keywords, and a secret source name does not belong in the string).
- **D2. Username: connection string `Username` wins, else provider principal.** `GoogleCloudSql` reports the Cloud SQL DB user name as `AccessToken.Principal`, so the Cloud Run example carries no duplicated identity. An explicit `Username` covers providers without principal and overrides.
- **D3. TLS stays in Npgsql keywords, relay enforces a floor.** `SSL Mode` + `Root Certificate` already express system-CA and configured-CA verification. Relay adds no parallel TLS block (no double surface, no precedence rule). With `PasswordTokenProvider` over TCP the relay requires `SSL Mode=VerifyCA` or `VerifyFull` and refuses `Trust Server Certificate=true`, so a bearer token never goes to an unverified server. Local hosts are exempt: Unix-domain socket hosts (Cloud SQL Auth Proxy socket, Cloud Run Cloud SQL connection) and loopback hosts (`localhost`, `127.0.0.0/8`, `::1`: Cloud SQL Auth Proxy as Cloud Run or GKE sidecar on TCP). The token never leaves the host or pod network namespace, and the proxy owns TLS to Cloud SQL. Exemption by host, not an explicit opt-out key: zero config for the standard proxy patterns, and no switch that could disable verification for a remote host (same stance as ADR 0017 NG6). Floor stays for every other TCP host. `VerifyCA` allowed because Cloud SQL per-instance CA certs cannot pass hostname verification on a private IP.
- **D4. Live session is not recycled on token expiry.** Cloud SQL checks the token at login only. Session keeps leadership past token expiry. Recycling would release the advisory lock and churn leadership every token lifetime (about 1 h) for no security gain (Cloud SQL revocation of the IAM user does not depend on it). If the server ever closes the session, the existing session-loss path reconnects with a fresh token.
- **D5. Every physical open asks the cached provider.** Session, validation and stats opens call `ITokenProvider.GetTokenAsync` on the shared per-name cache. Reconnect after expiry gets a fresh token because the cache refreshes before expiry. No relay-side token timer.
- **D6. Token fetch failure = database unreachable.** Same classification, same readiness, same retry loop as a connect failure. Reason text names the provider and `TokenFailure.Describe`, never the token.

## Alignment with Product Vision

`docs/product.md` "Configured only": Cloud SQL IAM login needs config, no relay code. "Transports added as modules": Google code stays in `Credentials.Google`, `Outbox.PostgreSql` stays cloud-neutral and consumes only the Core contract. "At least once, never lost": token failure behaves like a database outage, no row lost, no leadership without a session.

## Goals

- **G1.** An outbox declares `Database.PasswordTokenProvider` and every new physical connection of that outbox (session, validation, stats) authenticates with the named provider's current token as password.
- **G2.** Token-authenticated TCP connections verify the server certificate against `Root Certificate` (e.g. Cloud SQL instance CA) or the system CA store. No unverified path.
- **G3.** `Credentials.Google` ships kind `GoogleCloudSql`: ADC access token, scope `https://www.googleapis.com/auth/sqlservice.login`, principal = Cloud SQL IAM DB user name. Image registers it.
- **G4.** Token fetch failure behaves as database unreachable (readiness fails, leadership not taken, no row lost) and recovers without restart. Live leader session survives token expiry (D4).
- **G5.** No token, password or ADC material in logs, fault text, validation messages or surfaced exceptions.
- **G6.** Hot path unchanged. Allocation guard ceilings unchanged (ADR 0005).
- **G7.** Integration tests with Testcontainers PostgreSQL and a fake token provider (token = role password) prove connect, rotation across reconnects, failure and recovery, TLS verification. Docs, runbook Cloud Run + Cloud SQL example (unit-test validated), ADR.

## Non-goals

- **NG1.** Cloud SQL automatic IAM authentication (connector-injected token). Needs Cloud SQL Auth Proxy `--auto-iam-authn` or a language connector. Manual mode (token as password) covers direct and proxied paths.
- **NG2.** Cloud SQL .NET connector or in-process proxy (ephemeral client certs, `cloudsql.instances.connect`). Direct private IP and Auth Proxy on a local host (Unix socket or loopback) suffice.
- **NG3.** AlloyDB, AWS RDS IAM, Azure Entra ID kinds. Contract allows them later as new kinds. Not shipped or claimed.
- **NG4.** Declarative TLS block on the outbox, client certificates (mTLS). Npgsql keywords stay the TLS surface (D3). Client cert keywords pass through as today.
- **NG5.** Recycling live sessions on token expiry (D4).
- **NG6.** Token providers for destination-side databases or for anything other than the PostgreSQL outbox.
- **NG7.** Cloud SQL IAM user creation, IAM role grants, table grants. Operator prerequisite, documented in runbook only.
- **NG8.** Hot reload of provider config, CA file, connection string. Read at start like all relay config.
- **NG9.** Changes to delivery, ordering, leadership bounds, health semantics, metrics or `CachedTokenProvider` refresh margin.
- **NG10.** Connection poolers (Cloud SQL Managed Connection Pooling, PgBouncer) between relay and database. Still unsupported (session advisory lock, ADR 0003).

## Requirements

### Requirement 1: Password token provider reference

**User Story:** As operator, I want an outbox to name a token provider as its database password source, so that IAM database login needs config only and misconfiguration fails at start.

#### Acceptance Criteria

1. WHEN `Outboxes[].Database.PasswordTokenProvider` absent THEN connection behavior SHALL be exactly as today (static connection string, no new check).
2. WHEN `PasswordTokenProvider` set THEN it SHALL name an entry in `OutboxRelay:TokenProviders` (case-insensitive), IF it does not THEN configuration stage SHALL fail with `OutboxRelay.Outboxes[<outbox>].Database.PasswordTokenProvider: token provider '<name>' is not defined in TokenProviders` (wording per design, same shape as Kafka `Sasl.TokenProvider`).
3. IF `PasswordTokenProvider` set AND the named connection string sets `Password` or `Passfile` THEN configuration stage SHALL fail naming the path and keyword, never the value.
4. IF `PasswordTokenProvider` set AND `Database.Provider` is a provider that does not support it THEN configuration stage SHALL fail naming the path. (Only `PostgreSql` supports it in this spec.)
5. WHEN `Outbox.PostgreSql` registered (`AddPostgreSqlOutbox()`) THEN it SHALL register token provider services (`AddTokenProviders()`), so it works standalone without Kafka or Google packages.
6. WHEN several outboxes name the same provider THEN they SHALL share its one per-name cache (ADR 0017 D5). No per-outbox or per-connection token cache.

### Requirement 2: Token as password per physical connection

**User Story:** As operator, I want every new database connection to log in with the current token, so that short-lived tokens work across reconnects without restarts.

#### Acceptance Criteria

1. WHEN a session, validation or stats connection physically opens AND `PasswordTokenProvider` set THEN relay SHALL obtain the password from `ITokenProvider.GetTokenAsync` of the named provider for that open.
2. WHEN pooled stats connection reused from pool THEN relay SHALL NOT fetch a token (no physical open). WHEN pool opens a new physical connection THEN AC1 SHALL apply.
3. WHEN connection string sets `Username` THEN relay SHALL use it. WHEN unset AND token `Principal` non-empty THEN relay SHALL use `Principal` as username. IF both absent THEN open SHALL fail with a reason naming `Username` and the provider, classified per Req4.
4. WHEN token fetch runs during an open THEN fetch + open + first command SHALL complete within the existing open deadline (`PostgreSqlSessionSettings.Deadline`). IF the deadline elapses during the fetch THEN open SHALL fail as unreachable with reason naming the provider and `timeout`. Shared fetch SHALL continue in the cache (ADR 0017 D5) so the next attempt can use it.
5. WHEN cached token fresh THEN password lookup SHALL complete synchronously without network I/O.
6. WHEN derived connection strings built (`ForSession`, `ForValidation`, `ForStats`) THEN existing forced settings (pooling, deadlines, keepalives, target session attributes, application name) SHALL stay unchanged.
7. WHEN provider token rotates (new value) THEN the next physical open SHALL use the new value. Already open connections SHALL keep working (D4).

### Requirement 3: Live leadership session and token expiry

**User Story:** As operator, I want a leader to keep its session past token expiry and reconnect with a fresh token after loss, so that tokens never cause leadership churn or message loss.

#### Acceptance Criteria

1. WHILE a leader session is open THEN relay SHALL NOT close, recycle or re-authenticate it because its login token expired (D4).
2. WHEN the session is lost (server close, network, deadline) THEN existing session-loss handling SHALL apply unchanged, and the reopen SHALL authenticate per Req2 with the provider's current token.
3. WHEN token provider fails while a leader session is open THEN leadership and delivery SHALL continue on that session. Only new opens are affected.
4. WHEN server closes the session at token expiry (behavior change on server side) THEN relay SHALL recover via AC2 with no row lost and no restart.

### Requirement 4: Failure classification and recovery

**User Story:** As operator, I want token failures to look like database outages, so that health, alerts and recovery work as today.

#### Acceptance Criteria

1. WHEN token fetch fails during session open THEN `OpenSessionAsync` SHALL throw `OutboxDatabaseUnreachableException` with reason `token provider '<name>' failed (<TokenFailure.Describe>)` (wording per design). Worker SHALL report unreachable (event 104, `/readyz` not ready), SHALL NOT take leadership, SHALL retry on its existing interval.
2. WHEN provider recovers THEN next open SHALL succeed, worker SHALL report reachable (event 105), leadership MAY be taken, no restart.
3. WHEN token fetch fails during stats read THEN stats SHALL be unavailable (`OutboxStatsUnavailableException`) as for a connect failure. Stats pool cleared as today.
4. WHEN token fetch fails during startup validation THEN outcome SHALL match today's unreachable database at startup (startup failure naming outbox and reason, platform restarts the container).
5. WHEN server rejects the token at login (`28P01`, `28000`) during a runtime open THEN open SHALL be unreachable (as today). During startup validation it SHALL be a startup failure (as today), text SHALL carry SqlState only.
6. WHEN any token or auth failure occurs THEN no row SHALL be deleted, updated, dead-lettered or skipped because of it.

### Requirement 5: TLS verification for token-authenticated connections

**User Story:** As security reviewer, I want bearer tokens sent only to a verified server, so that a token cannot be phished by a spoofed database.

#### Acceptance Criteria

1. IF `PasswordTokenProvider` set AND any host in the connection string `Host` list is a remote TCP host AND `SSL Mode` is not `VerifyCA` or `VerifyFull` THEN configuration stage SHALL fail naming the path and allowed values.
2. IF `PasswordTokenProvider` set AND `Trust Server Certificate=true` THEN configuration stage SHALL fail naming the path.
3. WHEN `Root Certificate` set THEN server chain SHALL be verified against that PEM file. WHEN unset THEN against the image's system CA store.
4. IF `Root Certificate` file does not exist or cannot be read at start THEN configuration stage SHALL fail naming the path, never content.
5. WHEN `SSL Mode=VerifyFull` THEN hostname SHALL be verified. WHEN `VerifyCA` THEN chain only (Cloud SQL per-instance CA on private IP).
6. WHEN every host in `Host` is local THEN AC1 and AC2 SHALL NOT apply. Local = (a) Unix-domain socket host: value starts with `/` (absolute directory path, Npgsql connects to `<dir>/.s.PGSQL.<port>`), or (b) loopback host: literal `localhost` (case-insensitive), an IPv4 literal in `127.0.0.0/8`, or IPv6 literal `::1` (bracketed or not). Detection is on the configured text only, no DNS resolution. Any other value is a remote TCP host. A mixed host list (local + remote) is remote.
7. WHEN `PasswordTokenProvider` absent THEN TLS keywords SHALL behave exactly as today (no new check).
8. WHEN TLS handshake or verification fails THEN open SHALL be unreachable at runtime and a startup failure at start, text type + SocketError/timeout only (existing `PostgreSqlErrors.Describe` rule).

### Requirement 6: Google Cloud SQL token provider kind

**User Story:** As GCP operator, I want a Cloud SQL token provider in the image, so that the relay logs in to Cloud SQL with its service account by config only.

#### Acceptance Criteria

1. WHEN `AddGoogleCredentials()` called THEN it SHALL register kind `GoogleCloudSql` beside `GoogleManagedKafka`. Repeat calls SHALL add nothing.
2. WHEN `GoogleCloudSql` fetches THEN it SHALL obtain an OAuth2 access token from ADC through `IGoogleAccessTokenSource` with scope `https://www.googleapis.com/auth/sqlservice.login` unless `Scopes` set. Token SHALL be an access token from Google's token endpoint or metadata server, not a self-signed JWT (Cloud SQL refuses those). Design SHALL pin how key-file ADC is kept off self-signed JWT.
3. WHEN token returned THEN `AccessToken.Value` SHALL be the raw access token, `ExpiresAt` the access token expiry (refresh per ADR 0017 D5).
4. WHEN principal resolved THEN `AccessToken.Principal` SHALL be the Cloud SQL IAM DB user name: account email with trailing `.gserviceaccount.com` removed for service accounts, unchanged otherwise. Source: ADC account email, or optional `Principal` setting (an IAM email, same trim rule).
5. IF no email resolvable AND `Principal` unset THEN fetch SHALL succeed with `Principal` null, and Req2 AC3 SHALL fail the open naming `Username` and `Principal`. No silent wrong username.
6. WHEN kind settings bound THEN binding SHALL be strict, `Principal` non-empty when set, `Scopes[i]` absolute https URI (same rules as `GoogleManagedKafka`).
7. WHEN first token fetched THEN existing Google identity log (event 400) or a sibling SHALL name the IAM email and DB user name, never the token.
8. WHEN `GoogleManagedKafka` and `GoogleCloudSql` both configured THEN `GoogleManagedKafka` behavior SHALL be unchanged.
9. WHEN `.nuspec` inspected THEN `Outbox.PostgreSql` SHALL NOT depend on `Credentials.Google` or any `Google.Apis.*` package (`PackageGraphTests` extended).

### Requirement 7: Secrets never logged

**User Story:** As security reviewer, I want no secret in relay output, so that logs and traces are safe to ship.

#### Acceptance Criteria

1. WHEN any validation, log, fault, health or exception text built THEN it SHALL NOT contain token values, `Password`, connection string fragments holding them, or ADC key material.
2. WHEN token fetch fails THEN text SHALL contain provider name and `TokenFailure.Describe` only.
3. WHEN Npgsql exceptions surface THEN relay SHALL keep using `PostgreSqlErrors.Describe` (type + SqlState/SocketError/timeout), never `Message`.
4. WHEN tests run THEN a test SHALL capture all log output across an integration run with token connect, rotation, failure and recovery, and assert every fake token value is absent.

### Requirement 8: Performance

**User Story:** As maintainer, I want token auth off the hot path, so that delivery throughput and allocation ceilings do not move.

#### Acceptance Criteria

1. WHEN delivery runs on an open session THEN no token code SHALL run (fetch only at physical open).
2. WHEN allocation guard runs THEN `AllocationCeilings` values and guard cells SHALL be unchanged and pass.
3. WHEN cached token fresh THEN per-open password lookup SHALL allocate nothing beyond what Npgsql needs for the open itself (design states the measure).

### Requirement 9: Tests

**User Story:** As maintainer, I want database-level tests for token auth, so that rotation, failure and TLS are proven, not assumed.

#### Acceptance Criteria

1. WHEN integration tests run THEN Testcontainers PostgreSQL SHALL use password auth (`scram-sha-256`) for a test role, and a fake token provider kind registered by the test assembly through the public contract SHALL return that role's password as token.
2. WHEN connect test runs THEN validation, leader session and stats SHALL succeed with no `Password` in the connection string, and with username from token principal (Req2 AC3).
3. WHEN rotation test runs THEN test SHALL change role password (`ALTER ROLE`) and fake token, assert open leader session keeps delivering, force session loss (`pg_terminate_backend`), assert reopen uses new token, leadership regained, every row delivered once or more, none lost.
4. WHEN failure test runs THEN fake provider failing SHALL make outbox unreachable (readiness not ready, no leader), and recovery SHALL restore leadership and delivery without restart.
5. WHEN stale-token test runs THEN fake token rejected by server (old password) SHALL be unreachable at runtime and SHALL recover after the provider returns the new value.
6. WHEN TLS test runs THEN container SHALL serve a cert from a CA generated at test time, `VerifyFull` + `Root Certificate` SHALL connect, a cert from another CA SHALL fail.
7. WHEN config validation tested THEN each configuration-stage failure in Req1, Req5, Req6 SHALL have a unit test asserting path and absence of secret value. Req5 AC6 host classification SHALL have unit cases: `/cloudsql/<conn>` and `/var/run/postgresql` exempt, `localhost`, `LOCALHOST`, `127.0.0.1`, `127.1.2.3`, `::1`, `[::1]` exempt, `10.0.0.5`, `db.internal`, `128.0.0.1`, `::2` refused without `VerifyCA`/`VerifyFull`, mixed `127.0.0.1,10.0.0.5` refused.
8. WHEN `GoogleCloudSql` tested THEN tests SHALL run without GCP access (fake `IGoogleAccessTokenSource` / fake metadata endpoint), covering scope, principal trim rule, `Principal` override, expiry.
9. WHEN token fetch bounded by open deadline (Req2 AC4) THEN a unit or integration test SHALL prove a slow provider fails the open within the deadline and the next open uses the completed fetch.

### Requirement 10: Docs, example, ADR

**User Story:** As operator, I want a copy-paste Cloud Run + Cloud SQL config, so that I deploy without reading code.

#### Acceptance Criteria

1. WHEN `docs/configuration.md` read THEN it SHALL document `Database.PasswordTokenProvider`, username rule (Req2 AC3), TLS floor (Req5), new failure messages, kind `GoogleCloudSql` under Token providers, and the Cloud SQL TLS note: direct private-IP connection needs `SSL Mode=VerifyCA` with the instance server CA as `Root Certificate` (server certificate name does not match an IP, so `VerifyFull` fails), Auth Proxy/Connector path uses the local-host exception (Req5 AC6).
2. WHEN `docs/runbook.md` read THEN a Cloud Run + Cloud SQL section SHALL give prerequisites (IAM DB user for the service account, `roles/cloudsql.instanceUser`, `roles/cloudsql.client` when using the Cloud SQL connection, table grants, direct connection, no pooler), deploy command, complete `relay.env.yaml` (direct private IP, `SSL Mode=VerifyCA`, instance server CA as `Root Certificate` mounted from Secret Manager, `Database.PasswordTokenProvider`, `GoogleCloudSql`, no password), the proxy variants (Unix socket via Cloud Run Cloud SQL connection, and Cloud SQL Auth Proxy sidecar on `127.0.0.1` with no `SSL Mode` requirement per Req5 AC6), the startup rule (token fetch failure at start = startup failure, platform restarts the container, Req4 AC4), the TLS note (direct private IP needs `VerifyCA` with the instance server CA because the server certificate name does not match an IP, so `VerifyFull` fails, and the Auth Proxy/Connector path uses the local-host exception), and troubleshooting rows.
3. WHEN unit tests run THEN a test (sibling of `CloudRunManagedKafkaExampleTests`) SHALL load the runbook's `relay.env.yaml` block and pass configuration-stage validation.
4. WHEN spec closes THEN an ADR SHALL record D1-D6.

## Non-Functional Requirements

### Code Architecture and Modularity
- `Outbox.PostgreSql` references Core token contract only. No cloud SDK.
- Google code only in `Credentials.Google`. Cloud SQL kind reuses `IGoogleAccessTokenSource`, no second ADC path.
- Password lookup and TLS floor validation each one unit, separate from session command code.
- Core change limited to `DatabaseOptions.PasswordTokenProvider` and its validation hook. Core names no concrete kind (ADR 0012 D4).

### Performance
- Hot path and allocation ceilings unchanged (Req8).
- Token work: at most one fetch per refresh per provider name (ADR 0017 D5), one cache read per physical open.

### Security
- Bearer token sent only over verified TLS or to a local host (Unix socket or loopback) (Req5).
- `Password` and token provider never both set (Req1 AC3).
- Req7 applies to every new path.

### Reliability
- Token failure = database unreachable. Recovers without restart (Req4).
- Leader session independent of token lifetime (Req3).
- At least once preserved. No row lost or dead-lettered by auth failure.

### Usability
- Config-stage failures name section-relative paths, before any network call.
- Names say what they do: `PasswordTokenProvider`, `GoogleCloudSql`, `Principal`, `Scopes`.

## Open questions

1. [x] Q1. Token fetch failure at startup. Ruling: keep today's behavior, consistent with an unreachable database at startup (fail at start, platform restarts). Documented in runbook Cloud Run section (Req4 AC4, Req10 AC2).
2. [x] Q2. D3 confirmed. Ruling: TLS via Npgsql keywords + enforced floor (`VerifyCA`/`VerifyFull` with a token, refuse `Trust Server Certificate`, local host (Unix socket or loopback) exception for the Auth Proxy). Docs note direct private IP needs `VerifyCA` with the instance server CA (Req10 AC1, AC2).
