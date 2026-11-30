# 0018. Take the PostgreSQL outbox password from a named token provider on every physical open

**Status:** Accepted
**Date:** 2026-11-30
**Deciders:** Apostolos Stephanou
**Related specs:** [2026-11-30-cloudsql-iam-auth](../specs/2026-11-30-cloudsql-iam-auth/)

## Context

The relay logged in to PostgreSQL with a static password inside `OutboxRelay:ConnectionStrings:<name>`, a flat string map referenced by `Outboxes[].Database.Connection`. Google Cloud SQL for PostgreSQL with IAM database authentication takes an OAuth2 access token (scope `https://www.googleapis.com/auth/sqlservice.login`) as the password. The token lives about one hour and Cloud SQL checks it at login only, so an open connection outlives it. The database user is the service account email without `.gserviceaccount.com`. An adopter could not deploy the relay on Cloud SQL with IAM login.

[ADR 0017](./0017-kafka-security-block-and-core-token-providers.md) added Core-owned named token providers (`OutboxRelay:TokenProviders:<name>`, one single-flight cache per name) and the `Pernix.OutboxRelay.Credentials.Google` package with Application Default Credentials (ADC). Its D1 reserved the access-token source for this use.

Each outbox opens three kinds of connection, from strings derived by `PostgreSqlConnectionStrings`: one long-lived unpooled leader session holding a session advisory lock ([ADR 0003](./0003-leadership-by-postgresql-session-advisory-lock.md)), unpooled validation opens, and a per-outbox stats pool of one ([ADR 0006](./0006-leader-only-stats-polling-on-a-per-outbox-pool.md)). Open and first command share one 5 s deadline. Runtime open failures map to `OutboxDatabaseUnreachableException`. An unreachable database at startup is a startup failure.

Cloud SQL server certificates do not chain to a public root. A per-instance CA certificate has CN `<project>:<instance>` and no IP SAN, so hostname verification fails against a private IP. The Cloud SQL Auth Proxy (Cloud Run Cloud SQL connection on a Unix socket, or a sidecar on loopback TCP) owns TLS to the instance itself.

Constraints:

- Product principle "configured only": IAM login needs configuration, no relay code.
- [ADR 0012](./0012-lean-hosting-and-role-named-provider-packages.md): `Outbox.PostgreSql` stays cloud-neutral and Core names no concrete kind.
- [ADR 0005](./0005-allocation-conscious-hot-path.md): the hot path and allocation guard ceilings stay unchanged.
- At least once: a token or auth failure must not lose, skip or dead-letter a row.
- No token, password or ADC material in logs, fault text, validation messages or surfaced exceptions.

## Decision

An outbox names a Core token provider in `Database.PasswordTokenProvider`, and every new physical connection of that outbox (session, validation, stats) takes the provider's current token as its password through a per-outbox `NpgsqlDataSource` password callback, sent only over verified TLS or to a local host, with kind `GoogleCloudSql` in `Pernix.OutboxRelay.Credentials.Google`.

- **D1. The reference lives on the outbox: `Outboxes[].Database.PasswordTokenProvider`.** It names an `OutboxRelay:TokenProviders` entry, case-insensitive. An undefined name fails the configuration stage with `Outboxes[<outbox>].Database.PasswordTokenProvider: token provider '<name>' is not defined in TokenProviders`. A connection string that also sets `Password` or `Passfile` fails naming the keyword, never the value. Whitespace counts as unset. Several outboxes naming one provider share its one cache (ADR 0017 D5). Without the key, connection behavior and TLS keywords are exactly as before.
- **D2. Username: the connection string `Username` wins, else the token principal.** `GoogleCloudSql` reports the Cloud SQL database user as `AccessToken.Principal`, so the Cloud Run example carries no duplicated identity. With neither, the open fails with `token provider '<name>' reported no principal; set Username in the connection string`. The principal is taken on the first open and kept for the process.
- **D3. TLS stays in Npgsql keywords, and the relay enforces a floor.** `SSL Mode` and `Root Certificate` already express system-CA and configured-CA verification, so there is no parallel TLS block. With `PasswordTokenProvider` and a remote host, the configuration stage requires `SSL Mode=VerifyCA` or `VerifyFull` and refuses `Trust Server Certificate=true`. `VerifyCA` is allowed because a per-instance CA certificate cannot pass hostname verification on a private IP. A set `Root Certificate` must be readable at start. There is no key that turns the floor off for a remote host (same stance as ADR 0017 D3).
- **D3a. Local-host exemption, by configured text only (design C3).** `PostgreSqlHosts.AreLocal` splits `Host` on `,` and trims each entry. An entry is local when it starts with `/` (Unix-domain socket directory), or, after stripping a port (`[addr]:port`, `[addr]`, or one `:`), is `localhost` (case-insensitive) or an IP literal for which `IPAddress.IsLoopback` holds (`127.0.0.0/8`, `::1`). IPv4-mapped `::ffff:127.0.0.1`, any other value, an empty list and a missing host are remote. No DNS resolution. The floor is skipped only when every entry is local, so a mixed list is remote. The token then never leaves the host or pod network namespace, and the proxy owns TLS to Cloud SQL.
- **D4. The live session is not recycled on token expiry.** Cloud SQL checks the token at login only. Recycling would release the advisory lock and churn leadership about once an hour for no security gain. If the server closes the session, the existing session-loss path reopens with a fresh token. A token failure while a leader session is open touches nothing, since the callback runs only on opens.
- **D5. Every physical open asks the cached provider.** The password callback reads the shared `CachedTokenProvider`. A fresh token returns as a completed `ValueTask` with no lock, allocation or network I/O. A pending fetch is awaited up to `PostgreSqlSessionSettings.Deadline - 1 s` (4 s), so a slow provider fails with a reason naming it before the 5 s open deadline. The shared fetch keeps running in the cache for the next open. Npgsql calls the callback only for a new physical connection, so a pooled stats reuse never fetches. There is no relay-side token timer.
- **D6. A token fetch failure is a database outage.** The open fails as `OutboxDatabaseUnreachableException` (event 104, `/readyz` not ready, no leadership, retry on the existing interval) with reason `token provider '<name>' failed (<TokenFailure.Describe>)`. A stats read reports `OutboxStatsUnavailableException`. Recovery needs no restart (event 105). A server rejection of the token (`28P01`, `28000`) keeps today's classification, SqlState only.
- **D7. Every opener moves to a per-store `NpgsqlDataSource` (design risk R4), with or without a token.** `PostgreSqlDataSources` builds the session, validation and stats data sources once per store, one code path for both modes. Accepted at the design gate on three conditions: each data source keeps the derived connection string of `PostgreSqlConnectionStrings` exactly (`Pooling=false` on session and validation, the ADR 0006 stats pool, timeouts, keepalives), pinned by a unit test per opener; data sources are built once per store, never per leadership term or reopen, and `PostgreSqlOutboxStoreProvider` disposes them with the host, so no pool leaks; the full existing PostgreSQL integration suite and `AllocationGuardTests` run unchanged and green on the non-token path.
- **D8. Kind `GoogleCloudSql`.** `AddGoogleCredentials()` registers it beside `GoogleManagedKafka`. It reuses `IGoogleAccessTokenSource` with default scope `https://www.googleapis.com/auth/sqlservice.login` unless `Scopes` is set. Cloud SQL refuses self-signed JWTs, so for this kind a key-file service account credential with `UseJwtAccessWithScopes` is rewrapped to take an OAuth token from the token endpoint. `AccessToken.Value` is the raw access token. `Principal` is the account email, or the `Principal` setting, with a trailing `.gserviceaccount.com` removed. `GoogleManagedKafka` behavior is unchanged.

Gate rulings (2026-11-30):

- **Q1.** A token fetch failure at startup keeps today's unreachable-database rule: startup failure naming the outbox and reason, and the platform restarts the container. The runbook Cloud Run + Cloud SQL section documents it.
- **Q2.** D3 confirmed: Npgsql keywords plus the floor and the local-host exemption. The docs state that a direct private-IP connection needs `SSL Mode=VerifyCA` with the instance server CA as `Root Certificate`, because the server certificate name does not match an IP.

## Alternatives considered

- **`Database.TokenProvider`** — reads as the provider of `Database.Provider` and does not say the token is the password.
- **A `PostgreSqlConnections:<name>` section with settings** — a second place to define a connection, more surface for one key.
- **A connection string keyword** — Npgsql refuses unknown keywords, and a secret source name does not belong in the string.
- **Username always from the connection string** — duplicates the service account identity in configuration and lets the two drift.
- **A relay TLS block on the outbox** — a second TLS surface beside Npgsql's keywords and a precedence rule between them.
- **`VerifyFull` only** — fails for every direct private-IP connection to a per-instance CA.
- **An explicit opt-out key instead of host-based exemption** — needs configuration for the standard proxy patterns and is a switch that could disable verification for a remote host.
- **Host exemption by DNS resolution** — depends on the resolver at configuration time and lets a name that resolves to loopback today point elsewhere tomorrow.
- **Recycling the leader session before token expiry** — churns leadership every token lifetime, for no gain while the server checks at login only.
- **A relay-side refresh timer or per-outbox token cache** — duplicates ADR 0017 D5 and fetches more often than one cache per name.
- **A data source only when a token is set, `new NpgsqlConnection(string)` otherwise** — two open paths to test and keep in step. The data source also removes the throwaway connection `ClearStatsPool` needed.
- **Retrying a token fetch failure at startup** — differs from the unreachable-database rule and hides a misconfigured credential behind a slow start (Q1).
- **The Cloud SQL .NET connector or an in-process proxy, or automatic IAM authentication** — ephemeral client certificates and a new dependency, while manual mode covers direct and proxied paths.

## Consequences

- **No new package and no new third-party dependency.** `Outbox.PostgreSql` references Core's `ITokenProvider` only. `PackageGraphTests` keeps `Credentials.Google` and every `Google.Apis.*` package out of its closure. `AddPostgreSqlOutbox()` calls `AddTokenProviders()`, so it works without the Kafka or Google packages.
- **Core public surface** grows by `DatabaseOptions.PasswordTokenProvider` and `IOutboxStoreProvider.ValidateDatabase`, a default interface method. `RelayConfigurationValidator` calls it for each registered provider in the configuration stage. The default refuses `PasswordTokenProvider` naming the path, so third-party providers stay source- and binary-compatible. Core names no kind and no TLS rule.
- **New log event** 402 `GoogleCloudSqlTokenProviderReady` (Information), once per provider: credential type, IAM email and Cloud SQL user, never the token. Event 401 is reused through the shared source.
- Any package can supply a PostgreSQL password kind (AlloyDB, AWS RDS IAM, Azure Entra ID) by registering an `ITokenProviderFactory`, with no change to `Outbox.PostgreSql`. None ships now.
- The pool owner moves from Npgsql's global string-keyed pool to per-store data sources on every deployment, token or not. `PostgreSqlOutboxStoreProvider` becomes `IAsyncDisposable`.
- The hot path and allocation guard ceilings are unchanged. Token code runs only inside a physical open.
- Username from the principal is captured once per process, so a changed service account needs a restart. Deployments redeploy for that anyway.
- D4 relies on Cloud SQL checking the token at login only. If that changes, the session-loss path reconnects once per token lifetime.
- CI has no GCP access. `sqlservice.login` token acceptance, the user-name trim rule and `VerifyCA` against a real per-instance CA are proven only by the post-release forvox smoke on Cloud Run + Cloud SQL, which uses the runbook example unchanged. Integration tests use a fake kind against Testcontainers PostgreSQL.
- Hot reload of provider settings, CA files and connection strings stays unsupported.
