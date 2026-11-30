---
status: approved
createdAt: 2026-11-30T14:58:11Z
updatedAt: 2026-11-30T15:02:01Z
approvedAt: 2026-11-30T15:02:01Z
---

# Design: PostgreSQL token passwords for Cloud SQL IAM database authentication

**Spec ID:** 2026-11-30-cloudsql-iam-auth
**Requirements:** [requirements.md](./requirements.md)

## Overview

Three parts:

1. **Core:** `DatabaseOptions.PasswordTokenProvider` and one validation hook on `IOutboxStoreProvider` (default interface method). Core names no kind and no TLS rule.
2. **`Outbox.PostgreSql`:** config-stage validation (reference, `Password` conflict, TLS floor with local-host exception), and a per-outbox `PostgreSqlDataSources` that opens every physical connection through `NpgsqlDataSource` with a password callback reading the shared `CachedTokenProvider`. Session, validation and stats code keep their shape and deadlines.
3. **`Credentials.Google`:** kind `GoogleCloudSql` on the existing `IGoogleAccessTokenSource`, scope `sqlservice.login`, principal = Cloud SQL IAM DB user name.

Gate rulings (2026-11-30, journal): Q1 token failure at startup = startup failure, platform restarts (today's unreachable rule), documented in runbook. Q2 TLS via Npgsql keywords + floor (`VerifyCA`/`VerifyFull` with a token, refuse `Trust Server Certificate`, local host (Unix socket or loopback) exempt). Docs: direct private IP needs `VerifyCA` + instance server CA. CI uses fakes only; live forvox smoke non-blocking, post-release (Kafka spec precedent).

Hot path (`PostgreSqlOutboxSession` commands on an open connection, `DeliveryTerm`, destinations) untouched. Token code runs only inside a physical open.

## Code Reuse Analysis

### Existing Components to Leverage
- **`TokenProviderSection` / `CachedTokenProvider` (Core, ADR 0017 D2, D5):** `Contains(name)` for config validation, `Get(name)` for the one shared cache per name. Fresh token = completed `ValueTask`, no lock, no alloc. Single-flight, failure not cached, caller cancellation does not cancel the fetch. No change.
- **`TokenFailure.Describe`:** safe failure text (type, socket error, HTTP error/status). No change.
- **`AddTokenProviders()`:** idempotent, called by `AddPostgreSqlOutbox()` too.
- **`RelayOptionsBinder`:** binds new `DatabaseOptions.PasswordTokenProvider` with strict keys. No change.
- **`RelayConfigurationValidator.DatabaseReferences`:** gains one call to the provider hook. Same path style, same `OutboxRelay.` prefix via `RelayStartupValidator.Prefixed`.
- **`PostgreSqlConnectionStrings.ForSession/ForValidation/ForStats`:** unchanged. Output strings feed `NpgsqlDataSourceBuilder`.
- **`PostgreSqlOutboxStore.OpenAndRunAsync`:** keeps one wall-clock deadline for open + command. Its open step changes from `new NpgsqlConnection(string)` to the data source. Abandon/dispose logic unchanged.
- **`PostgreSqlErrors.Describe` / `IsServerRefusal`:** gain one case for the token exception. Rest unchanged.
- **`OutboxWorker` reachability loop, `/readyz`, events 104/105, `RelayStartupValidator` store stage:** unchanged. Token failures arrive as `OutboxDatabaseUnreachableException` / `OutboxStatsUnavailableException`.
- **`ApplicationDefaultAccessTokenSource`:** reused by `GoogleCloudSql`. Gains a default-scope parameter and an OAuth guard flag. `GoogleManagedKafka` passes today's values, so its behavior is unchanged.
- **`GoogleManagedKafkaTokenProviderFactory.Validate` rules:** moved to a shared internal helper, used by both kinds.
- **Test assets:** `TestContainer.PostgreSql`, `PostgreSqlFixture`, `Kafka/Security/TestCertificates` (generated CA), `TestUnsecuredJwtTokenProvider` pattern (test kind registered via `ITokenProviderFactory`), `LogSecrecyTests` / `CapturingLoggerProvider`, `CloudRunManagedKafkaExampleTests`, `PackageGraphTests.Google_dependencies_stay_in_credentials_google` (already includes `Outbox.PostgreSql`).

### Integration Points
- **`PostgreSqlOutboxServiceCollectionExtensions.AddPostgreSqlOutbox`:** calls `AddTokenProviders()`, registers the provider with `TokenProviderSection`.
- **`GoogleCredentialsServiceCollectionExtensions.AddGoogleCredentials`:** adds `GoogleCloudSqlTokenProviderFactory` (`TryAddEnumerable`).
- **`src/Pernix.OutboxRelay.Host/Program.cs`:** no change, already calls `AddPostgreSqlOutbox()` and `AddGoogleCredentials()`.
- **Dockerfile, slnx, `Directory.Packages.props`:** no change. No new package, no new dependency.

## Architecture

```mermaid
graph TD
    subgraph Core
        DO[DatabaseOptions<br/>+PasswordTokenProvider]
        RCV[RelayConfigurationValidator] -->|ValidateDatabase hook| ISP[[IOutboxStoreProvider]]
        TPS[TokenProviderSection] --> CTP[CachedTokenProvider<br/>one per name]
    end
    subgraph Outbox.PostgreSql
        PSP[PostgreSqlOutboxStoreProvider] -.implements.-> ISP
        PSP --> VAL[PostgreSqlPasswordTokenValidator<br/>reference, Password, TLS floor]
        VAL --> HOST[PostgreSqlHosts.AreLocal]
        PSP -->|CreateStore| DS[PostgreSqlDataSources<br/>session, validation, stats]
        DS --> PW[PostgreSqlPasswordCallback]
        PW --> CTP
        DS --> NDS[NpgsqlDataSource x3]
        ST[PostgreSqlOutboxStore / ValidatedOutboxStore] --> DS
    end
    subgraph Credentials.Google
        GCF[GoogleCloudSqlTokenProviderFactory<br/>Kind GoogleCloudSql]
        GCP[GoogleCloudSqlTokenProvider] --> SRC[ApplicationDefaultAccessTokenSource]
        GCF --> GCP
        GCP --> USR[GoogleCloudSqlUser.FromEmail]
    end
    TPS -->|Create| GCF
```

Composition rules:
- `Outbox.PostgreSql` → Core only. `Credentials.Google` → Core only. Neither knows the other.
- One `CachedTokenProvider` per `TokenProviders` name per process, shared by every outbox (and Kafka cluster) naming it.
- One `PostgreSqlDataSources` per outbox store. Three `NpgsqlDataSource`s, one per role, each built from today's derived connection string.

Physical open flow (token configured):

```mermaid
sequenceDiagram
    participant W as OutboxWorker / validator / stats loop
    participant O as OpenAndRunAsync (5 s deadline)
    participant D as PostgreSqlDataSources
    participant N as Npgsql
    participant P as PostgreSqlPasswordCallback
    participant C as CachedTokenProvider
    W->>O: open
    O->>D: GetAsync (completed after first build)
    alt Username unset, first open
        D->>C: GetTokenAsync (bounded 4 s)
        C-->>D: token.Principal → Username, build 3 data sources
    end
    O->>N: dataSource.CreateConnection().OpenAsync
    N->>P: passwordProviderAsync(builder, ct)
    P->>C: GetTokenAsync
    alt fresh
        C-->>P: completed ValueTask → Value (no alloc)
    else stale / fetching
        C-->>P: pending, awaited ≤ 4 s
    end
    P-->>N: password
    N->>N: startup + SCRAM/cleartext auth + TLS per SSL Mode
    O->>N: first command (SET batch / validate / stats)
    Note over P,O: fetch failure or 4 s bound → PostgreSqlPasswordTokenException → "token provider '<name>' failed (<Describe>)" → Unreachable / StatsUnavailable
```

### Modular Design Principles
- Validation (`PostgreSqlPasswordTokenValidator`), host classification (`PostgreSqlHosts`), connection creation (`PostgreSqlDataSources`) and the password callback (`PostgreSqlPasswordCallback`) are separate files, unit-testable without a database.
- Google DB user naming (`GoogleCloudSqlUser`) is a pure static function.

## Components and Interfaces

### C1. Core: `DatabaseOptions.PasswordTokenProvider` + provider hook
- **Purpose:** Req1 AC1-AC4.
- **Interfaces:**
  ```csharp
  public sealed class DatabaseOptions
  {
      public string? Provider { get; set; }
      public string? Connection { get; set; }
      public string? Table { get; set; }
      public string? PasswordTokenProvider { get; set; }   // new
  }

  public interface IOutboxStoreProvider
  {
      string Name { get; }
      IReadOnlySet<OrderingMode> SupportedModes { get; }
      IOutboxStore CreateStore(OutboxOptions options);

      // New. Config stage, no I/O. path = "Outboxes[<name>].Database". connectionString = resolved value or null.
      IReadOnlyList<string> ValidateDatabase(OutboxOptions outbox, string path, string? connectionString) =>
          string.IsNullOrWhiteSpace(outbox.Database?.PasswordTokenProvider)
              ? []
              : [$"{path}.PasswordTokenProvider: provider '{Name}' does not support PasswordTokenProvider"];
  }
  ```
- `RelayConfigurationValidator.DatabaseReferences`: when the provider is registered, append `provider.ValidateDatabase(...)`. Default interface method keeps third-party providers source- and binary-compatible (Req1 AC4 for free).
- Whitespace-only `PasswordTokenProvider` = unset (consistent with `DeadLetter.Destination` empty-means-off, lets an env var clear an SSM value).
- **Reuses:** binder, `HasValue`, path conventions.

### C2. `PostgreSqlPasswordTokenValidator` (`Outbox.PostgreSql`)
- **Purpose:** Req1 AC2-AC3, Req5 AC1-AC2, AC4, AC6-AC7. Called from `PostgreSqlOutboxStoreProvider.ValidateDatabase`.
- **Interface:** `internal static void Validate(string path, string tokenProvider, string? connectionString, TokenProviderSection tokenProviders, ICollection<string> failures)`.
- Rules, in order (no rule runs when `PasswordTokenProvider` unset):
  1. `!tokenProviders.Contains(name)` → `{path}.PasswordTokenProvider: token provider '<name>' is not defined in TokenProviders`.
  2. `connectionString` null → stop (Core already reports the missing string). Parse with `NpgsqlConnectionStringBuilder`. Parse failure → stop (`CreateStore` reports its sanitized `connection string is not valid` as today).
  3. `Password` or `Passfile` non-empty → `{path}.Connection: connection string sets <Password|Passfile>; remove it when PasswordTokenProvider is set`. Keyword only, never value.
  4. `PostgreSqlHosts.AreLocal(builder.Host)` false (C3):
     - `SslMode` not `VerifyCA`/`VerifyFull` → `{path}.Connection: SSL Mode must be VerifyCA or VerifyFull when PasswordTokenProvider is set and Host is not local`.
     - `TrustServerCertificate` true → `{path}.Connection: Trust Server Certificate is not allowed when PasswordTokenProvider is set and Host is not local`.
  5. `RootCertificate` set → `File.OpenRead` probe (open + dispose, no read) → failure `{path}.Connection: Root Certificate file does not exist or cannot be read`. Applies to remote and local hosts when a token is set (Req5 AC4). Path text names the setting, never file content.
- Without `PasswordTokenProvider`: none of the above runs (Req1 AC1, Req5 AC7).

### C3. `PostgreSqlHosts.AreLocal(string? hostList)`
- **Purpose:** Req5 AC6 classification. Pure, configured text only, no DNS.
- Split on `,`. Each entry trimmed. Empty list or null host → remote (Npgsql default host is not a local proof).
- Per entry:
  - Starts with `/` → local (Unix-domain socket directory, Npgsql connects to `<dir>/.s.PGSQL.<port>`).
  - Strip port: `[addr]:port` / `[addr]` → `addr`. Else exactly one `:` → part before it. Two or more `:` → whole entry (bare IPv6 literal).
  - `localhost` (`OrdinalIgnoreCase`) → local.
  - `IPAddress.TryParse` + `IPAddress.IsLoopback` → local (`127.0.0.0/8`, `::1`). IPv4-mapped `::ffff:127.0.0.1` → remote (not in the requirement, conservative).
  - Else remote.
- All entries local → local. Any remote → remote.

### C4. `PostgreSqlDataSources`
- **Purpose:** Req2 AC1-AC3, AC6. One per store, built in `CreateStore`.
- **Interface:**
  ```csharp
  internal sealed class PostgreSqlDataSources : IAsyncDisposable
  {
      ValueTask<NpgsqlDataSource> SessionAsync(CancellationToken ct);
      ValueTask<NpgsqlDataSource> ValidationAsync(CancellationToken ct);
      ValueTask<NpgsqlDataSource> StatsAsync(CancellationToken ct);
      void ClearStats();                       // replaces ClearStatsPool's throwaway NpgsqlConnection
      string ValidationConnectionString { get; } // DatabaseIdentity.Of fallback host, unchanged input
  }
  ```
- Built from the three strings of `PostgreSqlConnectionStrings` (unchanged forced settings, Req2 AC6).
- No token: three data sources built eagerly, no password callback. Getters return completed `ValueTask`s. Same connection strings, same pool settings, so behavior is as today (Req1 AC1). Single code path for both modes.
- Token set: each `NpgsqlDataSourceBuilder` gets `UsePasswordProvider(sync, async)` from C5.
  - `Username` set in the string → built eagerly.
  - `Username` unset → built lazily on first getter call: fetch token via the cached provider (bounded like C5), `Principal` non-empty → `Username = Principal`, build all three. Single-flight via `SemaphoreSlim`. Failure not cached, retried by the next open. Empty `Principal` → `PostgreSqlPasswordTokenException(name, reason: "reported no principal; set Username in the connection string")` (Req2 AC3, Req6 AC5).
  - Username captured once per process. A later principal change needs a restart (documented, R3).
- Lazy build runs inside `OpenAndRunAsync`'s deadline (C6), so it is bounded.
- Lifetime (R4 condition): built once per store in `CreateStore` (once per outbox per process). Session reopens, leadership terms, validation and stats reads reuse the same three `NpgsqlDataSource` instances. No data source or pool is created per term or per reopen. Lazy build (`Username` unset) builds once, then the getters return the cached instances.
- Disposal (R4 condition): `PostgreSqlDataSources` is owned by its store. `PostgreSqlOutboxStore` and `PostgreSqlValidatedOutboxStore` share it and do not dispose it themselves. `PostgreSqlOutboxStoreProvider` (DI singleton, becomes `IAsyncDisposable`) tracks every `PostgreSqlDataSources` it created and disposes them when the host's container disposes. Disposal closes the stats pool and any idle connection, so no pool outlives the host. Data sources hold at most one idle stats connection each.

### C5. `PostgreSqlPasswordCallback`
- **Purpose:** Req2 AC1, AC4, AC5, AC7, Req8 AC3.
- **Interfaces:** two delegates for `UsePasswordProvider`:
  - Async: `provider.GetTokenAsync(CancellationToken.None)` → if `IsCompletedSuccessfully` return `new ValueTask<string>(token.Value)` (no alloc, no lock). Else `SlowAsync`: `await vt.AsTask().WaitAsync(TokenFetchBound)`, wrap any exception (incl. `TimeoutException`) in `PostgreSqlPasswordTokenException(providerName, inner)`.
  - Sync: Npgsql requires both delegates. Relay only calls `OpenAsync`. Sync delegate returns a fresh cached value if completed, else throws `PostgreSqlPasswordTokenException(name, new NotSupportedException())`. Never blocks.
- `TokenFetchBound = PostgreSqlSessionSettings.Deadline - 1 s` (4 s). Fires before the 5 s open deadline, so a slow provider fails with a reason naming the provider (Req2 AC4), not the generic `deadline`. The shared fetch keeps running in `CachedTokenProvider`; the next open uses it.
- Npgsql invokes the callback only for a new physical connection, so pooled stats reuse never fetches (Req2 AC2).
- Each open reads the cache, so a rotated value reaches the next open (Req2 AC7, D5).

### C6. Store changes (`PostgreSqlOutboxStore`, `PostgreSqlValidatedOutboxStore`)
- **Purpose:** wire C4 in. Req3, Req4.
- `OpenAndRunAsync(Func<CancellationToken, ValueTask<NpgsqlDataSource>> source, ...)`: the in-flight open task becomes `OpenAsync(source)` = get data source, `CreateConnection()`, `OpenAsync(CancellationToken.None)`. Same single deadline, same abandon/dispose on timeout. The connection created inside is handed to the abandon path through a small holder so a late-completing open is still disposed.
- `ClearStatsPool()` → `dataSources.ClearStats()` (`NpgsqlDataSource.Clear()`). Standby path `NpgsqlConnection.ClearPool(connection)` unchanged (works on data source connections).
- `DatabaseIdentity.Of(..., dataSources.ValidationConnectionString)` unchanged input.
- No change to `PostgreSqlOutboxSession`, its keepalive SET batch, lock or loss logic. Session is never recycled for token expiry (Req3 AC1, D4). Loss → existing reopen, which calls the callback again (Req3 AC2, AC4).
- Token failure while a leader session is open touches nothing: the callback runs only on opens (Req3 AC3).

### C7. Failure text: `PostgreSqlPasswordTokenException` + `PostgreSqlErrors`
- **Purpose:** Req4, Req7 AC2-AC3.
- `internal sealed class PostgreSqlPasswordTokenException(string tokenProvider, string reason, Exception? inner)`. `Message` = `token provider '<name>' failed (<TokenFailure.Describe(inner)>)` or `token provider '<name>' <reason>`. Never includes token or inner `Message`.
- `PostgreSqlErrors.Describe`: walks the chain first for `PostgreSqlPasswordTokenException` and returns its `Message`. Else unchanged (type + SqlState/SocketError/timeout). Npgsql may wrap the callback exception, the walk handles both.
- `IsServerRefusal`: unchanged. Token exception has no `PostgresException` → not a refusal → `Unreachable` at validation (startup failure, Q1 ruling) and at runtime.
- Server rejection `28P01`/`28000`: runtime opens already map every failure to `Unreachable` (Req4 AC5). Startup validation keeps today's `could not be validated (28P01)` startup failure.

Resulting texts:

| Case | Text |
|---|---|
| Runtime open, provider fails | `Outboxes[<o>]: database unreachable (token provider '<p>' failed (HttpRequestException: ConnectionError))` (event 104, `/readyz` not ready) |
| Runtime open, provider slow | `... (token provider '<p>' failed (TimeoutException))` |
| No username | `... (token provider '<p>' reported no principal; set Username in the connection string)` |
| Stats | `OutboxStatsUnavailableException` with the same reason |
| Startup | `OutboxRelay.Outboxes[<o>]: database unreachable (token provider '<p>' failed (...))` → `StartupFailed`, process exits, platform restarts |

### C8. `PostgreSqlOutboxStoreProvider` + registration
- Ctors: `(RelayConfiguration)` kept public (empty `TokenProviderSection`, like `KafkaClusterSection`), new `(RelayConfiguration, TokenProviderSection)`.
- `ValidateDatabase` override: C2.
- `CreateStore`: builds `PostgreSqlDataSources` with `tokenProviders.Get(name)` when set, and registers it for disposal (C4). `Get` is safe here: config stage already proved the entry valid.
- `DisposeAsync`: disposes every tracked `PostgreSqlDataSources` once. Idempotent.
- `AddPostgreSqlOutbox()`: `services.AddTokenProviders()`, provider registered with a factory resolving both dependencies (Req1 AC5).

### C9. `Credentials.Google`: kind `GoogleCloudSql`
- **Purpose:** Req6.
- Files: `GoogleCloudSqlOptions` (`Principal`, `Scopes`, `DefaultScope = "https://www.googleapis.com/auth/sqlservice.login"`), `GoogleCloudSqlTokenProviderFactory` (`KindName = "GoogleCloudSql"`), `GoogleCloudSqlTokenProvider`, `GoogleCloudSqlUser`, `GoogleOptionsValidation` (shared `Principal`/`Scopes` rules, extracted from the Kafka factory, same texts).
- `ApplicationDefaultAccessTokenSource` ctor gains `string defaultScope` and `bool requireOAuthAccessToken`. Kafka factory passes `GoogleManagedKafkaOptions.DefaultScope`, `false` → identical behavior (Req6 AC8).
- OAuth guard (Req6 AC2): when `requireOAuthAccessToken` and the scoped credential's underlying is `ServiceAccountCredential { UseJwtAccessWithScopes: true }`, rewrap with `WithUseJwtAccessWithScopes(false)`. Scopes are always explicit (`CreateScoped`), so key-file ADC gets an OAuth token from the token endpoint, metadata server credentials get metadata tokens. Unit test pins both.
- `GoogleCloudSqlTokenProvider.GetTokenAsync`: `source.GetAsync` → email = `Principal` setting ?? `AccountEmail` → `AccessToken(access.AccessToken, access.ExpiresAt, GoogleCloudSqlUser.FromEmail(email))`. Email null → `Principal` null (Req6 AC5, C4 reports it).
- `GoogleCloudSqlUser.FromEmail`: trailing `.gserviceaccount.com` (`OrdinalIgnoreCase`) removed, else unchanged. `outbox-relay@proj.iam.gserviceaccount.com` → `outbox-relay@proj.iam`. `dev@example.com` → `dev@example.com`.
- Log: new event 402 `GoogleCloudSqlTokenProviderReady` (Information) once per provider: `Google token provider {TokenProvider} uses {CredentialType} as {Principal}, Cloud SQL user {DatabaseUser}` (Req6 AC7). Event 401 (expiry fallback) reused via the source.
- Registration: `AddGoogleCredentials()` adds the factory with `TryAddEnumerable` (Req6 AC1).

## Data Models

```
DatabaseOptions (Core, bound from OutboxRelay:Outboxes[i]:Database)
- Provider: string                 existing
- Connection: string               existing, names OutboxRelay:ConnectionStrings entry
- Table: string                    existing
- PasswordTokenProvider: string?   new, names OutboxRelay:TokenProviders entry

TokenProviders:<name> with Kind = GoogleCloudSql
- GoogleCloudSql.Principal: string?   IAM email override (same trim rule)
- GoogleCloudSql.Scopes: string[]?    default [https://www.googleapis.com/auth/sqlservice.login]

AccessToken from GoogleCloudSql
- Value: raw OAuth2 access token
- ExpiresAt: access token expiry
- Principal: Cloud SQL DB user name or null
```

Example (appsettings):

```json
{
  "OutboxRelay": {
    "ConnectionStrings": {
      "Main": "Host=10.20.0.3;Port=5432;Database=orders;SSL Mode=VerifyCA;Root Certificate=/etc/relay/cloudsql/server-ca.pem"
    },
    "TokenProviders": { "CloudSql": { "Kind": "GoogleCloudSql" } },
    "Outboxes": [
      { "Name": "Main", "Database": { "Provider": "PostgreSql", "Connection": "Main", "Table": "public.outbox", "PasswordTokenProvider": "CloudSql" } }
    ]
  }
}
```

The connection string carries no secret, so it can sit in config instead of a secret store.

## Error Handling

### Error Scenarios
1. **Config: provider name missing / `Password` set / weak `SSL Mode` on a remote host / `Trust Server Certificate` / unreadable `Root Certificate` / unsupported database provider.**
   - **Handling:** configuration stage, before any I/O (C1, C2).
   - **User Impact:** `StartupFailed` listing `OutboxRelay.Outboxes[<o>].Database.<key>: ...`. No value printed.
2. **Token fetch fails at startup validation.**
   - **Handling:** C5 → C7 → `OutboxDatabaseUnreachableException` → store stage failure.
   - **User Impact:** startup failure, process exits, Cloud Run restarts it (Q1 ruling). Runbook troubleshooting row.
3. **Token fetch fails or exceeds 4 s at runtime (session open).**
   - **Handling:** `Unreachable`, worker retries on `RetryInterval()`. Shared fetch continues.
   - **User Impact:** event 104 with provider + failure type, `/readyz` not ready, no leadership, rows stay pending. Recovery: event 105, leadership, delivery resumes. No restart.
4. **Token fetch fails during stats read.**
   - **Handling:** `OutboxStatsUnavailableException`, stats pool cleared.
   - **User Impact:** stats gauges stale/unavailable as for a connect failure.
5. **Token fetch fails while leader session open.**
   - **Handling:** nothing runs. Leader keeps delivering.
   - **User Impact:** none until the next physical open.
6. **Server rejects token (`28P01`/`28000`): IAM user missing, role not granted, wrong user name, stale token.**
   - **Handling:** runtime → `Unreachable (PostgresException 28P01)`. Startup → `could not be validated (28P01)`.
   - **User Impact:** runbook row: check IAM user exists, `roles/cloudsql.instanceUser`, `cloudsql.iam_authentication` flag, user name = trimmed SA email.
7. **TLS verification fails (wrong CA, `VerifyFull` against a per-instance CA on an IP).**
   - **Handling:** Npgsql throws during open → existing classification.
   - **User Impact:** runtime unreachable / startup failure with type only. Runbook row: use `VerifyCA` + instance server CA.
8. **No principal (gcloud user ADC, external account) and no `Username`.**
   - **Handling:** C4 → `PostgreSqlPasswordTokenException(..., "reported no principal; set Username ...")`.
   - **User Impact:** unreachable / startup failure naming `Username`. Fix: set `Username` or `GoogleCloudSql.Principal`.
9. **Server closes the session at token expiry (future Cloud SQL change).**
   - **Handling:** existing session loss → reopen with current token.
   - **User Impact:** one leadership blip, no loss.

## Testing Strategy

### Unit Testing
- **C1:** Core validator: provider without override + `PasswordTokenProvider` → `does not support` failure (Req1 AC4). Unset/whitespace → no failure. Binder accepts the key, unknown sibling still refused.
- **C2:** one test per failure (Req9 AC7): missing name, `Password` set, `Passfile` set, each weak `SSL Mode` (`Disable`, `Allow`, `Prefer`, `Require`, unset) on remote host, `Trust Server Certificate=true` remote, missing/unreadable `Root Certificate`. Each asserts path and that a sentinel password/file content is absent. No-token case: same weak strings produce no failure (Req5 AC7).
- **C3:** table from Req9 AC7: `/cloudsql/p:r:i`, `/var/run/postgresql`, `localhost`, `LOCALHOST`, `127.0.0.1`, `127.1.2.3`, `::1`, `[::1]`, `[::1]:5432`, `localhost:5433` local. `10.0.0.5`, `db.internal`, `128.0.0.1`, `::2`, `::ffff:127.0.0.1`, empty, null remote. `127.0.0.1,10.0.0.5` remote, `/tmp,localhost` local.
- **C5:** fresh token returns completed `ValueTask`, `GC.GetAllocatedBytesForCurrentThread` delta 0 across the call (Req8 AC3). Pending fetch beyond bound → `PostgreSqlPasswordTokenException` with `TimeoutException`. Bound is an internal seam, so the test uses a short bound instead of waiting 4 s. Provider exception → wrapped, `Message` excludes inner `Message` sentinel. Sync delegate never blocks.
- **Derived strings per opener (R4 condition):** `PostgreSqlDataSources` exposes (internal) the connection string fed to each `NpgsqlDataSourceBuilder`. Test pins, for session, validation and stats, token and non-token, that each equals `PostgreSqlConnectionStrings.ForSession/ForValidation/ForStats(configured[, outbox])` exactly: `Pooling=false` on session and validation, stats pool `MaxPoolSize=1`, `MinPoolSize=0`, `ConnectionIdleLifetime=60` and `Application Name=outbox-relay-stats:<outbox>` (ADR 0006), `Timeout`, `Command Timeout`, `Cancellation Timeout`, TCP keepalives, keepalive `Options` on stats, `Target Session Attributes` rule. Token variant differs only by `Username` when taken from the principal, never by `Password`.
- **Lifetime and disposal (R4 condition):** open, lose and reopen a session several times, run validation and stats reads, and assert the same three `NpgsqlDataSource` instances are used throughout (reference equality, build count 3, lazy path build count 1). Dispose the provider and assert every tracked data source is disposed (`CreateConnection` throws `ObjectDisposedException`) and a second dispose is a no-op.
- **C4:** `Username` from string wins. Unset → principal applied to all three data sources. Null principal → exception naming `Username`. Concurrent first opens → one fetch. Failure not cached.
- **C7:** `Describe` returns token reason through an `NpgsqlException` wrapper. `IsServerRefusal` false for it.
- **C9:** scope default and override, principal trim cases, `Principal` override (trimmed), null email → null principal, expiry passthrough, OAuth guard rewraps `UseJwtAccessWithScopes: true` and leaves `GoogleManagedKafka` source untouched, event 402 once without token text, factory `Validate` texts identical for both kinds. All without GCP (fake `IGoogleAccessTokenSource`, existing test seams).
- **Docs:** `CloudRunCloudSqlExampleTests` loads the runbook 2f `relay.env.yaml` block (C10) and passes configuration-stage validation with the image's registrations (Req10 AC3). Root certificate path check uses a temp file substituted for the mounted path, or the test writes the file at that path in a temp root (tasks pick).
- **Allocation:** existing `AllocationGuardTests` run unchanged, `AllocationCeilings` untouched (Req8 AC2). Acceptance gate (R4 condition), see Integration.
- **Package graph:** existing `Google_dependencies_stay_in_credentials_google` covers `Outbox.PostgreSql`. Add `Outbox_postgresql_depends_on_core_only` style assertion if not already present (Req6 AC9).

### Integration Testing
New `tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/TokenAuth/`:
- **Fixture:** `TestContainer.PostgreSql`, role `relay_token` (`LOGIN PASSWORD`, scram-sha-256 via default `pg_hba` host rule), grants per runbook section 3, outbox table V001. Test kind `TestPassword` (`ITokenProviderFactory` in test assembly): mutable value, principal, failure switch, delay, lifetime (short, e.g. 2 s, so the cache refreshes every ~1 s). Fetch counter.
- **Connect (Req9 AC2):** connection string without `Password` or `Username`, principal `relay_token`. Startup validation, leadership, delivery, stats all succeed. Fetch count ≥ 1.
- **Rotation (Req9 AC3):** deliver, `ALTER ROLE relay_token PASSWORD '<new>'`, switch fake value, assert leader keeps delivering on the old session, `pg_terminate_backend` the session pid, assert reopen succeeds with new value, leadership regained, every inserted row delivered at least once.
- **Failure/recovery (Req9 AC4):** fail the fake, terminate session, assert event 104 with provider name, `/readyz` 503, leader gauge 0. Clear failure, assert 105, leadership, delivery. Same process.
- **Stale token (Req9 AC5):** change role password but keep fake on old value, terminate session → unreachable `28P01`. Switch fake → recovery.
- **Slow provider (Req9 AC9):** delay > 4 s, terminate session → open fails within deadline with `TimeoutException` reason. Next attempt after fetch completes succeeds.
- **TLS (Req9 AC6):** container with `ssl=on`, server cert + key from `TestCertificates` CA (SAN: `localhost`, `127.0.0.1`, container hostname), files copied with `0600` owned by `postgres`. `SSL Mode=VerifyFull;Root Certificate=<ca.pem>` connects. Cert from a second CA fails (unreachable / startup failure). Loopback is local, so this proves Npgsql verification itself; the floor is proven by C2/C3 unit tests.
- **Log secrecy (Req7 AC4, Req9):** `CapturingLoggerProvider` across connect + rotation + failure + recovery. Assert no fake token value (old, new) appears in any log line or exception text.
- **No token regression (Req1 AC1), acceptance gate (R4 condition):** the full existing PostgreSQL integration suite (`tests/Pernix.OutboxRelay.Integration.Tests/PostgreSql/`, plus leadership, stats, health and startup suites that open PostgreSQL) and `AllocationGuardTests` run unchanged (no test edits, no ceiling edits) and green on the non-token data source path. The spec does not close otherwise.

### End-to-End Testing
- None in CI (gate ruling, Kafka precedent). Post-release forvox smoke on Cloud Run + Cloud SQL uses the C10 example unchanged, non-blocking, outside this spec.

### C10. Docs content (pinned so the smoke is config-only)
- **`docs/configuration.md`:** `Database.PasswordTokenProvider` row, username rule, TLS floor + local-host definition (C3 wording), failure texts (C2, C7), `GoogleCloudSql` under Token providers (`Principal`, `Scopes`, trim rule, event 402). Cloud SQL TLS note: direct private IP needs `SSL Mode=VerifyCA` + instance server CA as `Root Certificate` because the server certificate name does not match an IP, so `VerifyFull` fails. CAS-based server CA with the instance DNS name can use `VerifyFull`. Auth Proxy / Connector path uses the local-host exception.
- **`docs/runbook.md` new section 2f "Cloud Run + Cloud SQL (IAM database authentication)"**, after 2e, combined with 2e (forvox runs both):
  - Prerequisites: instance flag `cloudsql.iam_authentication=on`. IAM DB user `gcloud sql users create outbox-relay@<project>.iam --instance=<instance> --type=cloud_iam_service_account`. Service account roles `roles/cloudsql.instanceUser` (+ `roles/cloudsql.client` for the proxy/connector paths). Section 3 grants to `"outbox-relay@<project>.iam"`. Direct connection or Auth Proxy (a TCP tunnel keeps session advisory locks), no Managed Connection Pooling or PgBouncer. Server CA: `gcloud sql instances describe <instance> --format='value(serverCaCert.cert)' > server-ca.pem`, stored in Secret Manager.
  - Deploy: as 2e plus `--set-secrets=/etc/relay/cloudsql/server-ca.pem=<server-ca-secret>:latest` and network reaching the instance private IP. No connection string secret.
  - `relay.env.yaml`: 2e block plus:
    ```yaml
    OutboxRelay__ConnectionStrings__Main: "Host=<private-ip>;Port=5432;Database=<db>;SSL Mode=VerifyCA;Root Certificate=/etc/relay/cloudsql/server-ca.pem"
    OutboxRelay__TokenProviders__CloudSql__Kind: "GoogleCloudSql"
    OutboxRelay__Outboxes__0__Database__PasswordTokenProvider: "CloudSql"
    ```
    `CloudRunCloudSqlExampleTests` validates it.
  - Proxy variants: Cloud Run Cloud SQL connection (`--add-cloudsql-instances=<project>:<region>:<instance>`, `Host=/cloudsql/<project>:<region>:<instance>`), Auth Proxy sidecar without `--auto-iam-authn` on `127.0.0.1:5432` (`Host=127.0.0.1`). Both local, no `SSL Mode` requirement.
  - Startup rule: token fetch failure at start = startup failure, Cloud Run restarts the container. After start, failures recover without restart.
  - Session note: leader session outlives token expiry (Cloud SQL checks at login only). Username captured once per process, so changing the service account needs a redeploy (it does anyway).
  - Troubleshooting rows: scenarios 2, 3, 6, 7, 8 above.
- **ADR 0018** "PostgreSQL password from a named token provider": records D1-D6 and C3 detection rule.

## Risks

- **R1.** No GCP in CI. `sqlservice.login` token acceptance, trim rule and `VerifyCA` against a real per-instance CA are proven only by the forvox smoke. Mitigation: rules sourced from Cloud SQL docs, isolated in `GoogleCloudSqlUser` and C10.
- **R2.** D4 relies on Cloud SQL checking the token at login only. If that changes, scenario 9 covers it with one reconnect per token lifetime.
- **R3.** Username captured once per process when taken from the principal. Acceptable: the identity is the deployment's service account.
- **R4.** Moving every opener to `NpgsqlDataSource` (also without a token) changes the pool owner from Npgsql's global string-keyed pool to a per-store data source. Gains: no throwaway connection in `ClearStatsPool`, one path for both modes. Accepted at the design gate with these constraints:
  - Data sources keep today's derived connection strings exactly: `Pooling=false` on session and validation, the per-outbox stats pool of ADR 0006, timeouts, keepalives (C4, pinned by the derived-strings unit test).
  - Data sources are built once per store and disposed with the store and host. No pool leaks across leadership terms or reopens (C4, C8, lifetime and disposal unit test).
  - The full existing PostgreSQL integration suite and `AllocationGuardTests` run unchanged and green on the non-token path (acceptance gate, Integration Testing).

## Links

- ADRs: [0003](../../adr/0003-leadership-by-postgresql-session-advisory-lock.md), [0005](../../adr/0005-allocation-conscious-hot-path.md), [0012](../../adr/0012-lean-hosting-and-role-named-provider-packages.md), [0017](../../adr/0017-kafka-security-block-and-core-token-providers.md), 0018 (new, this spec).
- Related specs: [2026-11-30-kafka-oauthbearer-auth](../2026-11-30-kafka-oauthbearer-auth/).
- Docs: [configuration.md](../../configuration.md), [runbook.md](../../runbook.md).
