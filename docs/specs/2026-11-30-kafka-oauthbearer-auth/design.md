---
status: approved
createdAt: 2026-11-30T09:50:00Z
updatedAt: 2026-11-30T09:51:22Z
approvedAt: 2026-11-30T09:51:22Z
---

# Design: Kafka authentication (SASL_SSL, OAUTHBEARER, pluggable token providers)

**Spec ID:** 2026-11-30-kafka-oauthbearer-auth
**Requirements:** [requirements.md](./requirements.md)

## Overview

Three parts:

1. **Core:** token provider contract (`ITokenProvider`, `ITokenProviderFactory`, `AccessToken`), the `OutboxRelay:TokenProviders` section (`TokenProviderSection`), and one shared cache wrapper (`CachedTokenProvider`). Core names no kind.
2. **`Destination.Kafka`:** `Security` block on `KafkaClusterOptions`, `KafkaCredentials` section, a security plan built once per cluster, and `KafkaOAuthBearerRefresher` attached to both the `Nanov.Kafka` raw producer and the stock admin client.
3. **`Pernix.OutboxRelay.Credentials.Google`:** kind `GoogleManagedKafka`. It gets an access token from ADC and wraps it in the GCP Managed Kafka OAUTHBEARER format.

Gate rulings (2026-11-30, journal): Q1 package name `Pernix.OutboxRelay.Credentials.Google` accepted. Q2 Core-owned named `OutboxRelay:TokenProviders` accepted, P24b reuses it. Q3 CI uses fakes only. The live smoke against forvox Managed Kafka is non-blocking, post-release, arranged outside this spec. Docs carry a copy-paste Cloud Run env-var example so that smoke is config-only (C10).

Send hot path (`KafkaRawProducer.Produce`, delivery report crossing, `KafkaDestination.SendAsync`) is untouched.

## Code Reuse Analysis

### Existing Components to Leverage
- **`RelayOptionsBinder.BindSection<T>`**: binds `Security`, `KafkaCredentials` entries, `TokenProviders` kind settings. It already gives strict keys, case-insensitive enums with value-free "must be one of" text, nested sections and scalar arrays. No binder change.
- **`IRelaySectionValidator` + `RelayStartupValidator`**: `TokenProviderSection` and `KafkaCredentialSection` report through it, in the configuration stage, before any destination probe. No change to `RelayStartupValidator`.
- **`KafkaClusterSection` pattern / `HttpCredentialSection` pattern**: bind once in the constructor, store immutable dictionary + failures. `KafkaCredentialSection` copies `HttpCredentialSection` shape (Username, Password only).
- **`DestinationFactoryResolver` / `IDestinationFactory` shape**: `ITokenProviderFactory` mirrors it (`Kind` ↔ `Transport`, `Validate`, `Create`). Duplicate-kind registration throws like duplicate transport.
- **`DestinationOptions` own-setting convention** (`Transport: Kafka` + `Kafka: {...}`): token provider entries use `Kind: X` + `X: {...}`.
- **`OAuth2TokenCache` (Http)**: pattern reused (single-flight `SemaphoreSlim`, `Volatile` current token, `TimeProvider`, `Describe(Exception)` that keeps exception type and socket error only). Code is not shared and Http is unchanged (NG8). `CachedTokenProvider` is a fresh, smaller Core type.
- **`KafkaClientSettings.Build`**: gains one step (security keys) between `bootstrap.servers` and the forced set. Same keys go to producer and admin.
- **`KafkaDestinationFactory.OnClientLog` / `OnClientError`**: unchanged. librdkafka auth errors and the refresh-failure reason go out as today (events 201, 202).
- **`KafkaDestination.DisposeClientAsync`**: unchanged. The refresher is detached before it runs.
- **`KafkaFixture`**: template for a new `SecureKafkaFixture` (same image `apache/kafka:4.3.1`, same startup-script trick for advertised listeners).
- **`LogSecrecyTests` / `CapturingLoggerProvider`**: reused for Req7 AC4.

### Integration Points
- **`OutboxRelayCoreServiceCollectionExtensions.AddOutboxRelayCore`**: calls new `AddTokenProviders()`.
- **`KafkaDestinationServiceCollectionExtensions.AddKafkaDestination`**: registers `KafkaCredentialSection`, calls `AddTokenProviders()` (idempotent), and wires both into `KafkaClusterSection`.
- **`src/Pernix.OutboxRelay.Host/Program.cs`**: `...AddKafkaDestination().AddHttpDestination().AddGoogleCredentials()`.
- **`Dockerfile`**: one more `COPY` of the new csproj before restore. Base image `mcr.microsoft.com/dotnet/aspnet:10.0` already ships `ca-certificates`.
- **`OutboxRelay.slnx`**, `Directory.Packages.props` (`Google.Apis.Auth`), `InternalsVisibleTo` for unit tests.

## Architecture

```mermaid
graph TD
    subgraph Core
        TPS[TokenProviderSection<br/>OutboxRelay:TokenProviders]
        CTP[CachedTokenProvider]
        ITP[[ITokenProvider]]
        ITPF[[ITokenProviderFactory]]
        TPS -->|Create per name, wraps| CTP
        CTP --> ITP
        TPS --> ITPF
    end
    subgraph Credentials.Google
        GF[GoogleManagedKafkaTokenProviderFactory<br/>Kind GoogleManagedKafka] -.implements.-> ITPF
        GP[GoogleManagedKafkaTokenProvider] -.implements.-> ITP
        SRC[ApplicationDefaultAccessTokenSource<br/>Google.Apis.Auth ADC]
        ENC[GoogleManagedKafkaToken.Encode]
        GF --> GP --> SRC
        GP --> ENC
    end
    subgraph Destination.Kafka
        KCS[KafkaClusterSection] --> SEC[KafkaSecurityPlan]
        KCR[KafkaCredentialSection<br/>OutboxRelay:KafkaCredentials] --> SEC
        TPS --> SEC
        SEC --> KCSET[KafkaClientSettings]
        KCSET --> RP[Nanov RawProducer]
        KCSET --> AC[Confluent AdminClient]
        REF[KafkaOAuthBearerRefresher] --> RP
        REF --> AC
        REF --> CTP
    end
```

Composition rules:
- `Credentials.Google` → Core only. `Destination.Kafka` → Core only. Neither knows the other. Kafka sees `ITokenProvider`, Google sees nothing of Kafka.
- One `CachedTokenProvider` per `TokenProviders` name per process. Every cluster, producer, dead-letter producer and admin client naming it shares one cache and one ADC credential.

OAUTHBEARER refresh flow:

```mermaid
sequenceDiagram
    participant L as librdkafka (poll thread)
    participant R as KafkaOAuthBearerRefresher
    participant C as CachedTokenProvider
    participant G as GoogleManagedKafkaTokenProvider
    L->>R: refresh callback(client, config)
    R->>C: GetTokenAsync(ct)
    alt cached and fresh
        C-->>R: completed ValueTask(token)
        R->>L: OAuthBearerSetToken(value, expiryMs, principal) inline
    else stale
        C-->>R: pending ValueTask
        R-->>L: return (poll thread free)
        C->>G: FetchAsync (single-flight)
        G-->>C: AccessToken
        C-->>R: completion (thread pool)
        R->>L: OAuthBearerSetToken under lock, if not detached
    end
    Note over R,L: fetch fails → OAuthBearerSetTokenFailure("token provider 'gcp': HttpRequestException: ConnectionRefused") + KafkaTokenRefreshFailed (205). librdkafka retries the refresh.
```

### Modular Design Principles
- Validation (`KafkaSecurityValidator`), key mapping (`KafkaSecurityPlan`), and refresh (`KafkaOAuthBearerRefresher`) are separate files. Each is unit-testable without a broker.
- Google format encoding (`GoogleManagedKafkaToken`) is a pure static function, separate from credential acquisition (`IGoogleAccessTokenSource`). P24b adds a kind that reuses the source and skips the encoder (Req6 AC9).

## Components and Interfaces

### C1. Core token contract (`src/Pernix.OutboxRelay.Core/Abstractions/`)
- **Purpose:** cloud- and transport-neutral bearer token source (Req3 AC1, AC6).
- **Interfaces:**
  ```csharp
  public readonly record struct AccessToken(string Value, DateTimeOffset ExpiresAt, string? Principal)
  {
      public override string ToString() => "AccessToken"; // record default would print Value
  }

  public interface ITokenProvider
  {
      ValueTask<AccessToken> GetTokenAsync(CancellationToken cancellationToken);
  }

  public interface ITokenProviderFactory
  {
      string Kind { get; }
      // settings = OutboxRelay:TokenProviders:<name>:<Kind> (may not exist). path = "TokenProviders[<name>].<Kind>".
      IReadOnlyList<string> Validate(IConfigurationSection settings, string path);
      // Called after Validate returned no failures. No network I/O.
      ITokenProvider Create(string name, IConfigurationSection settings);
  }
  ```
- Fetch failure contract: `GetTokenAsync` throws. Exception message SHALL be secret-free. Consumers log only `CachedTokenProvider.Describe(exception)` (type + socket error / HTTP status), never `Message`, so a third-party exception with a token in its text cannot leak (Req7 AC1, AC2).
- **Dependencies:** `Microsoft.Extensions.Configuration.Abstractions` (already in Core).
- **Reuses:** `IDestinationFactory` shape.

### C2. `TokenProviderSection` (`src/Pernix.OutboxRelay.Core/Configuration/TokenProviderSection.cs`)
- **Purpose:** binds `OutboxRelay:TokenProviders`, validates kinds, hands out one cached provider per name (Req3 AC3-AC5, AC7).
- **Interfaces:**
  ```csharp
  public sealed class TokenProviderSection : IRelaySectionValidator, IAsyncDisposable
  {
      public const string Key = "TokenProviders";
      public TokenProviderSection(RelayConfiguration configuration, IEnumerable<ITokenProviderFactory> factories, TimeProvider time);
      public IReadOnlyList<string> Validate(IConfiguration section);   // stored failures
      public bool Contains(string name);                               // entry exists (valid or not)
      public ITokenProvider Get(string name);                          // lazy Create + CachedTokenProvider; throws if not Contains or invalid
  }
  public static class TokenProviderServiceCollectionExtensions
  {
      public static IServiceCollection AddTokenProviders(this IServiceCollection services); // TryAdd section + TryAddEnumerable validator
  }
  ```
- **Binding rules** (constructor, never throws):
  - Each child of `TokenProviders` is one entry. Names case-insensitive (dictionary `OrdinalIgnoreCase`).
  - Allowed keys per entry: `Kind`, and a child named exactly like the `Kind` value (case-insensitive). Anything else → `TokenProviders[<name>]: unknown setting '<key>'`.
  - `Kind` missing → `TokenProviders[<name>].Kind: required`.
  - `Kind` not registered → `TokenProviders[<name>].Kind: token provider kind '<kind>' is not registered` (Req3 AC4). Kind value is config text, not a secret, so it is echoed like `Transport` today.
  - Two factories with one `Kind` → `InvalidOperationException` at construction (same as duplicate transport).
  - Otherwise failures from `factory.Validate(entry.GetSection(kind), $"TokenProviders[{name}].{kind}")`.
- Unused entries are validated but never created, so they cost nothing at run time (Req3 AC7).
- `DisposeAsync` disposes created providers that implement `IDisposable`/`IAsyncDisposable` (Google source holds an `HttpClient`).
- Registered by `AddOutboxRelayCore()`, and again idempotently by `AddKafkaDestination()` and `AddGoogleCredentials()` so each works standalone (ADR 0012 D3).

### C3. `CachedTokenProvider` (`src/Pernix.OutboxRelay.Core/Configuration/CachedTokenProvider.cs`, internal)
- **Purpose:** single-flight + cache + refresh margin for every kind (Req3 AC5). Kinds implement only the fetch.
- **Behavior:**
  - Fresh token: `ExpiresAt - now > margin`. Returns a completed `ValueTask` with no allocation and no lock.
  - Stale: one `SemaphoreSlim(1,1)` fetch. Concurrent callers await the same fetch, re-check after acquiring, and do not double-fetch.
  - `margin = min(RefreshMargin, lifetime / 2)`, where `RefreshMargin = 5 min` and `lifetime = ExpiresAt - fetchedAt`. The half-lifetime cap keeps 15 s test tokens usable.
  - A fetched token already inside its margin (lifetime ≤ 0) counts as a failure: `InvalidOperationException("token provider returned an expired token")`.
  - Fetch failure is not cached. The next call retries. The exception propagates to the caller.
  - Caller cancellation cancels only that caller's wait. The fetch itself runs under a provider-owned token, cancelled on dispose, so one cancelled waiter does not fail the others.
- `internal static string Describe(Exception)`: type name + `SocketError` or `HttpRequestError` or HTTP status. Logic is copied from `OAuth2TokenCache.Describe` (kept separate per NG8). Public as `TokenFailure.Describe` so `Destination.Kafka` and P24b use one rule.

### C4. Kafka security config (`src/Pernix.OutboxRelay.Destination.Kafka/`)
- **Purpose:** Req1, Req2, Req4 AC1-AC3, Req5.
- **Model** (bound by `RelayOptionsBinder`, strict):
  ```csharp
  internal sealed class KafkaClusterOptions
  {
      public string? BootstrapServers { get; set; }
      public Dictionary<string, string> Producer { get; set; } = new(StringComparer.Ordinal);
      public KafkaSecurityOptions? Security { get; set; }              // new
  }
  internal sealed class KafkaSecurityOptions { public KafkaSecurityProtocol? Protocol { get; set; } public KafkaSaslOptions? Sasl { get; set; } public KafkaTlsOptions? Tls { get; set; } }
  internal sealed class KafkaSaslOptions { public KafkaSaslMechanism? Mechanism { get; set; } public string? TokenProvider { get; set; } public string? Credential { get; set; } }
  internal sealed class KafkaTlsOptions { public string? CaFile { get; set; } }
  internal enum KafkaSecurityProtocol { Plaintext, Ssl, SaslPlaintext, SaslSsl }
  internal enum KafkaSaslMechanism { Plain, ScramSha256, ScramSha512, OAuthBearer }
  internal sealed class KafkaCredential { public string? Username { get; set; } public string? Password { get; set; } }
  ```
- **`KafkaCredentialSection`** (`OutboxRelay:KafkaCredentials:<name>`): copy of `HttpCredentialSection`, `IRelaySectionValidator` (Req5 AC2, AC5).
- **`KafkaSecurityValidator.Validate(cluster, path, credentials, tokenProviders, failures)`**: called from the `KafkaClusterSection` constructor for every cluster, used or not (same as binding failures today). Paths are `KafkaClusters[<name>].Security...`. Rules:

  | Rule | Failure text (path: …) | Req |
  |---|---|---|
  | `Security` present, `Protocol` missing | `.Security.Protocol: required` | 1.2 |
  | SASL protocol, `Sasl.Mechanism` missing | `.Security.Sasl.Mechanism: required when Protocol is <p>` | 1.3 |
  | `Plaintext`/`Ssl` with `Sasl` | `.Security.Sasl: not allowed when Protocol is <p>` | 1.4 |
  | `Plaintext`/`SaslPlaintext` with `Tls` | `.Security.Tls: not allowed when Protocol is <p>` | 1.5 |
  | `Producer` key owned (incl. alias) | `.Producer.<key>: set by Security; remove it` | 1.6 |
  | `OAuthBearer`, `TokenProvider` missing | `.Security.Sasl.TokenProvider: required when Mechanism is OAuthBearer` | 4.1 |
  | `TokenProvider` not in `TokenProviders` | `.Security.Sasl.TokenProvider: token provider '<n>' is not defined in TokenProviders` | 4.2 |
  | non-OAuthBearer with `TokenProvider` | `.Security.Sasl.TokenProvider: only allowed when Mechanism is OAuthBearer` | 4.3 |
  | Plain/Scram, `Credential` missing | `.Security.Sasl.Credential: required when Mechanism is <m>` | 5.1 |
  | `Credential` not in `KafkaCredentials`, or lacks Username/Password | `.Security.Sasl.Credential: credential '<n>' is not defined in KafkaCredentials` / `...: credential '<n>' has no Password` | 5.3 |
  | OAuthBearer with `Credential` | `.Security.Sasl.Credential: not allowed when Mechanism is OAuthBearer` | 5.4 |
  | `CaFile` missing/unreadable | `.Security.Tls.CaFile: file does not exist or cannot be read` | 2.4 |

  Names of providers and credentials are echoed (config identifiers, not secrets). Values of `Password`, `Producer` entries and file contents never are. `CaFile` check: `File.OpenRead` + dispose. Contents are not parsed (librdkafka parses at client build, and a parse failure surfaces as today's sanitized `InvalidConfiguration` probe failure).
- **Owned keys** (`KafkaSecurityPlan.OwnedKeys`, checked when `Security` is present, ordinal, after alias rewrite):
  `security.protocol`, `sasl.mechanism`, `sasl.mechanisms` (alias), `sasl.username`, `sasl.password`, `sasl.oauthbearer.config`, `sasl.oauthbearer.method`, `sasl.oauthbearer.client.id`, `sasl.oauthbearer.client.secret`, `sasl.oauthbearer.scope`, `sasl.oauthbearer.token.endpoint.url`, `sasl.oauthbearer.extensions`, and every other `sasl.oauthbearer.` key by prefix, `enable.sasl.oauthbearer.unsecure.jwt`, `ssl.ca.location`, `ssl.ca.pem`, `ssl.ca.certificate.stores`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`.
  Not owned, so they pass through: `ssl.certificate.*`, `ssl.key.*`, `ssl.keystore.*` (mTLS, NG4), `ssl.cipher.suites`, `ssl.curves.list`, `sasl.kerberos.*`, `https.*`, everything else.
- **`KafkaSecurityPlan`** (built once per cluster in `KafkaClusterSection` after validation passes, immutable):
  ```csharp
  internal sealed class KafkaSecurityPlan
  {
      public IReadOnlyList<KeyValuePair<string, string>> Keys { get; }   // applied to producer and admin
      public KafkaOAuthBearer? OAuthBearer { get; }
  }
  internal sealed record KafkaOAuthBearer(string Cluster, string ProviderName, ITokenProvider Provider);
  ```
  Mapping:

  | Config | librdkafka keys |
  |---|---|
  | `Protocol` | `security.protocol` = `plaintext`/`ssl`/`sasl_plaintext`/`sasl_ssl` |
  | `Mechanism` | `sasl.mechanism` = `PLAIN`/`SCRAM-SHA-256`/`SCRAM-SHA-512`/`OAUTHBEARER` |
  | Plain/Scram `Credential` | `sasl.username`, `sasl.password` from `KafkaCredentials` |
  | OAuthBearer | `sasl.oauthbearer.method=default`, `enable.sasl.oauthbearer.unsecure.jwt=false` + refresh handler (C5) |
  | TLS protocols | `enable.ssl.certificate.verification=true`, `ssl.endpoint.identification.algorithm=https` |
  | TLS, `CaFile` unset | `ssl.ca.location=probe` (librdkafka probes standard system CA paths. Explicit so the statically linked redist does not depend on OpenSSL default paths. Req2 AC2) |
  | TLS, `CaFile` set | `ssl.ca.location=<CaFile>` |
  | `Security` absent | nothing (Req1 AC1) |
- `KafkaClientSettings.Build(cluster, plan, mode)`: Producer entries → `bootstrap.servers` → `plan.Keys` (producer and admin) → forced set. `KafkaClientSettings` gains `OAuthBearer`. Dead-letter producers use the same `Build` path, so Req1 AC9 holds without new code.
- `ResolvedDestination` carries the plan. `KafkaDestinationFactory` gets it from `KafkaClusterSection.TryGet`.

### C5. `KafkaOAuthBearerRefresher` (`src/Pernix.OutboxRelay.Destination.Kafka/KafkaOAuthBearerRefresher.cs`)
- **Purpose:** Req4 AC4-AC10. One instance per Kafka client handle (each producer, each admin client).
- **Interfaces:**
  ```csharp
  internal sealed class KafkaOAuthBearerRefresher(KafkaOAuthBearer source, ILogger logger) : IDisposable
  {
      internal interface ISink { void Set(string value, long lifetimeMs, string principal); void Fail(string reason); }
      public void Refresh(ISink sink);   // librdkafka callback body; never blocks, never throws
      public void Dispose();             // detach: no Set/Fail after return; cancels nothing shared
  }
  ```
  Two sinks adapt the two client families: `NanovSink(Nk.IClient)` → `Nk.ClientExtensions.OAuthBearerSetToken/SetTokenFailure`, and `ConfluentSink(Confluent.Kafka.IClient)` → `Confluent.Kafka.ClientExtensions.OAuthBearerSetToken/SetTokenFailure`. A sink is created once per client on its first callback and reused.
- **Refresh algorithm:**
  1. `var pending = source.Provider.GetTokenAsync(detachToken)`.
  2. `pending.IsCompletedSuccessfully` → `Deliver(sink, pending.Result)` inline. Poll-thread work = cache read + one native call (Req4 AC6: bound is "no wait at all").
  3. Otherwise `_ = CompleteAsync(pending, sink)` → await on thread pool → `Deliver` or `Fail`.
  4. `Deliver`/`Fail` take `gate` lock and return if `detached`. Inside the lock: `lifetimeMs = ExpiresAt.ToUnixTimeMilliseconds()`, `principal = token.Principal ?? source.ProviderName` (Req4 AC4 fallback; librdkafka needs a non-empty principal, and the broker derives identity from the token anyway). Extensions are `null`.
  5. A native set that throws (librdkafka rejects an expired lifetime or bad principal) is handled as failure.
  6. Failure: `reason = $"token provider '{ProviderName}': {TokenFailure.Describe(ex)}"` → `sink.Fail(reason)` + `logger.KafkaTokenRefreshFailed(cluster, providerName, describe)` (event **205**, Warning). librdkafka re-invokes the callback after its retry delay (Req4 AC7).
  7. `Dispose` takes `gate`, sets `detached`, cancels `detachToken` (the waiter only, not the shared fetch). After return no native call happens (Req4 AC10).
- **Wiring:**
  - `KafkaDestinationFactory.BuildProducer(ProducerConfig, KafkaOAuthBearer?, ILogger, Action<Error>, KafkaReportHandler)`: if OAuth, `builder.SetOAuthBearerTokenRefreshHandler((client, _) => refresher.Refresh(sink ??= new NanovSink(client)))`. `KafkaRawProducer` gains an owned `IDisposable? refresher`. `Dispose()` = `refresher?.Dispose(); raw.Dispose();`. The producer-factory test seam delegate gains the `KafkaOAuthBearer?` parameter. Existing test lambdas change mechanically.
  - `KafkaDestination.DescribeAsync`: same handler on `AdminClientBuilder`. `finally { refresher?.Dispose(); await DisposeClientAsync(admin); }`.
- **Behavior under failure:** no new `DeliveryResult` path. Sends queue in librdkafka while unauthenticated. `None` times out at `SendBound` → `DestinationFault`. `PerKey`/`Strict` wait (Req4 AC8). A later successful refresh lets librdkafka reconnect with no producer rebuild (Req4 AC9). At startup the probe `DescribeAsync` fails with today's `describe timed out` text. Event 205 in the same log names the cause.
- **Log:** `KafkaLog` adds `[LoggerMessage(EventId = 205, Level = Warning, Message = "Kafka token refresh for cluster {Cluster} via token provider {TokenProvider} failed: {Failure}")]`.

### C6. `Pernix.OutboxRelay.Credentials.Google` (`src/Pernix.OutboxRelay.Credentials.Google/`)
- **Purpose:** Req6.
- **Files:**
  - `Pernix.OutboxRelay.Credentials.Google.csproj`: imports `RelayPackage.props`. `PackageTags` `$(PackageTags);google;gcp`. References Core and `Google.Apis.Auth` (central version, exact pin, a release at least 2 weeks old at implementation time). No `FrameworkReference` to AspNetCore.
  - `GoogleCredentialsServiceCollectionExtensions.cs`: `AddGoogleCredentials(this IServiceCollection)` and `AddGoogleCredentials<TBuilder>(this TBuilder) where TBuilder : IHostApplicationBuilder`. Calls `AddTokenProviders()` and `TryAddEnumerable(ITokenProviderFactory → GoogleManagedKafkaTokenProviderFactory)` (Req6 AC3).
  - `GoogleManagedKafkaOptions.cs`: `string? Principal`, `string[]? Scopes`.
  - `GoogleManagedKafkaTokenProviderFactory.cs`: `Kind = "GoogleManagedKafka"`. `Validate` binds options strictly. `Scopes` entries must be non-empty absolute `https` URIs. `Principal` must be non-empty when set. `Create` builds the provider over `ApplicationDefaultAccessTokenSource`.
  - `IGoogleAccessTokenSource.cs` (internal): `ValueTask<GoogleAccessToken> GetAsync(CancellationToken)` returns `(string AccessToken, DateTimeOffset ExpiresAt, string? AccountEmail)`. This is the P24b reuse point (Req6 AC9).
  - `ApplicationDefaultAccessTokenSource.cs` (internal): ADC via `GoogleCredential.GetApplicationDefaultAsync()` (lazy, first fetch), `.CreateScoped(scopes ?? ["https://www.googleapis.com/auth/cloud-platform"])` (Req6 AC4). Access token from `ITokenAccess.GetAccessTokenForRequestAsync`. Expiry from `UnderlyingCredential` (`ServiceCredential.Token` or `UserCredential.Token`: `IssuedUtc + ExpiresInSeconds`). If expiry is unknown, fallback `now + 5 min` (forces frequent but safe refresh, logged once at Debug). Account email: `ServiceAccountCredential.Id`, `ImpersonatedCredential` target principal, `ComputeCredential` → GET `{metadata host}/computeMetadata/v1/instance/service-accounts/default/email` with `Metadata-Flavor: Google` (host honors `GCE_METADATA_HOST`, as the Google library does). Other credential types (gcloud user ADC, external account) → null (Req6 AC6).
  - `GoogleManagedKafkaTokenProvider.cs`: `principal = options.Principal ?? source.AccountEmail`. If null → throws `InvalidOperationException("GoogleManagedKafka: principal unknown for this credential; set TokenProviders.<name>.GoogleManagedKafka.Principal")`. Returns `AccessToken(GoogleManagedKafkaToken.Encode(...), source.ExpiresAt, principal)` (Req6 AC7: expiry = access token expiry, refresh by C3 margin).
  - `GoogleManagedKafkaToken.cs` (internal static): format pinned to Google's Python quickstart `token_provider.py` (Req6 AC5):
    ```
    header = {"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}
    claims = {"exp":<expiry unix s>,"iat":<now unix s>,"iss":"Google","scope":"kafka","sub":<principal>}
    token  = b64url(header) + "." + b64url(claims) + "." + b64url(UTF-8 access token)     // b64url without padding
    ```
    Written with `Utf8JsonWriter` (compact, property order as above, integer seconds). Python emits floats and spaces. The broker parses JSON, so both forms are accepted. The forvox smoke confirms on real Managed Kafka (R1).
- **Exceptions:** Google library exceptions (`TokenResponseException`, `HttpRequestException`, `InvalidOperationException` for "no ADC") propagate as-is. Consumers log only `TokenFailure.Describe` (C3), so error descriptions from Google never reach logs (Req7 AC2).
- **Logging:** `GoogleLog` event **400** Information, once per provider on first successful fetch: `"Google token provider {TokenProvider} uses {CredentialType} as {Principal}"`. The email is an identity, not a secret, and it shows which identity Cloud Run actually used.

### C7. Image and packaging
- `Program.cs`: `builder.AddOutboxRelay().AddPostgreSqlOutbox().AddKafkaDestination().AddHttpDestination().AddGoogleCredentials();` (Req6 AC8).
- `Pernix.OutboxRelay.Host.csproj`: `ProjectReference` to the new project.
- `Dockerfile`: `COPY ["src/Pernix.OutboxRelay.Credentials.Google/Pernix.OutboxRelay.Credentials.Google.csproj", ...]` in the restore layer.
- `OutboxRelay.slnx`: add the project. `dotnet pack` yields the sixth package (Req9 AC3).
- Image CA store (Req2 AC5): the aspnet base image ships `/etc/ssl/certs/ca-certificates.crt`. CI proof = an image test step (or integration test against the built image, whichever CI already has) running `test -s /etc/ssl/certs/ca-certificates.crt` in the final image. If CI has no image step, a Dockerfile `RUN test -s /etc/ssl/certs/ca-certificates.crt` in the final stage fails the build instead. Tasks pick one. Proof of `probe` itself on real system CAs is the forvox smoke (R2).

### C8. Docs (Req9)
- `docs/configuration.md` Kafka: replace the "PLAINTEXT only" bullet with a **Security** subsection (key table, owned-key list, mapping table from C4, refresh behavior, failure behavior), plus a **KafkaCredentials** and a **TokenProviders** section (Core-owned, `Kind` + `<Kind>` block, `GoogleManagedKafka` settings, required role `roles/managedkafka.client`). Restate that librdkafka `debug` output is the domain's (Req7 AC3).
- `docs/runbook.md`: new section **Cloud Run + GCP Managed Kafka** with the copy-paste env-var block (C10) and the `gcloud` IAM and network prerequisites.
- `docs/embedding.md`: `AddGoogleCredentials()` and how to write a custom `ITokenProviderFactory`.
- README package list: add the package.

### C9. ADR (closeout)
- ADR 0017 "Kafka security block and Core token providers": records requirements D1-D4 plus design choices C2 (named section, `Kind` + `<Kind>` block), C3 (one cache per name), C5 (non-blocking refresh), C6 (`Google.Apis.Auth` over hand-rolled ADC). Written at closeout, not in this phase.

### C10. Cloud Run example (docs content, pinned here so the smoke is config-only)
```sh
# Service account needs roles/managedkafka.client on the project (or cluster).
gcloud run deploy outbox-relay \
  --image=<registry>/outbox-relay:<version> \
  --service-account=outbox-relay@<project>.iam.gserviceaccount.com \
  --network=<vpc> --subnet=<subnet-with-kafka-access> --vpc-egress=private-ranges-only \
  --no-cpu-throttling --min-instances=1 \
  --set-secrets=OutboxRelay__ConnectionStrings__Main=<secret>:latest \
  --env-vars-file=relay.env.yaml
```
```yaml
# relay.env.yaml
OutboxRelay__TokenProviders__Gcp__Kind: GoogleManagedKafka
OutboxRelay__KafkaClusters__Main__BootstrapServers: bootstrap.<cluster-id>.<region>.managedkafka.<project>.cloud.goog:9092
OutboxRelay__KafkaClusters__Main__Security__Protocol: SaslSsl
OutboxRelay__KafkaClusters__Main__Security__Sasl__Mechanism: OAuthBearer
OutboxRelay__KafkaClusters__Main__Security__Sasl__TokenProvider: Gcp
OutboxRelay__Destinations__0__Name: Events
OutboxRelay__Destinations__0__Transport: Kafka
OutboxRelay__Destinations__0__Kafka__Cluster: Main
OutboxRelay__Destinations__0__Kafka__Topic: <topic>
OutboxRelay__Outboxes__0__Name: Main
OutboxRelay__Outboxes__0__Destination: Events
# ...remaining Outboxes keys exactly as runbook 2b
```
Every key is dot-free, so no Cloud Run env-name issues. Docs keep the outbox keys in sync with runbook 2b at implementation time.

## Data Models

### Configuration surface (JSON form)
```json
{
  "OutboxRelay": {
    "TokenProviders": {
      "Gcp": { "Kind": "GoogleManagedKafka", "GoogleManagedKafka": { "Principal": null, "Scopes": null } }
    },
    "KafkaCredentials": {
      "Aiven": { "Username": "relay", "Password": "<secret>" }
    },
    "KafkaClusters": {
      "Main": {
        "BootstrapServers": "bootstrap.c1.europe-west1.managedkafka.p1.cloud.goog:9092",
        "Security": { "Protocol": "SaslSsl", "Sasl": { "Mechanism": "OAuthBearer", "TokenProvider": "Gcp" } }
      },
      "Other": {
        "BootstrapServers": "kafka.example:9093",
        "Security": { "Protocol": "SaslSsl", "Sasl": { "Mechanism": "ScramSha512", "Credential": "Aiven" }, "Tls": { "CaFile": "/etc/relay/ca.pem" } }
      }
    }
  }
}
```

### `AccessToken`
- `Value`: string, secret, never logged. `ToString()` overridden.
- `ExpiresAt`: `DateTimeOffset`, absolute UTC.
- `Principal`: string?, identity name for the consumer (Kafka principal, later DB user).

## Error Handling

### Error Scenarios
1. **Config error in `Security`, `KafkaCredentials`, `TokenProviders`.**
   - **Handling:** section validators collect failures. `RelayStartupValidator` reports all of them before any broker or token call.
   - **User Impact:** startup fails with `OutboxRelay.<path>: <rule>` lines, no values.
2. **ADC unavailable / metadata server unreachable / IAM denies token.**
   - **Handling:** provider throws, `CachedTokenProvider` does not cache, refresher calls `SetTokenFailure` and logs 205 (`HttpRequestException: ConnectionRefused`, `TokenResponseException`, `InvalidOperationException`).
   - **User Impact:** at start, probe fails `describe timed out` with 205 above it. At run time, `None` sends fault at 30 s and pause per backoff, `PerKey`/`Strict` wait. No row lost. Recovers on next successful refresh.
3. **Broker rejects token (wrong format, missing `roles/managedkafka.client`).**
   - **Handling:** librdkafka `Authentication` error, non-fatal, retried by librdkafka. Surfaced as event 202 with librdkafka's reason.
   - **User Impact:** same as scenario 2, minus 205.
4. **Principal unknown (gcloud user ADC, external account) and no `Principal` setting.**
   - **Handling:** provider throws `InvalidOperationException` naming the setting path. Refresh fails as in scenario 2.
   - **User Impact:** 205 names `InvalidOperationException`, docs list the cause. Message text is not logged (C3 rule). Docs table maps 205 + `InvalidOperationException` to "no ADC" or "principal unknown". Event 400 never appears.
5. **TLS verification failure (wrong CA, hostname mismatch).**
   - **Handling:** librdkafka SSL handshake error, logged as 202.
   - **User Impact:** probe `describe timed out` at start, broker-outage behavior at run time.
6. **`CaFile` unreadable.** Configuration stage failure (C4 table).
7. **Client disposed during pending fetch.** Refresher detached first. Result dropped, no native call (Req4 AC10).

## Testing Strategy

### Unit Testing (`tests/Pernix.OutboxRelay.Unit.Tests`)
- `KafkaSecurityValidator`: one test per table row in C4. Assert exact path and that sentinel `Password`, `Producer` value and `CaFile` content never appear (Req8 AC9).
- Owned keys: every owned key, `sasl.mechanisms` alias and a `sasl.oauthbearer.` prefix key refused only when `Security` is present. Non-owned `ssl.certificate.location` passes.
- `KafkaSecurityPlan` mapping: every protocol × mechanism, CA probe vs file. Assert producer and admin configs both carry keys and forced keys still win.
- `TokenProviderSection`: unknown kind, missing kind, unknown key, kind block case-insensitive, duplicate kind throws, unused entry never created, `Get` returns the same instance per name.
- `CachedTokenProvider` with `FakeTimeProvider`: fresh path completes synchronously with zero allocation, single-flight under 50 concurrent callers (one fetch), margin = min(5 min, lifetime/2), expired-on-arrival is a failure, failure not cached, waiter cancel does not cancel others.
- `KafkaOAuthBearerRefresher` with fake sink: inline set when cached, async set when pending, failure → `Fail` + 205 with `Describe` text only, principal fallback, native-set throw → failure, no call after `Dispose`.
- `GoogleManagedKafkaToken.Encode`: fixed-input vector (header, claims, access token `fake-access-token-for-vector`, `exp`/`iat`/`sub` fixed) checked byte-exact, plus decode round trip. Fake values avoid the `ya29.` prefix so gitleaks rules do not fire (R4).
- `GoogleManagedKafkaTokenProviderFactory.Validate`: bad scope, empty principal, unknown key.
- `GoogleManagedKafkaTokenProvider` over fake `IGoogleAccessTokenSource`: principal precedence, missing principal error, expiry passthrough.
- `ApplicationDefaultAccessTokenSource` against an in-process fake metadata server (`GCE_METADATA_HOST`): token, expiry, email. No GCP (Req8 AC8). If the pinned `Google.Apis.Auth` does not honor `GCE_METADATA_HOST` for ADC detection, the source takes an internal credential factory seam instead (R3).
- Allocation guard: `AllocationGuardTests` and `AllocationCeilings` unchanged and green (G6).

### Integration Testing (`tests/Pernix.OutboxRelay.Integration.Tests/Kafka/Security/`)
- **`SecureKafkaFixture`** (own container, `apache/kafka:4.3.1`, startup-script pattern from `KafkaFixture`):
  - CA + broker cert generated per run in .NET (`CertificateRequest`, SAN = `localhost`, `container.Hostname`, and its IP), written as PEM. The broker uses `ssl.keystore.type=PEM`.
  - Listeners: `OAUTH` (SASL_SSL, `OAUTHBEARER`, broker default unsecured-JWT validator, `listener.name.oauth.oauthbearer.connections.max.reauth.ms=10000`), `PLAIN` (SASL_SSL, `PLAIN`, JAAS user `relay` with a per-run random password), `TLS` (SSL), `INTERNAL` (PLAINTEXT, fixture admin only), `CONTROLLER`.
  - Second unrelated CA generated for negative TLS tests.
- **Fake kind** `TestUnsecuredJwt` registered by the test assembly via `ITokenProviderFactory` (Req8 AC2). It issues unsecured JWS `{"alg":"none"}.{"sub":"relay","iat":..,"exp":..}.` with configurable lifetime (15 s), counts fetches, and can be switched to throw.
- Tests:
  1. OAUTHBEARER delivery: relay with `Security` OAuthBearer + `CaFile` delivers rows. Topic describe (admin path) passes at startup (Req8 AC1, AC4).
  2. Refresh: deliver continuously for 45 s with 15 s tokens and 10 s re-auth. Assert ≥ 2 fetches, all rows delivered, no `DestinationFault` (Req8 AC3).
  3. Failure and recovery: switch provider to throw → `None` destination faults and pauses, 205 logged. Switch back → delivery resumes without relay restart (Req8 AC5).
  4. TLS negative: `CaFile` = unrelated CA → startup fails at probe (Req8 AC6).
  5. SASL PLAIN over `PLAIN` listener with `KafkaCredentials` (Req8 AC7).
  6. `Ssl` only over `TLS` listener.
  7. Log secrecy: capture all logs for tests 1-3 and 5. Assert no fake token value, no access token and no PLAIN password appear (Req7 AC4).
- SCRAM: unit-level mapping only (Req8 AC7 minimum). The broker-level SCRAM user needs a post-start `kafka-configs` step, which adds fixture time for little extra coverage.

### End-to-End Testing
- None in CI (gate ruling Q3). Post-release forvox smoke on Cloud Run + Managed Kafka uses the C10 example unchanged, non-blocking and outside this spec.

## Risks

- **R1.** GCP token byte layout derived from Google's Python sample, not a formal spec. Compact JSON with integer seconds is assumed to be accepted. Mitigation: the vector is pinned in a test, the forvox smoke is the real check, and the format sits in one function.
- **R2.** `ssl.ca.location=probe` on the statically linked librdkafka.redist in the aspnet image is not exercised by CI (generated CA uses `CaFile`). Mitigation: C7 image CA check plus forvox smoke. Fallback documented: set `Tls.CaFile=/etc/ssl/certs/ca-certificates.crt`.
- **R3.** `Google.Apis.Auth` internals: expiry and email are read from concrete credential types, and metadata host override honoring varies by version. Mitigation: `IGoogleAccessTokenSource` seam, 5 min fallback expiry, and pinned version tests.
- **R4.** `Google.Apis.Auth` pulls `Google.Apis.Core` and `Newtonsoft.Json` transitively, and gitleaks may flag token-shaped fixtures. Mitigation: deps confined to the Google package and listed in the nuspec check (Req6 AC2). Fixtures use non-`ya29.` fake values built at run time.

## Open questions

None.

## Links

- ADRs: [0005](../../adr/0005-allocation-conscious-hot-path.md), [0008](../../adr/0008-producer-client-packages.md), [0012](../../adr/0012-lean-hosting-and-role-named-provider-packages.md), 0017 (to write at closeout)
- Related specs: [2026-11-26-http-destination](../2026-11-26-http-destination/) (credentials section, OAuth2 cache pattern), P24b Cloud SQL IAM token (future, reuses C1-C3 and `IGoogleAccessTokenSource`)
- Architecture docs: [outbox-relay-host.md](../../architecture/outbox-relay-host.md)
- External: Google Managed Kafka Python quickstart `token_provider.py`, librdkafka `CONFIGURATION.md` (`ssl.ca.location=probe`, OAUTHBEARER refresh)
