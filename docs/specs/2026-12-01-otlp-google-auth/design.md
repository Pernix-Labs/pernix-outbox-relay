---
status: approved
createdAt: 2026-12-01T17:30:25Z
updatedAt: 2026-12-01T17:31:17Z
approvedAt: 2026-12-01T17:31:17Z
---

# Design: OTLP export authorization from named token providers (Google Cloud Telemetry API)

**Spec ID:** 2026-12-01-otlp-google-auth
**Requirements:** [requirements.md](./requirements.md)

## Overview

Two parts:

1. **Host (`src/Pernix.OutboxRelay.Host/Telemetry/`):** config-stage validator for `OutboxRelay:Telemetry:Otlp`. When `AuthorizationTokenProvider` is set, one `DelegatingHandler` puts `Authorization: Bearer <token>` on every OTLP trace and metric request. It is plugged in through `OtlpExporterOptions.HttpClientFactory`. When it is unset, the registration is the exact `AddOtlpExporter()` call of today.
2. **`Credentials.Google`:** kind `GoogleCloudTelemetry` on the existing `IGoogleAccessTokenSource`. Default scopes `trace.append` + `monitoring.write`.

Core, Hosting, `Destination.*`, `Outbox.PostgreSql`: no change.

Gate rulings (requirements approved 2026-12-01, Q1-Q3 proposals accepted):
- Q1. Attribution goes through standard OTel env. `gcp.project_id` comes from `OTEL_RESOURCE_ATTRIBUTES`. `x-goog-user-project`, when wanted, comes from `OTEL_EXPORTER_OTLP_HEADERS`. The relay derives neither. The runbook Cloud Run example is complete and copy-paste ready: endpoint, protocol, `gcp.project_id`, token provider entry, IAM roles. It includes a symptom row for exports rejected because `gcp.project_id` is missing.
- Q2. Host only. `docs/embedding.md` notes that embedders own their OTel pipeline and shows how to reuse a token provider (`TokenProviderSection.Get`) in their own handler.
- Q3. Names `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider` and `GoogleCloudTelemetry` confirmed.

Exporter facts proven by probe against `OpenTelemetry.Exporter.OpenTelemetryProtocol` `1.20.1` (net10.0, scratch console app, 2026-12-01):

| Probe | `grpc` | `http/protobuf` |
|---|---|---|
| `HttpClientFactory` invoked (XML doc says HttpProtobuf only, which is stale) | yes, once | yes, once |
| Handler entry | `SendAsync`, HTTP/2 `RequestVersionExact`, path `/opentelemetry.proto.collector.trace.v1.TraceService/Export` | sync `Send`, HTTP/1.1 |
| Handler throws | caught by exporter, export fails, nothing escapes `ForceFlush` | same |
| Handler slow, `HttpClient.Timeout` infinite | not bounded by `TimeoutMilliseconds` (waited 10 s) | same |

Consequences: one handler serves both protocols, so Req2 AC2 needs no protocol refusal. The handler must override both `Send` and `SendAsync`. The bound must come from our `HttpClient.Timeout = TimeoutMilliseconds`, because the exporter passes no deadline of its own.

Hot path (`DeliveryTerm`, destinations, outbox session) untouched. Token code runs only on OTel exporter threads (`BatchExportProcessor` worker, `PeriodicExportingMetricReader` thread).

## Code Reuse Analysis

### Existing Components to Leverage
- **`TokenProviderSection` (Core, ADR 0017 D2, D5):** `Contains(name)` for validation. `Get(name)` returns the shared per-name `CachedTokenProvider`, so traces, metrics, Kafka and PostgreSQL naming the same entry share one cache. Already registered as a resolvable singleton by `AddTokenProviders()`, which `AddOutboxRelay`/`AddKafkaDestination`/`AddGoogleCredentials` already call. No change.
- **`CachedTokenProvider`:** a fresh token is a completed `ValueTask` holding the same `string` instance until rotation. The header cache relies on that reference identity (C5). Single-flight. Caller cancellation does not cancel the fetch, so a timed-out export leaves the fetch running for the next one (Req4 AC2). No change.
- **`TokenFailure.Describe`:** failure text. No change.
- **`IRelaySectionValidator` + `RelayStartupValidator`:** new Host validator joins the existing configuration-stage failure list, prefixed `OutboxRelay.` (Req1 AC7). No change.
- **`RelayOptionsBinder.BindSection<T>`:** strict binding of `Telemetry` and the kind settings (unknown key = failure). No change.
- **`ApplicationDefaultAccessTokenSource`:** reused by the new kind. Change: `string defaultScope` becomes `IReadOnlyList<string> defaultScopes` (internal ctor). `GoogleManagedKafka` and `GoogleCloudSql` pass `[TheirScope]`, so their behavior is unchanged. `requireOAuthAccessToken: true` keeps key-file ADC off self-signed JWT (Req5 AC2). No Google doc confirms JWT acceptance at `telemetry.googleapis.com`, and an OAuth token works everywhere.
- **`GoogleOptionsValidation.Validate`:** reused for `Scopes`. Principal is passed `null`, since this kind has no `Principal` setting.
- **`GoogleLog.GoogleTokenProviderReady` (event 400):** identity log on first fetch. No new Google event.
- **Test assets:** `TestUnsecuredJwtTokenProvider` pattern (test kind via `ITokenProviderFactory`), `CapturingLoggerProvider` in `LogSecrecyTests`, `RelayFactory`, `TracingTests` (`ConfigureOpenTelemetryTracerProvider`), `CloudRunCloudSqlExampleTests` (runbook YAML loader), Google `ApplicationDefaultAccessTokenSourceTests` seams, `PackageGraphTests`.

### Not reused (reason)
- **`PostgreSqlHosts.AreLocal`:** internal to `Outbox.PostgreSql`, and its input is a Npgsql host list with Unix-socket paths. OTLP input is a `Uri`. C3 keeps the same loopback rule (localhost, `127.0.0.0/8`, `::1`, IPv4-mapped refused) in about 10 lines. Moving it to Core as public API to share 10 lines was rejected.
- **`IHttpClientFactory` named clients (`OtlpTraceExporter`):** the Host registers no `IHttpClientFactory` today, so the exporter instantiates `HttpClient` directly. Our factory does the same, which also keeps `IHttpClientFactory` logging handlers out (Req6 AC2).

### Integration Points
- **`TelemetryRegistration.AddRelayTelemetry`:** reads the reference. If unset, today's code. If set, calls `AddOtlpAuthorization(name)` (C4) before `AddOtlpExporter()`.
- **`Program.cs`:** no change. Already calls `AddGoogleCredentials()` and `AddRelayTelemetry`.
- **`GoogleCredentialsServiceCollectionExtensions.AddGoogleCredentials`:** adds `GoogleCloudTelemetryTokenProviderFactory` (`TryAddEnumerable`).
- **Dockerfile, slnx, `Directory.Packages.props`:** no change. No new package.

## Architecture

```mermaid
graph TD
    subgraph Core
        TPS[TokenProviderSection] --> CTP[CachedTokenProvider<br/>one per name]
        RSV[RelayStartupValidator] --> IRV[[IRelaySectionValidator]]
    end
    subgraph Host/Telemetry
        TR[TelemetryRegistration] -->|reference set| REG[OtlpAuthorizationRegistration]
        VAL[OtlpAuthorizationValidator] -.implements.-> IRV
        VAL --> ENV[OtlpExporterEnvironment<br/>effective endpoint, protocol, headers per signal]
        VAL --> LB[OtlpEndpointRule.IsLoopback]
        VAL -->|Contains| TPS
        REG -->|IConfigureOptions OtlpExporterOptions| CF[OtlpAuthorizedHttpClientFactory]
        CF -->|new HttpClient per exporter<br/>Timeout = TimeoutMilliseconds| H[OtlpAuthorizationHandler<br/>Send + SendAsync]
        H --> BH[OtlpBearerHeader<br/>header string cache + failure streak log]
        BH -->|Get name, lazy| TPS
        BH --> CTP
    end
    subgraph OTel SDK 1.20.1
        TE[OtlpTraceExporter] -->|HttpClientFactory| CF
        ME[OtlpMetricExporter] -->|HttpClientFactory| CF
    end
    subgraph Credentials.Google
        GTF[GoogleCloudTelemetryTokenProviderFactory<br/>Kind GoogleCloudTelemetry] --> GTP[GoogleCloudTelemetryTokenProvider]
        GTP --> SRC[ApplicationDefaultAccessTokenSource]
    end
    TPS -->|Create| GTF
```

Composition rules:
- Host telemetry code references Core contract only (`TokenProviderSection`, `ITokenProvider`, `AccessToken`, `TokenFailure`). No Google type.
- One `OtlpBearerHeader` per process, shared by both exporters. One `HttpClient` + handler per exporter (SDK calls the factory once per exporter).
- Without the reference, nothing in this diagram is registered except the validator. The validator then checks only for unknown keys under `OutboxRelay:Telemetry`.

Export request flow (reference set):

```mermaid
sequenceDiagram
    participant X as OTel exporter thread
    participant C as HttpClient (Timeout = TimeoutMilliseconds)
    participant H as OtlpAuthorizationHandler
    participant B as OtlpBearerHeader
    participant P as CachedTokenProvider
    participant S as SocketsHttpHandler
    X->>C: Send (http) / SendAsync (grpc)
    C->>H: request, ct (cancels at timeout)
    H->>B: GetAsync(ct)
    B->>P: GetTokenAsync(ct)
    alt fresh
        P-->>B: completed ValueTask, same Value instance
        B-->>H: cached "Bearer …" string (0 alloc)
    else stale / fetching
        P-->>B: pending, awaited until ct
        B-->>H: new header string (1 alloc per rotation)
    end
    H->>H: TryAddWithoutValidation("Authorization", header)
    H->>S: base.Send / SendAsync
    Note over H,B: fetch failure / timeout / disposed → log once per streak → throw OtlpAuthorizationException (no inner) → exporter catches → export failed
```

### Modular Design Principles
- One file per unit: validator (C2), env reader (C1), loopback rule (C3), registration (C4), client factory + handler (C6), header cache (C5), log messages (C7). Each is unit-testable without an exporter or network.
- `TelemetryRegistration` keeps only wiring. Its "logs never to OTLP" comment and structure stay.

## Components and Interfaces

### C1. `OtlpExporterEnvironment` (Host, internal static)
- **Purpose:** effective exporter settings per signal, as the SDK resolves them, for validation (Req1 AC5, Req3).
- **Interfaces:**
  ```csharp
  internal enum OtlpSignal { Traces, Metrics }
  internal readonly record struct OtlpExporterSettings(
      OtlpSignal Signal, string ProtocolSource, string Protocol, string EndpointSource, string? Endpoint, IReadOnlyList<(string Variable, string Name)> HeaderNames);
  internal static class OtlpExporterEnvironment
  {
      public static OtlpExporterSettings Resolve(IConfiguration root, OtlpSignal signal);
  }
  ```
- **Rules (OTel spec + SDK 1.20.1):**
  - Protocol: `OTEL_EXPORTER_OTLP_{TRACES|METRICS}_PROTOCOL` ?? `OTEL_EXPORTER_OTLP_PROTOCOL` ?? `grpc`.
  - Endpoint: `OTEL_EXPORTER_OTLP_{SIGNAL}_ENDPOINT` ?? `OTEL_EXPORTER_OTLP_ENDPOINT` ?? default (`grpc` → `http://localhost:4317`, `http/protobuf` → `http://localhost:4318`). `EndpointSource` = variable name or `default`.
  - Headers: header names only (text before the first `=` of each `,` item, trimmed) from `OTEL_EXPORTER_OTLP_HEADERS` and `OTEL_EXPORTER_OTLP_{SIGNAL}_HEADERS`. Values are never read into the result.
  - Source: root `IConfiguration`, which is where the SDK reads too (env and appsettings keys alike).
- **Reuses:** none. Parity with the SDK is pinned by an integration test (Testing Strategy, I6).

### C2. `OtlpAuthorizationValidator : IRelaySectionValidator` (Host, internal)
- **Purpose:** Req1 AC2-AC5, AC7, Req3 AC1-AC2, AC4.
- **Interfaces:** `OtlpAuthorizationValidator(IConfiguration root, TokenProviderSection tokenProviders)`. `Validate(IConfiguration section)` returns section-relative failures.
- **Checks (in order, all collected):**
  1. Strict bind of `Telemetry` → `OtlpTelemetryOptions { OtlpOptions? Otlp }` → `OtlpOptions { string? AuthorizationTokenProvider }` via `RelayOptionsBinder.BindSection`. Unknown key → `Telemetry: unknown setting '<key>'` / `Telemetry.Otlp: unknown setting '<key>'`. Runs always.
  2. If `AuthorizationTokenProvider` is present but empty or whitespace → `Telemetry.Otlp.AuthorizationTokenProvider: must not be empty`.
  3. If set and `!tokenProviders.Contains(name)` → `Telemetry.Otlp.AuthorizationTokenProvider: token provider '<name>' is not defined in TokenProviders`.
  4. If set, for each signal (`Traces`, `Metrics`) via C1. Texts anchor on the relay key that triggers the rule, so `RelayStartupValidator.Prefixed` (`OutboxRelay.`) stays truthful, and they name the `OTEL_*` variable:
     - Header name `Authorization` (ordinal-ignore-case) → `Telemetry.Otlp.AuthorizationTokenProvider: <Variable> must not set header 'Authorization'`.
     - Endpoint not an absolute URI → `Telemetry.Otlp.AuthorizationTokenProvider: <EndpointSource> must be an absolute URI`.
     - Scheme `http` and `!OtlpEndpointRule.IsLoopback(uri)`, or any scheme other than `http`/`https` → `Telemetry.Otlp.AuthorizationTokenProvider: <EndpointSource> must use https, or http to a loopback host (host '<host>')`. Only the host is printed, never path, query or user info (Req3 AC1).
     - Identical texts across signals are de-duplicated (generic variable reported once).
- **Dependencies:** C1, C3, `TokenProviderSection`.
- **Registration:** `TryAddEnumerable(Singleton<IRelaySectionValidator, OtlpAuthorizationValidator>)` in `AddRelayTelemetry`, always.

### C3. `OtlpEndpointRule` (Host, internal static)
- **Purpose:** Req3 AC2.
- **Interfaces:** `static bool IsLoopback(Uri endpoint)`: `localhost` (ordinal-ignore-case), or `IPAddress.TryParse(endpoint.IdnHost)` with `!IsIPv4MappedToIPv6 && IPAddress.IsLoopback`. Text only, no DNS. Same rule as ADR 0018 D3 (Unix sockets do not apply).

### C4. `OtlpAuthorizationRegistration` (Host, internal static)
- **Purpose:** Req1 AC1, AC6. Wiring only.
- **Interfaces:**
  ```csharp
  internal static IServiceCollection AddOtlpAuthorization(this IServiceCollection services, string tokenProviderName)
  {
      services.TryAddSingleton(sp => new OtlpBearerHeader(
          tokenProviderName, () => sp.GetRequiredService<TokenProviderSection>().Get(tokenProviderName),
          sp.GetRequiredService<ILoggerFactory>().CreateLogger("Pernix.OutboxRelay.Host.Telemetry")));
      services.TryAddSingleton<OtlpAuthorizedHttpClientFactory>();
      // ConfigureAll: the SDK creates trace and metric exporter options through IOptionsFactory<OtlpExporterOptions>,
      // so this runs after env binding for every exporter instance. The lambda reads o lazily (timeout, protocol).
      services.AddOptions<OtlpExporterOptions>()
          .Configure<OtlpAuthorizedHttpClientFactory>((o, f) => o.HttpClientFactory = () => f.Create(o));
      return services;
  }
  ```
  - Design pin: `ConfigureAll` versus default-name `Configure` is settled during implementation by I1 (both signals carry the header). If the SDK does not route metric exporter options through the options pipeline, fallback: `WithTracing(t => t.AddOtlpExporter(o => …))` / `WithMetrics(m => m.AddOtlpExporter((o, _) => …))` delegates that capture a registration-time `OtlpAuthorizationHolder`. The holder is filled by `OtlpBearerHeader`'s singleton factory, and the header is still resolved lazily on first request. I1 decides, and the design does not change otherwise.
- `TelemetryRegistration` change:
  ```csharp
  var tokenProvider = builder.Configuration[OtlpAuthorizationValidator.ReferenceKey]; // "OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"
  builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IRelaySectionValidator, OtlpAuthorizationValidator>());
  if (!string.IsNullOrWhiteSpace(tokenProvider)) builder.Services.AddOtlpAuthorization(tokenProvider.Trim());
  // WithTracing / WithMetrics / AddOtlpExporter() lines unchanged. No WithLogging, no UseOtlpExporter().
  ```
  An empty value registers nothing, and C2 fails startup anyway.
- **Lazy resolve:** `TokenProviderSection.Get` throws for an undefined or invalid entry. It is called on the first request, never at registration or provider build. By then `RelayStartupValidator.StartingAsync` has already failed startup for invalid config, because OTel providers are built in `TelemetryHostedService.StartAsync`, after every `StartingAsync`. If an export still races (metric reader started early), the failure goes through C5's failure path, never a crash.

### C5. `OtlpBearerHeader` (Host, internal sealed)
- **Purpose:** Req2 AC1, AC3, AC4, AC6, Req4 AC1-AC3, AC5, AC7, Req7 AC3-AC4.
- **Interfaces:**
  ```csharp
  internal sealed class OtlpBearerHeader(string name, Func<ITokenProvider> resolve, ILogger logger)
  {
      public ValueTask<string> GetAsync(CancellationToken ct);   // "Bearer <token>"
  }
  ```
- **Behavior:**
  - `provider ??= resolve()` (benign race: `Get` returns the same cached instance).
  - `var pending = provider.GetTokenAsync(ct)`. If `IsCompletedSuccessfully` → `HeaderFor(pending.Result)` → `new ValueTask<string>(string)` (struct, no alloc). Else → `SlowAsync(pending, ct)`.
  - `HeaderFor(AccessToken t)`: `var e = Volatile.Read(ref current); if (e is not null && ReferenceEquals(e.Token, t.Value)) return e.Header;` else `e = new Entry(t.Value, "Bearer " + t.Value)` and `Volatile.Write`. Two allocations per rotation (entry + string), zero per request. `ReferenceEquals` is safe because `CachedTokenProvider` returns the stored `AccessToken` (same `Value` instance) until refresh. A new instance with equal text just rebuilds once.
  - `Entry.ToString()` returns `"OtlpBearerHeader"` (no value in debugger or log output).
  - Failure (any exception from `resolve` or `GetTokenAsync`, including `OperationCanceledException` from the `HttpClient.Timeout` token and `ObjectDisposedException` at host stop): `reason = ct.IsCancellationRequested ? "timeout" : TokenFailure.Describe(ex)`. Streak log: `if (Interlocked.Exchange(ref failing, 1) == 0) logger.OtlpAuthorizationFailed(name, reason)`. Then throw `new OtlpAuthorizationException(name, reason)` (message `token provider '<name>' failed (<reason>)`, no inner exception: the OTel EventSource logs `ex.ToString()`).
  - Success after a streak: `if (Volatile.Read(ref failing) == 1 && Interlocked.Exchange(ref failing, 0) == 1) logger.OtlpAuthorizationRecovered(name)`. Fresh path cost: one volatile read.
  - A timed-out wait does not cancel the shared fetch (ADR 0017 D5), so the next export uses it (Req4 AC2).

### C6. `OtlpAuthorizedHttpClientFactory` + `OtlpAuthorizationHandler` (Host, internal sealed)
- **Purpose:** Req2 AC1-AC2, AC5, Req4 AC2, Req6 AC2.
- **Interfaces:**
  ```csharp
  internal sealed class OtlpAuthorizedHttpClientFactory(OtlpBearerHeader header)
  {
      public HttpClient Create(OtlpExporterOptions o) =>
          new(new OtlpAuthorizationHandler(header, new SocketsHttpHandler { AllowAutoRedirect = false }))
          { Timeout = TimeSpan.FromMilliseconds(o.TimeoutMilliseconds) };
  }
  internal sealed class OtlpAuthorizationHandler(OtlpBearerHeader header, HttpMessageHandler inner) : DelegatingHandler(inner)
  {
      protected override HttpResponseMessage Send(HttpRequestMessage r, CancellationToken ct)        // http/protobuf
      { var v = header.GetAsync(ct); var value = v.IsCompletedSuccessfully ? v.Result : v.AsTask().GetAwaiter().GetResult();
        r.Headers.TryAddWithoutValidation("Authorization", value); return base.Send(r, ct); }
      protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct) // grpc
      { r.Headers.TryAddWithoutValidation("Authorization", await header.GetAsync(ct).ConfigureAwait(false)); return await base.SendAsync(r, ct).ConfigureAwait(false); }
  }
  ```
- Bound: `HttpClient.Timeout` = exporter `TimeoutMilliseconds` (env `OTEL_EXPORTER_OTLP_TIMEOUT` / per-signal, default 10 s). It covers token wait + send, matching the default exporter client's bound (Req4 AC2). Sync wait in `Send` blocks only the exporter's own thread, which is the SDK's sync model today.
- `AllowAutoRedirect = false`: parity with the SDK's directly created client, and no bearer forwarded on a redirect.
- Static headers from `OTEL_EXPORTER_OTLP_*HEADERS` are added by the exporter to the request before the handler runs. The handler adds only `Authorization` (Req2 AC5). C2 guarantees there is no static `Authorization`.
- SDK retries resend through the same `HttpClient`, so each attempt passes the handler (Req2 AC6).
- `TryAddWithoutValidation` with a `string` stores the raw value. There is no parse and no `AuthenticationHeaderValue` allocation.

### C7. `TelemetryLog` (Host, internal static partial)
- Event 10 `OtlpAuthorizationFailed`, Warning: `OTLP export authorization failed: token provider {TokenProvider} ({Reason}). Telemetry export is failing until it recovers.`
- Event 11 `OtlpAuthorizationRecovered`, Information: `OTLP export authorization recovered: token provider {TokenProvider}`.
- IDs 10-19 reserved for Host telemetry (Host uses 1-2, packages 1xx-4xx). Neither event carries a token or header value.

### C8. Kind `GoogleCloudTelemetry` (`Credentials.Google`)
- **Purpose:** Req5.
- **Files:** `GoogleCloudTelemetryOptions` (`Scopes` only, `DefaultScopes = ["https://www.googleapis.com/auth/trace.append", "https://www.googleapis.com/auth/monitoring.write"]`), `GoogleCloudTelemetryTokenProviderFactory` (`KindName = "GoogleCloudTelemetry"`), `GoogleCloudTelemetryTokenProvider`.
- **Factory:** `Validate` = strict `BindSection<GoogleCloudTelemetryOptions>` + `GoogleOptionsValidation.Validate(null, options.Scopes, path, failures)`. Empty `Scopes` falls back to the defaults, same as the existing kinds (Req5 AC4 "rules of `GoogleOptionsValidation`"). `Create`: `new ApplicationDefaultAccessTokenSource(options.Scopes, DefaultScopes, resolveAccountEmail: true, requireOAuthAccessToken: true, time, logger)`. No I/O.
- **Provider:** `GetTokenAsync` → `source.GetAsync` → `new AccessToken(access.AccessToken, access.ExpiresAt, access.AccountEmail)`. First fetch logs event 400 `GoogleTokenProviderReady(name, credentialType, email ?? credentialType)`. Disposes the source.
- **Registration:** third `TryAddEnumerable` line in `AddGoogleCredentials`.
- **Source change:** `ApplicationDefaultAccessTokenSource(IReadOnlyList<string>? scopes, IReadOnlyList<string> defaultScopes, …)`. `scopes is { Count: > 0 } ? [.. scopes] : [.. defaultScopes]`. Existing factories pass a one-element array.
- Cloud Run metadata server honors requested scopes (`?scopes=`), so the token carries only `trace.append` + `monitoring.write` unless `Scopes` widens it.

## Data Models

### Configuration
```
OutboxRelay:
  Telemetry:                      # optional, Host-owned, strict keys
    Otlp:
      AuthorizationTokenProvider: <TokenProviders name>   # optional
  TokenProviders:
    <name>:
      Kind: GoogleCloudTelemetry
      GoogleCloudTelemetry:       # optional block
        Scopes: [ <https URI>, … ] # optional, empty or absent = trace.append + monitoring.write
```
Env form (Cloud Run): `OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider=telemetry`, `OutboxRelay__TokenProviders__telemetry__Kind=GoogleCloudTelemetry`.

### Types
```
OtlpTelemetryOptions { OtlpOptions? Otlp }                  // Host, binding only
OtlpOptions          { string? AuthorizationTokenProvider } // Host, binding only
GoogleCloudTelemetryOptions { string[]? Scopes }            // Credentials.Google, public (sibling of GoogleCloudSqlOptions)
OtlpBearerHeader.Entry(string Token, string Header)         // private, ToString hides value
OtlpAuthorizationException(string TokenProvider, string Reason) : Exception // Host, internal, no inner
```

## Error Handling

### Error Scenarios
1. **Reference names unknown provider / empty / unknown key / static `Authorization` / insecure endpoint.**
   - **Handling:** C2 failure in the configuration stage. `RelayStartupValidationException`, exit 1.
   - **User Impact:** `StartupFailed` with the path list. No network call made. Container restarts (Cloud Run).
2. **Token fetch fails (ADC, metadata server, network).**
   - **Handling:** C5 logs event 10 once per streak, throws `OtlpAuthorizationException`. Exporter catches it and drops or retries the batch per SDK policy.
   - **User Impact:** missing telemetry for that window. Relay ready, delivering. Event 11 on recovery.
3. **Token fetch slower than exporter timeout.**
   - **Handling:** `HttpClient.Timeout` cancels the wait. Reason `timeout`. Fetch continues in the cache.
   - **User Impact:** as 2. The next export uses the finished fetch.
4. **Endpoint rejects the token (401/403: missing role, API disabled).**
   - **Handling:** a normal export failure inside the SDK (EventSource). The relay does not inspect responses.
   - **User Impact:** no data in Cloud Trace / Monitoring. Runbook troubleshooting row (role, API).
5. **Endpoint rejects data (400: missing `gcp.project_id`).**
   - **Handling:** SDK export failure. The relay does not derive attribution (Q1).
   - **User Impact:** runbook symptom row: "Token works, nothing in Cloud Trace/Monitoring, OTel diagnostics show 400 / INVALID_ARGUMENT → set `gcp.project_id` in `OTEL_RESOURCE_ATTRIBUTES`".
6. **Host stop during export / final flush.**
   - **Handling:** providers built after `TokenProviderSection` are disposed before it (DI reverse order), so the final flush normally authorizes. Otherwise `ObjectDisposedException` → C5 failure path, no throw out of dispose. Bounded by exporter timeout. Outside the relay stop budget (ADR 0016), as today.
   - **User Impact:** at most a lost final batch.
7. **Reference absent.**
   - **Handling:** today's `AddOtlpExporter()`. No handler, no provider resolve.
   - **User Impact:** none.

## Testing Strategy

### Unit Testing (`tests/Pernix.OutboxRelay.Unit.Tests/Telemetry/`, `Google/`)
- **U1 `OtlpAuthorizationValidatorTests`:** every C2 failure text (Req8 AC7): unknown keys, empty value, unknown provider, `Authorization` in generic / traces / metrics headers (case variants, value absent from text), endpoint matrix from Req8 AC7 for `http` (allowed: `localhost`, `LOCALHOST`, `127.0.0.1`, `127.1.2.3`, `[::1]`; refused: `10.0.0.5`, `collector.internal`, `128.0.0.1`, `[::2]`, `[::ffff:127.0.0.1]`), any host over `https`, default endpoint (no env) allowed, reference absent → only key check.
- **U2 `OtlpExporterEnvironmentTests`:** precedence per signal (signal var > generic > default per protocol). Header names parsed, values never returned.
- **U3 `OtlpBearerHeaderTests`:** fresh token returns same string instance (no rebuild), rotation rebuilds once, failure → exception text = name + `TokenFailure.Describe`, no inner, cancellation → `timeout`, streak logs once + recovery once (fake `ILogger`), `ObjectDisposedException` handled.
- **U4 allocation:** `OtlpBearerHeader.GetAsync` with a fresh cached token over N calls, `GC.GetAllocatedBytesForCurrentThread` delta = 0 (Req7 AC3). `AllocationCeilings` untouched, `AllocationGuardTests` pass (Req7 AC2).
- **U5 `OtlpAuthorizationHandlerTests`:** sync `Send` and `SendAsync` add exactly one `Authorization`. Existing headers are preserved. Throwing header → no inner send.
- **U6 `GoogleCloudTelemetryTokenProviderFactoryTests` / `…ProviderTests`:** default scopes (both), `Scopes` override, strict binding, `Scopes[i]` https rule, expiry passthrough, principal = account email, event 400, `requireOAuthAccessToken` on key-file credential (existing source seams). Existing Google tests updated for the `defaultScopes` signature, behavior unchanged (Req5 AC6).
- **U7 `PackageGraphTests`:** unchanged and green (Req5 AC7).
- **U8 `CloudRunTelemetryExampleTests`:** loads runbook `# relay.env.yaml (Google Cloud Observability)` block. The relay section passes `RelayConfigurationValidator` + `TokenProviderSection` + `OtlpAuthorizationValidator` with no failures. It asserts `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, and `gcp.project_id` in `OTEL_RESOURCE_ATTRIBUTES` are present (Req9 AC3, Q1 ruling).

### Integration Testing (`tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/`)
Fake OTLP receiver: Kestrel test server on `127.0.0.1` with HTTP/1.1 + h2c, recording method, path and `Authorization` per request, returning `200` (http) or gRPC `OK` trailers. The fake token kind `TestOtlpTokenProvider` is registered through `ITokenProviderFactory`, with controllable value, failure and delay. `RelayFactory` with the relay env + short `OTEL_BSP_SCHEDULE_DELAY` / `OTEL_METRIC_EXPORT_INTERVAL`.
- **I1:** `grpc` and `http/protobuf`: trace and metric requests each carry `Bearer <fake>`, and a configured `x-test` header arrives unchanged (Req8 AC2). Also settles the C4 design pin.
- **I2 rotation:** change fake value. Later requests carry the new value, no restart (Req8 AC3).
- **I3 failure/recovery:** fake fails → receiver gets no request without `Authorization` (zero requests while failing), `/readyz` ready, outbox delivers a row. Event 10 once. Recover → requests resume, event 11 (Req8 AC4).
- **I4 slow provider:** delay > `OTEL_EXPORTER_OTLP_TIMEOUT=1000`. Export fails within about 1 s + slack. The next export carries the completed token, and the provider was called once (Req8 AC5).
- **I5 absent reference:** requests carry no `Authorization`, `OtlpBearerHeader` not registered, fake provider never called (Req8 AC6).
- **I6 env parity:** for the C1 matrix, the SDK-resolved `OtlpExporterOptions` (`Endpoint`, `Protocol`) equals `OtlpExporterOptions` built by C1 rules, for traces and metrics.
- **I7 secrecy:** `CapturingLoggerProvider` over I2 + I3. No fake token value in any log entry (Req6 AC3). An `EventListener` on `OpenTelemetry-Exporter-OpenTelemetryProtocol` asserts the same for SDK diagnostics.
- **I8 logs never to OTLP:** receiver records no `/v1/logs` or `LogsService/Export` request across the run, and the service collection has no `LoggerProvider`/`OpenTelemetryLoggerProvider` (Req6 AC4).

### End-to-End Testing
- CI has no GCP access. Live check = post-release smoke on forvox Cloud Run (non-blocking, Kafka/Cloud SQL spec precedent). Traces visible in Cloud Trace, `outbox.*` metrics in Cloud Monitoring, event 400 shows the service account.

## Docs

- **`docs/configuration.md`:** env table gains `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TIMEOUT` rows. New section "OTLP export authorization": key, passthrough when absent, `Authorization` conflict, endpoint floor, failure isolation (events 10/11, readiness unaffected), failure texts. Token providers gains a `GoogleCloudTelemetry` subsection (default scopes, `Scopes`, OAuth-not-JWT note, roles). "Logs and telemetry" restates logs never go to OTLP.
- **`docs/runbook.md` § 2g "Cloud Run + Google Cloud Observability":** prerequisites (`gcloud services enable telemetry.googleapis.com cloudtrace.googleapis.com monitoring.googleapis.com`; `roles/telemetry.tracesWriter` + `roles/monitoring.metricWriter` on the service account), deploy command, complete `# relay.env.yaml (Google Cloud Observability)` (`OTEL_EXPORTER_OTLP_ENDPOINT: https://telemetry.googleapis.com`, `OTEL_EXPORTER_OTLP_PROTOCOL: http/protobuf`, `OTEL_RESOURCE_ATTRIBUTES: gcp.project_id=<PROJECT_ID>`, `OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider: telemetry`, `OutboxRelay__TokenProviders__telemetry__Kind: GoogleCloudTelemetry`), gRPC variant (`OTEL_EXPORTER_OTLP_PROTOCOL: grpc`, same endpoint), `x-goog-user-project` note (user credentials only, set once in `OTEL_EXPORTER_OTLP_HEADERS`, duplicates fail), troubleshooting rows: event 10 (token), 403 (role / API not enabled), **400 / INVALID_ARGUMENT, or nothing visible → `gcp.project_id` missing from `OTEL_RESOURCE_ATTRIBUTES`**, how to see SDK export errors (`OTEL_DIAGNOSTICS.json` self-diagnostics).
- **`docs/embedding.md` § 4:** "Embedders own their OTel pipeline. `Telemetry:Otlp:AuthorizationTokenProvider` is image-only." Snippet: resolve `TokenProviderSection` from DI, `Get(name)`, a `DelegatingHandler` overriding `Send` + `SendAsync`, plugged into `OtlpExporterOptions.HttpClientFactory` with `HttpClient.Timeout` = exporter timeout. `AddGoogleCredentials()` registers `GoogleCloudTelemetry`.
- **ADR 0020** "Authorize OTLP export with a named token provider": D1-D7 of requirements + C4 options hook + probe facts (factory used for both protocols, `HttpClient.Timeout` is the bound).

## Open questions

None. Gate rulings Q1-Q3 applied. C4 options-pipeline pin is decided by test I1 with a stated fallback, not a human choice.

## Links

- ADRs: [0005](../../adr/0005-allocation-conscious-hot-path.md), [0012](../../adr/0012-lean-hosting-and-role-named-provider-packages.md), [0016](../../adr/0016-configurable-stop-budget.md), [0017](../../adr/0017-kafka-security-block-and-core-token-providers.md), [0018](../../adr/0018-postgresql-password-from-named-token-provider.md)
- Related specs: [2026-11-30-kafka-oauthbearer-auth](../2026-11-30-kafka-oauthbearer-auth/), [2026-11-30-cloudsql-iam-auth](../2026-11-30-cloudsql-iam-auth/)
- Google: [Telemetry API reference](https://docs.cloud.google.com/stackdriver/docs/reference/telemetry/api), [v1.metrics.post](https://docs.cloud.google.com/stackdriver/docs/reference/telemetry/v1.metrics.post), [Telemetry API IAM roles](https://docs.cloud.google.com/iam/docs/roles-permissions/telemetry), [Cloud Trace IAM](https://docs.cloud.google.com/trace/docs/iam), [OTLP overview](https://docs.cloud.google.com/stackdriver/docs/otlp/overview), [Migrate to OTLP endpoint](https://docs.cloud.google.com/stackdriver/docs/instrumentation/migrate-to-otlp-endpoints)
