---
status: approved
createdAt: 2026-12-01T17:23:36Z
updatedAt: 2026-12-01T17:24:28Z
approvedAt: 2026-12-01T17:24:28Z
---

# Requirements: OTLP export authorization from named token providers (Google Cloud Telemetry API)

**Spec ID:** 2026-12-01-otlp-google-auth
**Author:** Architect (Orca task task_4e9986f6c9ac)

## Introduction

Base: `main` `bc086ca`. Adopter forvox gap C17: relay cannot export OTLP traces and metrics to Google Cloud Observability (Telemetry API, `https://telemetry.googleapis.com`). Endpoint needs OAuth2 bearer token from ADC (Cloud Run service account, ~1 h lifetime). Static `OTEL_EXPORTER_OTLP_HEADERS` cannot carry it. Follow-up to [ADR 0017](../../adr/0017-kafka-security-block-and-core-token-providers.md) and [ADR 0018](../../adr/0018-postgresql-password-from-named-token-provider.md).

Spec adds: declarative reference from the image's OTLP exporter (traces + metrics) to a named `OutboxRelay:TokenProviders` entry, whose token becomes the `Authorization: Bearer` header of every export request. New kind `GoogleCloudTelemetry` in `Pernix.OutboxRelay.Credentials.Google`. Image registers it, so Cloud Run needs config only. Without the reference, export is exactly as today.

Human principles (goal): flexible, unopinionated, declarative config, clear descriptive names, high-performance/low-alloc, simple fail-fast startup validation.

Current state, relevant facts:
- `src/Pernix.OutboxRelay.Host/Telemetry/TelemetryRegistration.cs`: `AddOpenTelemetry()`, resource = `AddService(SERVICE_NAME, version)` + `AddEnvironmentVariableDetector()` (so `OTEL_RESOURCE_ATTRIBUTES` wins). `WithTracing(...AddOtlpExporter())`, `WithMetrics(...AddOtlpExporter())`. No logging pipeline, no `UseOtlpExporter()`: logs never go to OTLP. Exporter configured only by `OTEL_EXPORTER_OTLP_*` env.
- OpenTelemetry .NET `1.20.1` (`OpenTelemetry.Exporter.OpenTelemetryProtocol`). Traces export on `BatchExportProcessor` worker thread, metrics on `PeriodicExportingMetricReader` thread. Neither runs on the delivery path. `OtlpExporterOptions.HttpClientFactory` exists, headers from `OTEL_EXPORTER_OTLP_HEADERS` are static.
- Telemetry config lives in Host only. `Pernix.OutboxRelay.Hosting` embedders compose their own OTel (`docs/configuration.md` "Logs and telemetry").
- `docs/configuration.md`: "An unreachable OTLP collector does not affect startup."
- Core token providers (ADR 0017 D2, D5): `ITokenProvider`, `AccessToken(Value, ExpiresAt, Principal)` (`ToString()` hides value), `TokenProviderSection` (`OutboxRelay:TokenProviders:<name>`, `Kind` + `<Kind>` block, `Contains`, `Get`, `IRelaySectionValidator`), one `CachedTokenProvider` per name: fresh = completed `ValueTask`, no lock, no alloc. Stale = single-flight fetch, refresh at expiry minus `min(5 min, lifetime/2)`. Failure not cached. Caller cancellation does not cancel shared fetch. `TokenFailure.Describe` = safe failure text.
- `Credentials.Google` (ADR 0017 D1, D7, ADR 0018): `IGoogleAccessTokenSource` / `ApplicationDefaultAccessTokenSource` (ADC via `Google.Apis.Auth`, scopes, account email, `requireOAuthAccessToken`), kinds `GoogleManagedKafka`, `GoogleCloudSql`, `GoogleOptionsValidation`, `AddGoogleCredentials()`, events 400-402.
- Precedent for bearer-to-verified-server floor: ADR 0018 D3 (TLS or local host only).

Google Telemetry API facts (verified 2026-12-01 against Google docs, cited in Sources):
- Per-signal paths `https://telemetry.googleapis.com/v1/traces`, `/v1/metrics` (and `/v1/logs`, unused here). OTLP/HTTP (protobuf) at `https://telemetry.googleapis.com`. gRPC at `telemetry.googleapis.com:443` (Google-built collector uses both). Both protocols supported.
- OAuth scopes: traces `https://www.googleapis.com/auth/trace.append` or `cloud-platform`. Metrics `https://www.googleapis.com/auth/monitoring.write` or `cloud-platform`. IAM: `roles/telemetry.tracesWriter` (traces), `roles/monitoring.metricWriter` (metrics). APIs to enable: Telemetry API, Cloud Monitoring API, Cloud Trace API.
- Project attribution: resource attribute `gcp.project_id` required (Google collector guides set it with a `resource` processor from `GOOGLE_CLOUD_PROJECT`). `x-goog-user-project` header = quota/billing project, shown with user credentials (`gcloud auth print-access-token`). Google warns that a duplicate `x-goog-user-project` (set in `OTEL_EXPORTER_OTLP_HEADERS` and also by an auth layer) fails requests.

Decisions taken here:
- **D1. Reference lives in a Host-owned section: `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider`.** Names an `OutboxRelay:TokenProviders` entry. Under `OutboxRelay` so it sits next to the provider it names and goes through the same configuration-stage validation. `Otlp` because it configures the OTLP exporter only. `AuthorizationTokenProvider` says the token fills the `Authorization` header (same shape as `PasswordTokenProvider`, `Sasl.TokenProvider`). Validator registered by the Host, not Hosting or Core, so embedders' own OTel stays theirs. Rejected: new `OTEL_*` env var (not standard OTel, would read as SDK-owned), key at config root (outside relay validation), `Telemetry:BearerTokenProvider` (scheme detail in name, no exporter in path).
- **D2. One reference covers traces and metrics.** Both pipelines export to the same `OTEL_EXPORTER_OTLP_ENDPOINT`. One provider, one per-name cache, one token for both (default scopes cover both signals). Per-signal references rejected: no current need, doubles surface.
- **D3. Token goes in per request, not in static headers.** Header value built per token (once per refresh), set on each export request. Static `Authorization` in `OTEL_EXPORTER_OTLP_HEADERS` (or per-signal variant) with the reference set = startup failure, no silent precedence.
- **D4. Bearer only to https or loopback.** With the reference set, the effective endpoint of each signal SHALL be `https`, or `http` to a loopback host (`localhost`, `127.0.0.0/8`, `::1`: collector sidecar). Same stance as ADR 0018 D3, no off switch.
- **D5. Export failure stays a telemetry failure.** Token fetch failure or timeout fails that export batch only (SDK drops/retries per its own policy). No exception reaches the relay, health, readiness or delivery. Startup never waits on or fails because of a token fetch for telemetry (keeps "unreachable OTLP collector does not affect startup").
- **D6. Project attribution is operator config, not derived.** `gcp.project_id` goes in via standard `OTEL_RESOURCE_ATTRIBUTES` (already supported, env detector wins). `x-goog-user-project` (non-secret, static) via `OTEL_EXPORTER_OTLP_HEADERS` when wanted. Relay neither adds nor derives either: unopinionated, vendor-neutral Host, no hidden metadata call, no duplicate-header risk. Runbook example carries `gcp.project_id`. See Q1.
- **D7. New kind `GoogleCloudTelemetry`.** Plain ADC OAuth access token, default scopes `trace.append` + `monitoring.write` (least privilege, both signals), `Scopes` override (e.g. `cloud-platform`). Name follows the Google API it targets (Telemetry API), parallel to `GoogleCloudSql`.

## Alignment with Product Vision

`docs/product.md` "Configured only": Google telemetry export needs config, no relay code. "Transports added as modules": Google code stays in `Credentials.Google`, Host consumes only the Core token contract. Observability does not affect delivery: telemetry failures never touch at-least-once delivery.

## Goals

- **G1.** With `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider` set, every OTLP trace and metric export request carries `Authorization: Bearer <current token>` from the named provider, over `grpc` and `http/protobuf`.
- **G2.** Without the reference, OTLP export behavior and config are exactly as today.
- **G3.** `Credentials.Google` ships kind `GoogleCloudTelemetry`: ADC OAuth access token, default scopes `trace.append` + `monitoring.write`. Image registers it.
- **G4.** Token fetch never blocks beyond a bound, never throws into the relay, never affects startup, health, readiness or delivery. Export recovers without restart once the provider recovers.
- **G5.** Misconfiguration (unknown provider, static `Authorization` conflict, insecure endpoint) fails at configuration stage, before any network call.
- **G6.** No token or ADC material in logs, telemetry, fault text or validation messages. Logs still never go to OTLP.
- **G7.** Delivery hot path unchanged. Allocation guard ceilings unchanged (ADR 0005). Fresh token on export path: no per-export allocation for the header beyond the SDK's own.
- **G8.** Docs (configuration, runbook Cloud Run + Telemetry API example, unit-test validated), ADR.

## Non-goals

- **NG1.** OTLP logs export. Logs must never go to OTLP (existing rule).
- **NG2.** Deriving `gcp.project_id` or `x-goog-user-project` (D6, Q1).
- **NG3.** Per-signal token providers or per-signal endpoints beyond what `OTEL_EXPORTER_OTLP_*` already offers (D2).
- **NG4.** Embedder API (`Pernix.OutboxRelay.Hosting`) for authorized OTLP export. Embedders own their OTel pipeline. They can call `TokenProviderSection.Get` themselves. See Q2.
- **NG5.** Google Cloud Trace/Monitoring native exporters, Google-built collector, `googleclientauth`. OTLP only.
- **NG6.** Changes to instrumentation, metric names, temporality, resource detection or sampling.
- **NG7.** IAM role grants, API enablement. Operator prerequisite, documented in runbook only.
- **NG8.** Changes to `CachedTokenProvider` refresh margin, token contract, or existing kinds.
- **NG9.** Hot reload. Read at start like all relay config.
- **NG10.** Release (relay/v1.3.0 by foreman).

## Requirements

### Requirement 1: Authorization token provider reference

**User Story:** As operator, I want the OTLP exporter to name a token provider as its bearer source, so that authenticated telemetry export needs config only and misconfiguration fails at start.

#### Acceptance Criteria

1. WHEN `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider` absent THEN traces and metrics export SHALL be exactly as today (same exporters, same env config, no new check, no token provider resolved).
2. WHEN set THEN it SHALL name an entry in `OutboxRelay:TokenProviders` (case-insensitive). IF not THEN configuration stage SHALL fail with `Telemetry.Otlp.AuthorizationTokenProvider: token provider '<name>' is not defined in TokenProviders` (wording per design, same shape as `Sasl.TokenProvider`, `PasswordTokenProvider`).
3. IF set AND value empty or whitespace THEN configuration stage SHALL fail naming the path.
4. IF `OutboxRelay:Telemetry` contains any key other than `Otlp`, or `Otlp` any key other than `AuthorizationTokenProvider` THEN configuration stage SHALL fail naming the path (`unknown setting '<key>'`).
5. IF set AND `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TRACES_HEADERS` or `OTEL_EXPORTER_OTLP_METRICS_HEADERS` contains an `Authorization` header (case-insensitive) THEN configuration stage SHALL fail naming the variable and header name, never the value.
6. WHEN set THEN traces and metrics SHALL share the one per-name cache of that provider (ADR 0017 D5), also shared with any Kafka or PostgreSQL use of the same name.
7. WHEN `OutboxRelay:Telemetry` validated THEN failures SHALL appear in the same configuration-stage failure list as other `OutboxRelay` sections (`RelayStartupValidator`), before any network call.

### Requirement 2: Bearer header per export request

**User Story:** As operator, I want every export request to carry the current token, so that short-lived tokens work for the life of the process.

#### Acceptance Criteria

1. WHEN a trace or metric export request is sent AND the reference set THEN request SHALL carry exactly one `Authorization: Bearer <AccessToken.Value>` header from the named provider.
2. WHEN `OTEL_EXPORTER_OTLP_PROTOCOL` (or per-signal variant) is `grpc` or `http/protobuf` THEN AC1 SHALL hold for both. IF the design finds a protocol cannot carry a per-request header in OTel `1.20.1` THEN configuration stage SHALL fail for that protocol with the reference set (no silent unauthenticated export).
3. WHEN provider token rotates THEN next export request SHALL use the new value. No restart.
4. WHEN cached token fresh THEN header lookup SHALL complete synchronously, no network I/O, no lock.
5. WHEN other headers configured in `OTEL_EXPORTER_OTLP_*HEADERS` (e.g. `x-goog-user-project`) THEN they SHALL be sent unchanged beside `Authorization`.
6. WHEN SDK retries an export (transient failure) THEN each attempt SHALL carry the then-current token.

### Requirement 3: Endpoint security floor

**User Story:** As security reviewer, I want bearer tokens sent only to a verified endpoint, so that a token cannot leak over plaintext.

#### Acceptance Criteria

1. IF the reference set AND the effective traces or metrics endpoint (from `OTEL_EXPORTER_OTLP_ENDPOINT`, per-signal variant, or SDK default) uses `http` AND host is not loopback THEN configuration stage SHALL fail naming the variable and the rule, never other URL parts beyond scheme and host.
2. WHEN host is loopback THEN `http` SHALL be allowed. Loopback = literal `localhost` (case-insensitive), IPv4 literal in `127.0.0.0/8`, IPv6 `::1` (bracketed or not). Text only, no DNS. Same classification as ADR 0018 (design may share the code).
3. WHEN `https` THEN server certificate and hostname SHALL be verified by the platform (system CA store). Relay SHALL add no verification off switch.
4. WHEN the reference absent THEN no endpoint check SHALL apply (today's behavior).

### Requirement 4: Failure isolation and bounds

**User Story:** As operator, I want telemetry auth failures to stay telemetry failures, so that a token outage never affects delivery, health or startup.

#### Acceptance Criteria

1. WHEN token fetch fails during an export THEN that export SHALL fail (no request sent without `Authorization`), the exporter SHALL return failure to the SDK, and no exception SHALL propagate to the relay, the export thread's owner, health checks or delivery.
2. WHEN token fetch is slow THEN wait for it SHALL be bounded by the exporter timeout (`OTEL_EXPORTER_OTLP_TIMEOUT` or per-signal variant, SDK default 10 s). IF bound elapses THEN export SHALL fail as AC1. Shared fetch SHALL continue in the cache so a later export can use it.
3. WHEN token fetch fails THEN relay SHALL log a Warning naming provider and `TokenFailure.Describe`, at most once per failure streak plus one Information on recovery (rate limit per design), so a 60 s metric interval cannot flood logs.
4. WHEN relay starts THEN no telemetry token fetch SHALL be awaited by startup, and fetch failure SHALL NOT fail startup, readiness (`/readyz`) or liveness.
5. WHEN provider recovers THEN next export SHALL succeed without restart.
6. WHEN host stops THEN final telemetry flush SHALL be bounded by the exporter timeout per signal, SHALL NOT throw, and SHALL NOT consume the relay stop budget (ADR 0016) beyond what the SDK flush already takes today.
7. WHEN the token provider is disposed (host stop) during an export THEN export SHALL fail quietly (no unobserved exception, no crash).
8. WHEN any token failure occurs THEN no outbox row SHALL be affected.

### Requirement 5: Google Cloud Telemetry token provider kind

**User Story:** As GCP operator, I want a Telemetry API token provider in the image, so that the relay exports traces and metrics to Google Cloud with its service account by config only.

#### Acceptance Criteria

1. WHEN `AddGoogleCredentials()` called THEN it SHALL register kind `GoogleCloudTelemetry` beside `GoogleManagedKafka` and `GoogleCloudSql`. Repeat calls SHALL add nothing.
2. WHEN `GoogleCloudTelemetry` fetches THEN it SHALL obtain an OAuth2 access token from ADC through `IGoogleAccessTokenSource` with scopes `https://www.googleapis.com/auth/trace.append` and `https://www.googleapis.com/auth/monitoring.write` unless `Scopes` set. Token SHALL be an OAuth access token (token endpoint or metadata server), not a self-signed JWT (design confirms Telemetry API stance, reuses `requireOAuthAccessToken` if needed).
3. WHEN token returned THEN `AccessToken.Value` SHALL be the raw access token, `ExpiresAt` its expiry. `Principal` SHALL be the ADC account email when resolvable, else null (used for identity log only).
4. WHEN kind settings bound THEN binding SHALL be strict (unknown key fails), `Scopes[i]` absolute https URI, `Scopes` non-empty when set (rules of `GoogleOptionsValidation`). Only setting: `Scopes`.
5. WHEN first token fetched THEN identity log (event 400 or sibling) SHALL name provider, credential type and account email, never the token.
6. WHEN several Google kinds configured THEN existing kinds' behavior SHALL be unchanged.
7. WHEN `.nuspec` inspected THEN Core, Hosting, `Destination.*`, `Outbox.PostgreSql` SHALL NOT depend on `Credentials.Google` or `Google.Apis.*` (existing `PackageGraphTests` stay green). Host is the only consumer that wires telemetry auth.

### Requirement 6: Secrets never logged or exported

**User Story:** As security reviewer, I want no secret in relay output, so that logs and traces are safe to ship.

#### Acceptance Criteria

1. WHEN any validation, log, fault or exception text built THEN it SHALL NOT contain token values, `Authorization` header values, `OTEL_EXPORTER_OTLP_*HEADERS` values or ADC key material.
2. WHEN export HTTP requests are made THEN they SHALL NOT be traced by relay instrumentation (no self-tracing span carrying headers). Design confirms the exporter's HttpClient is outside any HttpClient instrumentation.
3. WHEN tests run THEN a test SHALL capture all log output across an export run with token success, rotation, failure and recovery, and assert every fake token value is absent.
4. WHEN host configured THEN logs SHALL still never be exported to OTLP (no logging pipeline, no `UseOtlpExporter()`). A test SHALL assert it.

### Requirement 7: Performance

**User Story:** As maintainer, I want telemetry auth off the delivery path and cheap on the export path, so that throughput and allocation ceilings do not move.

#### Acceptance Criteria

1. WHEN delivery runs THEN no token or telemetry-auth code SHALL run on it.
2. WHEN allocation guard runs THEN `AllocationCeilings` values and guard cells SHALL be unchanged and pass.
3. WHEN cached token fresh THEN per-export header work SHALL allocate nothing (header value string built once per token, reused until rotation). Design states the measure and a test asserts it.
4. WHEN token stale THEN at most one fetch per refresh per provider name SHALL run (ADR 0017 D5), regardless of signal count or concurrent exports.

### Requirement 8: Tests

**User Story:** As maintainer, I want export-level tests for telemetry auth, so that header, rotation, failure and bounds are proven without GCP.

#### Acceptance Criteria

1. WHEN integration tests run THEN a local fake OTLP receiver (HTTP and gRPC) SHALL record request headers, and a fake token provider kind registered through the public contract SHALL supply tokens.
2. WHEN header test runs THEN traces and metrics requests SHALL carry `Authorization: Bearer <fake token>` for both protocols, and other configured headers unchanged.
3. WHEN rotation test runs THEN after the fake token changes, later exports SHALL carry the new value with no restart.
4. WHEN failure test runs THEN failing provider SHALL make exports fail with no request lacking `Authorization` reaching the receiver, relay SHALL stay ready and keep delivering, and recovery SHALL resume export.
5. WHEN slow-provider test runs THEN export SHALL fail within the exporter timeout and the next export SHALL use the completed fetch.
6. WHEN absent-reference test runs THEN exporter wiring and requests SHALL match today (no `Authorization` added, no provider resolved).
7. WHEN config validation tested THEN each configuration-stage failure in Req1, Req2 AC2, Req3 and Req5 SHALL have a unit test asserting path and absence of secret value. Req3 AC2 host cases: `localhost`, `LOCALHOST`, `127.0.0.1`, `127.1.2.3`, `::1`, `[::1]` allowed over `http`, `10.0.0.5`, `collector.internal`, `128.0.0.1`, `::2` refused over `http`, any host allowed over `https`.
8. WHEN `GoogleCloudTelemetry` tested THEN tests SHALL run without GCP access (fake `IGoogleAccessTokenSource`), covering default scopes, `Scopes` override, expiry, principal, strict binding.

### Requirement 9: Docs, example, ADR

**User Story:** As operator, I want a copy-paste Cloud Run + Google Cloud Observability config, so that I deploy without reading code.

#### Acceptance Criteria

1. WHEN `docs/configuration.md` read THEN it SHALL document `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider`, the absent-reference passthrough, the `Authorization` header conflict rule, the endpoint floor (Req3), failure isolation (Req4), new failure messages, and kind `GoogleCloudTelemetry` under Token providers (scopes, `Scopes` override).
2. WHEN `docs/runbook.md` read THEN a Cloud Run + Google Cloud Observability section SHALL give prerequisites (enable Telemetry, Cloud Trace, Cloud Monitoring APIs; `roles/telemetry.tracesWriter` and `roles/monitoring.metricWriter` on the service account), deploy command, complete `relay.env.yaml` (`OTEL_EXPORTER_OTLP_ENDPOINT=https://telemetry.googleapis.com`, `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`, `OTEL_RESOURCE_ATTRIBUTES` with `gcp.project_id=<project>`, `OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider`, `GoogleCloudTelemetry` provider, no static `Authorization`), the `x-goog-user-project` note (only for user credentials, set once, duplicates fail), the gRPC variant, and troubleshooting rows (403 missing role, 400/rejected without `gcp.project_id`, token failure warnings).
3. WHEN unit tests run THEN a test (sibling of `CloudRunManagedKafkaExampleTests`) SHALL load the runbook's `relay.env.yaml` block and pass configuration-stage validation.
4. WHEN spec closes THEN an ADR SHALL record D1-D7.

## Non-Functional Requirements

### Code Architecture and Modularity
- Telemetry auth wiring lives in `Pernix.OutboxRelay.Host` (`Telemetry/`). Host consumes Core token contract only. No Google type in Host telemetry code.
- Google code only in `Credentials.Google`. New kind reuses `IGoogleAccessTokenSource`, no second ADC path.
- Reference validation, endpoint floor and header injection each one unit, separate from `TelemetryRegistration` wiring.
- No Core change beyond what design proves necessary. Core names no concrete kind (ADR 0012 D4).

### Performance
- Delivery path and allocation ceilings unchanged (Req7).
- Fresh token: zero per-export allocation for the header. One fetch per refresh per provider name.

### Security
- Bearer token only over `https` with platform verification, or to loopback (Req3).
- Static `Authorization` and token provider never both set (Req1 AC5).
- Req6 applies to every new path.

### Reliability
- Telemetry auth failure = failed export only. Startup, health, readiness, delivery unaffected (Req4).
- Every wait bounded by exporter timeout. Recovers without restart.

### Usability
- Config-stage failures name section-relative paths or env var names, never values.
- Names say what they do: `Telemetry:Otlp:AuthorizationTokenProvider`, `GoogleCloudTelemetry`, `Scopes`.
- Vendor-neutral: any registered kind (fake, future non-Google) works with the same reference.

## Open questions

1. [ ] Q1. Project attribution (D6). Proposed: operator sets `gcp.project_id` via `OTEL_RESOURCE_ATTRIBUTES` and optional `x-goog-user-project` via `OTEL_EXPORTER_OTLP_HEADERS`; relay derives nothing, no startup check (relay cannot know the endpoint is Google without coupling Host to a kind). Alternative: `GoogleCloudTelemetry` setting `ProjectId` and relay adds `gcp.project_id` and/or `x-goog-user-project` (more convenience, Host couples to Google semantics, duplicate-header risk). Confirm proposal?
2. [ ] Q2. Embedders (NG4). Proposed: image (Host) only. Alternative: public helper in Hosting so embedders get `AuthorizationTokenProvider` too (adds OTLP exporter dependency to Hosting or a new package). Confirm Host only?
3. [ ] Q3. Names (D1, D7). Proposed `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider` and kind `GoogleCloudTelemetry`. Confirm or rename?

## Sources

- [OTLP support in Google Cloud Observability](https://docs.cloud.google.com/stackdriver/docs/otlp/overview)
- [REST Telemetry (OTLP) API reference](https://docs.cloud.google.com/stackdriver/docs/reference/telemetry/api) (traces scopes `trace.append` / `cloud-platform`)
- [Method: v1.metrics.post](https://docs.cloud.google.com/stackdriver/docs/reference/telemetry/v1.metrics.post) (metrics scopes `monitoring.write` / `cloud-platform`)
- [Migrate from the Trace exporter to the OTLP endpoint](https://docs.cloud.google.com/stackdriver/docs/instrumentation/migrate-to-otlp-endpoints) (`x-goog-user-project` duplicate warning)
- [Deploy Google-Built OpenTelemetry Collector on GKE](https://docs.cloud.google.com/stackdriver/docs/instrumentation/opentelemetry-collector-gke) (`gcp.project_id` required)
- [Deploy Google-Built OpenTelemetry Collector on Compute Engine](https://docs.cloud.google.com/stackdriver/docs/instrumentation/opentelemetry-collector-gce) (gRPC `telemetry.googleapis.com:443`)
- [Use SDKs to send metrics from applications](https://docs.cloud.google.com/stackdriver/docs/otlp-metrics/use-sdks)
- [Use curl to write OTLP logs to the Telemetry API](https://docs.cloud.google.com/stackdriver/docs/otlp-logs/write-logs-to-api) (`X-Goog-User-Project` with user token)
