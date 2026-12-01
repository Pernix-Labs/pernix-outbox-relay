# 0020. Authorize OTLP export with a bearer header from a named token provider

**Status:** Accepted
**Date:** 2026-12-01
**Deciders:** Apostolos Stephanou
**Related specs:** [2026-12-01-otlp-google-auth](../specs/2026-12-01-otlp-google-auth/)

## Context

The image (`Pernix.OutboxRelay.Host`) exports traces and metrics through `AddOtlpExporter()` on OpenTelemetry .NET `1.20.1`, configured only by `OTEL_EXPORTER_OTLP_*` env. Logs never go to OTLP. Google Cloud Observability takes OTLP at `https://telemetry.googleapis.com` (`http/protobuf` and `grpc`) and requires an OAuth2 bearer token from Application Default Credentials (ADC). On Cloud Run that token lives about one hour. `OTEL_EXPORTER_OTLP_HEADERS` is read once at start, so a static header cannot carry it, and an adopter could not export relay telemetry to Google Cloud without a collector.

[ADR 0017](./0017-kafka-security-block-and-core-token-providers.md) added Core-owned named token providers (`OutboxRelay:TokenProviders:<name>`, one single-flight `CachedTokenProvider` per name) and `Pernix.OutboxRelay.Credentials.Google`. [ADR 0018](./0018-postgresql-password-from-named-token-provider.md) reused them for the PostgreSQL password and set the bearer floor: TLS or a local host only.

The Telemetry API needs scope `trace.append` (traces) and `monitoring.write` (metrics), or `cloud-platform`, IAM roles `roles/telemetry.tracesWriter` and `roles/monitoring.metricWriter`, and resource attribute `gcp.project_id`. Google warns that a duplicate `x-goog-user-project` header fails requests.

Constraints:

- Product principle "configured only": authorized export needs configuration, no relay code.
- Telemetry must never affect startup, readiness or delivery. "An unreachable OTLP collector does not affect startup" stays true.
- [ADR 0005](./0005-allocation-conscious-hot-path.md): the delivery path and allocation guard ceilings stay unchanged.
- [ADR 0012](./0012-lean-hosting-and-role-named-provider-packages.md): Core names no concrete kind, and Host telemetry code must not reference Google types.
- No token, header value or ADC material in logs, telemetry, fault text or validation messages.

Exporter facts proven by a probe against `OpenTelemetry.Exporter.OpenTelemetryProtocol` `1.20.1` (net10.0, 2026-12-01):

- `OtlpExporterOptions.HttpClientFactory` is invoked once per exporter for both `grpc` and `http/protobuf`. Its XML doc says HttpProtobuf only, which is stale.
- `grpc` enters the handler through `SendAsync` (HTTP/2, `RequestVersionExact`). `http/protobuf` enters through sync `Send` (HTTP/1.1).
- An exception from the handler is caught by the exporter. The export fails and nothing escapes `ForceFlush`.
- `TimeoutMilliseconds` does not bound a slow handler when `HttpClient.Timeout` is infinite. The exporter passes no deadline of its own, so `HttpClient.Timeout` is the bound.

A finding of the implementation (task 4) corrected design C1. `AddOtlpExporter()` in `1.20.1` reads only the generic `OTEL_EXPORTER_OTLP_ENDPOINT`, `PROTOCOL`, `HEADERS` and `TIMEOUT`. The per-signal `OTEL_EXPORTER_OTLP_TRACES_*` and `OTEL_EXPORTER_OTLP_METRICS_*` variables are read only by `UseOtlpExporter()`, which the image does not call. Design C1 gave the signal variables precedence, so a cleartext generic endpoint with `https` signal endpoints passed the floor while the exporter sent the bearer over cleartext.

## Decision

The image's OTLP exporter names a Core token provider in `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider`, and a `DelegatingHandler` plugged in through `OtlpExporterOptions.HttpClientFactory` puts `Authorization: Bearer <token>` on every trace and metric export request, only to `https` or a loopback host, with kind `GoogleCloudTelemetry` in `Pernix.OutboxRelay.Credentials.Google`.

- **D1. The reference lives in a Host-owned section: `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider`.** It names an `OutboxRelay:TokenProviders` entry, case-insensitive. It sits under `OutboxRelay` next to the provider it names and joins the same configuration-stage failure list (`RelayStartupValidator`). `Otlp` because it configures the OTLP exporter only. `AuthorizationTokenProvider` says the token fills the `Authorization` header, same shape as `PasswordTokenProvider` and `Sasl.TokenProvider`. The Host registers the validator, not Hosting or Core. An undefined name fails with `Telemetry.Otlp.AuthorizationTokenProvider: token provider '<name>' is not defined in TokenProviders`. An empty value and any unknown key under `Telemetry` or `Telemetry:Otlp` fail naming the path. Without the key, export is exactly as before and no provider is resolved.
- **D2. One reference covers traces and metrics.** Both exporters use one endpoint, so one provider, one per-name cache and one token serve both. The cache is shared with any Kafka cluster or outbox naming the same entry.
- **D3. The token goes in per request, not in static headers.** The header string is built once per token and set on each request. An `Authorization` header in `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TRACES_HEADERS` or `OTEL_EXPORTER_OTLP_METRICS_HEADERS` with the reference set fails the configuration stage, naming the variable and header, never the value. The two per-signal variables are ignored by the exporter but still checked. Other static headers are sent unchanged.
- **D4. Bearer only to `https` or loopback.** With the reference set, the effective endpoint must be `https`, or `http` to `localhost` (any case), `127.0.0.0/8` or `::1`, by text, no DNS, IPv4-mapped refused. Same stance as ADR 0018 D3, no off switch. The effective endpoint is resolved as `AddOtlpExporter()` resolves it: `OTEL_EXPORTER_OTLP_ENDPOINT`, else the SDK default for `OTEL_EXPORTER_OTLP_PROTOCOL` (`http://localhost:4317` for `grpc`, `http://localhost:4318` for `http/protobuf`). Per-signal endpoint and protocol variables are not read (task 4 finding, coordinator ruling O1, commit `1dbb72b`). Integration test I6 pins this resolution against the SDK's own `OtlpExporterOptions` for both signals.
- **D5. An export failure stays a telemetry failure.** A token fetch failure or timeout fails that export request. No request goes out without `Authorization`. The handler throws `OtlpAuthorizationException` (no inner exception), the exporter catches it, and the SDK drops or retries the batch by its own policy. Nothing reaches startup, health, readiness or delivery. Startup never waits on a telemetry token. Event 10 `OtlpAuthorizationFailed` (Warning) logs once per failure streak and event 11 `OtlpAuthorizationRecovered` (Information) once on recovery.
- **D6. Project attribution is operator config, not derived.** `gcp.project_id` comes from `OTEL_RESOURCE_ATTRIBUTES`, and `x-goog-user-project`, when wanted, from `OTEL_EXPORTER_OTLP_HEADERS`. The relay adds neither, keeping the Host vendor-neutral, with no hidden metadata call and no duplicate-header risk.
- **D7. Kind `GoogleCloudTelemetry`.** `AddGoogleCredentials()` registers it beside `GoogleManagedKafka` and `GoogleCloudSql`. It takes a plain ADC OAuth access token through `IGoogleAccessTokenSource`, default scopes `https://www.googleapis.com/auth/trace.append` and `https://www.googleapis.com/auth/monitoring.write`, overridable by `Scopes` (the only setting, strict binding). `requireOAuthAccessToken` keeps a key-file credential off self-signed JWTs, because no Google doc confirms JWT acceptance at `telemetry.googleapis.com`. `Principal` is the account email when resolvable. The first fetch logs event 400. `ApplicationDefaultAccessTokenSource` takes a list of default scopes, and the existing kinds pass their single scope unchanged.
- **D8. The handler is wired through the options pipeline.** `AddOtlpAuthorization(name)` registers `Configure<OtlpExporterOptions>` that sets `HttpClientFactory` to `OtlpAuthorizedHttpClientFactory.Create(options)`. Each exporter gets its own `HttpClient` over `OtlpAuthorizationHandler` and a `SocketsHttpHandler` with `AllowAutoRedirect = false`, so no bearer follows a redirect. `HttpClient.Timeout` = the exporter `TimeoutMilliseconds` bounds token wait plus send. The handler overrides both `Send` (`http/protobuf`) and `SendAsync` (`grpc`). The token provider is resolved on the first request, never at registration. Integration test I1 proved that the SDK routes both trace and metric exporter options through this hook, so the design's fallback (per-call `AddOtlpExporter(o => …)` delegates) was not applied.
- **D9. A fresh token costs no allocation per request.** `OtlpBearerHeader` keeps the `"Bearer <token>"` string keyed by reference identity of `AccessToken.Value`, which `CachedTokenProvider` returns unchanged until rotation. A fresh token returns a completed `ValueTask<string>` with no lock and no allocation. Two allocations per rotation. A timed-out wait does not cancel the shared fetch (ADR 0017 D5), so a later export uses it.

Gate rulings (2026-12-01):

- **Q1.** Attribution goes through standard OTel env as D6. The runbook Cloud Run example is complete: endpoint, protocol, `gcp.project_id`, token provider entry, IAM roles, and a symptom row for data rejected without `gcp.project_id`.
- **Q2.** Image (Host) only. `docs/embedding.md` says embedders own their OTel pipeline and shows how to reuse a token provider (`TokenProviderSection.Get`) in their own handler.
- **Q3.** Names `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider` and `GoogleCloudTelemetry` confirmed.
- **Design gate (foreman).** The sync `Send` wait on a stale token must honour the request cancellation token. A hanging provider must fail a sync export within the exporter timeout and leave no thread-pool thread blocked. The handler waits with `WaitAsync(ct)` on the exporter's own thread and observes the abandoned task's fault.

## Alternatives considered

- **A static `Authorization` in `OTEL_EXPORTER_OTLP_HEADERS`** — read once at start, so a one-hour token expires under a running relay.
- **An OpenTelemetry Collector sidecar with the `googleclientauth` extension** — works without relay code, but adds a container, its config and its failure modes to every deployment for one header.
- **The relay derives `gcp.project_id` or `x-goog-user-project`** — couples the Host to Google semantics, needs a metadata call or a `ProjectId` setting, and risks the duplicate header Google warns about (Q1).
- **Per-signal token providers or references** — no current need, doubles the surface, and the exporter uses one endpoint for both signals.
- **A new `OTEL_*` env var for the reference** — not standard OTel and would read as SDK-owned.
- **A key at the config root or `Telemetry:BearerTokenProvider`** — outside relay validation, or names the scheme and not the exporter.
- **A public Hosting helper for embedders** — adds an OTLP exporter dependency to Hosting or a new package (Q2).
- **Refusing `grpc` with the reference set** — not needed, the probe showed the factory serves both protocols.
- **Resolving per-signal endpoint variables first (design C1 as written)** — differs from what `AddOtlpExporter()` reads, and let a cleartext generic endpoint bypass the floor.
- **Switching the image to `UseOtlpExporter()` to honour per-signal variables** — changes the exporter wiring of every deployment, outside this change.

## Consequences

- **No new package and no new third-party dependency.** Host telemetry code references only Core's `TokenProviderSection`, `ITokenProvider`, `AccessToken` and `TokenFailure`. Core, Hosting, `Destination.*` and `Outbox.PostgreSql` are unchanged. `PackageGraphTests` stays green. Dockerfile and `Directory.Packages.props` are unchanged.
- **Host-only feature.** Embedders of `Pernix.OutboxRelay.Hosting` compose their own OTel pipeline and can reuse a token provider themselves.
- **New log events** 10 `OtlpAuthorizationFailed` and 11 `OtlpAuthorizationRecovered`. IDs 10-19 are reserved for Host telemetry. Neither carries a token or header value.
- **New kind** `GoogleCloudTelemetry` in `Credentials.Google`, registered by the image. Event 400 is reused for its identity log.
- The delivery path and allocation guard ceilings are unchanged. Token code runs only on OTel exporter threads.
- The image's exporter ignores per-signal `OTEL_EXPORTER_OTLP_TRACES_*` and `OTEL_EXPORTER_OTLP_METRICS_*` variables. Traces and metrics share one endpoint, protocol, header set and timeout, and `docs/configuration.md` says so. A move to `UseOtlpExporter()` must revisit D4 and test I6.
- The relay does not inspect export responses. A rejected token (401, 403) or rejected data (400) shows only in the SDK's self-diagnostics, covered by runbook troubleshooting rows.
- A final flush at host stop is bounded by the exporter timeout and outside the relay stop budget ([ADR 0016](./0016-configurable-stop-budget.md)), as before.
- CI has no GCP access. Token acceptance at `telemetry.googleapis.com`, the default scopes and the IAM roles are proven only by the post-release forvox smoke on Cloud Run, which uses the runbook example unchanged. Integration tests use a fake kind against a local fake OTLP receiver.
- Hot reload of the reference and provider settings stays unsupported.
