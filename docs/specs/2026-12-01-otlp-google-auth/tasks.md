---
status: approved
createdAt: 2026-12-01T17:33:24Z
updatedAt: 2026-12-01T19:14:32Z
approvedAt: 2026-12-01T17:34:01Z
completedAt: 2026-12-01T19:14:32Z
---

# Tasks: OTLP export authorization from named token providers (Google Cloud Telemetry API)

**Spec ID:** 2026-12-01-otlp-google-auth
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
- Names, keys, failure texts, event ids, file names: design.md C1-C8, "Data Models", "Error Handling", "Testing Strategy", "Docs". Requirement refs (ReqN ACm) point to requirements.md. Design wins on wording.
- Dirs: Host telemetry `src/Pernix.OutboxRelay.Host/Telemetry/`, Google `src/Pernix.OutboxRelay.Credentials.Google/`, unit tests `tests/Pernix.OutboxRelay.Unit.Tests/`, integration tests `tests/Pernix.OutboxRelay.Integration.Tests/`.
- Core, Hosting, `Destination.*`, `Outbox.PostgreSql`: no change. Delivery hot path untouched (ADR 0005). `AllocationCeilings` values not changed.
- Without `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider`, OTLP export is exactly today's `AddOtlpExporter()` for traces and metrics (Req1 AC1). Logs never go to OTLP: no `WithLogging`, no `UseOtlpExporter()` (Req6 AC4).
- No token, `Authorization` value, `OTEL_EXPORTER_OTLP_*HEADERS` value or ADC material in any log, exception, validation text (Req6). Provider failure text only via `TokenFailure.Describe` or `timeout`. Exceptions thrown into the OTel exporter carry no inner exception.
- Unit tests: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` (narrow with `--filter-namespace`). Integration: `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests` (Docker needed).
- Build gate: `dotnet build OutboxRelay.slnx` clean under `TreatWarningsAsErrors`, `NuGetAuditMode=all`, `NuGetAuditLevel=high` (`Directory.Build.props`). No new package references.
- Commit only your own task's files: stage explicit paths and `git commit -- <paths>`.

## Google

- [ ] 1 `Credentials.Google`: kind `GoogleCloudTelemetry`
  - Isolation: worktree
  - Files: src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudTelemetryOptions.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudTelemetryTokenProviderFactory.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudTelemetryTokenProvider.cs, src/Pernix.OutboxRelay.Credentials.Google/ApplicationDefaultAccessTokenSource.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleManagedKafkaTokenProviderFactory.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCloudSqlTokenProviderFactory.cs, src/Pernix.OutboxRelay.Credentials.Google/GoogleCredentialsServiceCollectionExtensions.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleCloudTelemetryTokenProviderFactoryTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleCloudTelemetryTokenProviderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/ApplicationDefaultAccessTokenSourceTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleManagedKafkaTokenProviderFactoryTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Google/GoogleCloudSqlTokenProviderFactoryTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green; existing `GoogleManagedKafka*`, `GoogleCloudSql*` and `PackageGraphTests` assertions unchanged and passing (edits to their test files limited to the `defaultScopes` ctor signature and the registration-count assertion)
  - Purpose: Req5 AC1-AC7, Req8 AC8. Design C8.
  - `ApplicationDefaultAccessTokenSource`: both internal ctors take `IReadOnlyList<string> defaultScopes` instead of `string defaultScope`. `scopes is { Count: > 0 } ? [.. scopes] : [.. defaultScopes]`, throw when `defaultScopes` is empty. `GoogleManagedKafkaTokenProviderFactory` and `GoogleCloudSqlTokenProviderFactory` pass `[TheirDefaultScope]`, with behavior unchanged.
  - `GoogleCloudTelemetryOptions` (public sealed): `string[]? Scopes`. `public static readonly IReadOnlyList<string> DefaultScopes = ["https://www.googleapis.com/auth/trace.append", "https://www.googleapis.com/auth/monitoring.write"]`.
  - `GoogleCloudTelemetryTokenProviderFactory` (public sealed, `ITokenProviderFactory`): `KindName = "GoogleCloudTelemetry"`. `Validate` = strict `RelayOptionsBinder.BindSection<GoogleCloudTelemetryOptions>` + `GoogleOptionsValidation.Validate(null, options.Scopes, path, failures)`. `Create` builds `ApplicationDefaultAccessTokenSource(options.Scopes, DefaultScopes, resolveAccountEmail: true, requireOAuthAccessToken: true, time, logger)`, with no I/O.
  - `GoogleCloudTelemetryTokenProvider` (internal sealed, `ITokenProvider`, `IDisposable`): `GetTokenAsync` → `source.GetAsync` → `new AccessToken(access.AccessToken, access.ExpiresAt, access.AccountEmail)`. First fetch only (`Interlocked.Exchange`) → `logger.GoogleTokenProviderReady(name, access.CredentialType, access.AccountEmail ?? access.CredentialType)` (event 400). `Dispose` disposes the source.
  - `AddGoogleCredentials`: third `TryAddEnumerable` for the new factory, idempotent.
  - Tests (no GCP, existing fake source / credential seams): default scopes are both URIs in order, `Scopes` override replaces defaults, empty `Scopes` → defaults, unknown key and non-https `Scopes[i]` failures with path, value passthrough, expiry passthrough, principal = account email or null, event 400 once and without token, key-file credential gets an OAuth token (not a self-signed JWT) via the existing `requireOAuthAccessToken` seam, `AddGoogleCredentials()` twice → three factories total.

## Host

- [ ] 2 Host: `OutboxRelay:Telemetry` validation (env reader, endpoint rule, validator)
  - Files: src/Pernix.OutboxRelay.Host/Pernix.OutboxRelay.Host.csproj, src/Pernix.OutboxRelay.Host/Telemetry/OtlpTelemetryOptions.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpExporterEnvironment.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpEndpointRule.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpAuthorizationValidator.cs, src/Pernix.OutboxRelay.Host/Telemetry/TelemetryRegistration.cs, tests/Pernix.OutboxRelay.Unit.Tests/Telemetry/OtlpExporterEnvironmentTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Telemetry/OtlpEndpointRuleTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Telemetry/OtlpAuthorizationValidatorTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green; `TelemetryRegistration` diff adds only the validator registration (exporter lines unchanged)
  - Purpose: Req1 AC2-AC5, AC7, Req3 AC1-AC2, AC4, Req8 AC7. Design C1, C2, C3, U1, U2.
  - `Pernix.OutboxRelay.Host.csproj`: `<InternalsVisibleTo Include="Pernix.OutboxRelay.Unit.Tests" />` and `<InternalsVisibleTo Include="Pernix.OutboxRelay.Integration.Tests" />` (same form as Core's csproj).
  - `OtlpTelemetryOptions.cs`: binding types `OtlpTelemetryOptions { OtlpOptions? Otlp }` and `OtlpOptions { string? AuthorizationTokenProvider }` (internal sealed).
  - `OtlpExporterEnvironment` (C1): `enum OtlpSignal { Traces, Metrics }`, `OtlpExporterSettings` record struct, `Resolve(IConfiguration root, OtlpSignal)`. Precedence: signal variable > generic > default (`grpc`, endpoint `http://localhost:4317` for grpc, `http://localhost:4318` for `http/protobuf`). Header names only, from `OTEL_EXPORTER_OTLP_HEADERS` and `OTEL_EXPORTER_OTLP_{TRACES|METRICS}_HEADERS` (text before first `=` per `,` item, trimmed). Values never kept.
  - `OtlpEndpointRule.IsLoopback(Uri)` (C3): `localhost` ordinal-ignore-case, or IP literal (`IdnHost`) that is loopback and not IPv4-mapped. No DNS.
  - `OtlpAuthorizationValidator : IRelaySectionValidator` (C2), ctor `(IConfiguration root, TokenProviderSection tokenProviders)`, `public const string ReferenceKey = "OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider"`. Checks 1-4 of design C2 with the exact texts there, all failures collected, identical texts de-duplicated. When the reference is unset → strict-key check only.
  - `TelemetryRegistration.AddRelayTelemetry`: add `builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IRelaySectionValidator, OtlpAuthorizationValidator>())` (resolving root `IConfiguration` and `TokenProviderSection`). Nothing else changes in this task.
  - Tests: U1 and U2 of design Testing Strategy. Full Req8 AC7 host table over `http` (allowed: `localhost`, `LOCALHOST`, `127.0.0.1`, `127.1.2.3`, `[::1]`. Refused: `10.0.0.5`, `collector.internal`, `128.0.0.1`, `[::2]`, `[::ffff:127.0.0.1]`). Any host over `https` allowed. No env → defaults allowed. `Authorization` in each of the three header variables, case variants, with a sentinel header value asserted absent from every failure. Failure texts asserted exactly, with the `OutboxRelay.` prefix via `RelayStartupValidator` path where practical.

- [ ] 3 Host: bearer header cache, handler, client factory, registration, log events
  - Deps: 2
  - Files: src/Pernix.OutboxRelay.Host/Telemetry/OtlpBearerHeader.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpAuthorizationException.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpAuthorizationHandler.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpAuthorizedHttpClientFactory.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpAuthorizationRegistration.cs, src/Pernix.OutboxRelay.Host/Telemetry/TelemetryLog.cs, src/Pernix.OutboxRelay.Host/Telemetry/TelemetryRegistration.cs, tests/Pernix.OutboxRelay.Unit.Tests/Telemetry/OtlpBearerHeaderTests.cs, tests/Pernix.OutboxRelay.Unit.Tests/Telemetry/OtlpAuthorizationHandlerTests.cs
  - Verify: `dotnet build OutboxRelay.slnx` clean; `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green including `AllocationGuardTests` with `AllocationCeilings` unchanged, run on an idle machine; the sync hanging-provider test passes 5 runs in a row
  - Purpose: Req2 AC1-AC6, Req4 AC1-AC3, AC5, AC7, Req6 AC1-AC2, Req7 AC1, AC3, AC4. Design C4, C5, C6, C7, U3, U4, U5.
  - `OtlpBearerHeader` (C5): `GetAsync(CancellationToken)` → `ValueTask<string>` `"Bearer <token>"`. Lazy `resolve()` on first call. Fresh path: completed provider `ValueTask` → cached header string when `ReferenceEquals(entry.Token, token.Value)`, zero allocation. Rotation → one new `Entry` + string. `Entry.ToString()` hides the value. Failure (any exception incl. `OperationCanceledException`, `ObjectDisposedException`, resolve failure): reason `timeout` when `ct.IsCancellationRequested`, else `TokenFailure.Describe(ex)`. Event 10 once per streak, event 11 once on recovery (`Interlocked` flag). Throw `OtlpAuthorizationException(name, reason)`, message `token provider '<name>' failed (<reason>)`, no inner exception.
  - `OtlpAuthorizationHandler` (C6): overrides both `Send` and `SendAsync`. Adds exactly one `Authorization` via `request.Headers.TryAddWithoutValidation`, existing headers untouched. On header failure the inner handler is not called.
  - **Foreman ruling (design gate), binding:** in sync `Send` (`http/protobuf`) a stale token means sync-over-async on the `CachedTokenProvider` fetch. The wait SHALL honour the request `CancellationToken` (from `HttpClient.Timeout`) so it is truly bounded. Fresh path: use the completed `ValueTask` result with no blocking. Pending path: block only on a `ct`-bounded wait (e.g. `valueTask.AsTask().WaitAsync(ct).GetAwaiter().GetResult()` or `Task.Wait(ct)`), never on an unbounded `GetResult()`. The handler never schedules a thread-pool work item that blocks. The shared fetch keeps running in `CachedTokenProvider` (not cancelled by `ct`).
  - `OtlpAuthorizedHttpClientFactory.Create(OtlpExporterOptions o)`: `new HttpClient(new OtlpAuthorizationHandler(header, new SocketsHttpHandler { AllowAutoRedirect = false })) { Timeout = TimeSpan.FromMilliseconds(o.TimeoutMilliseconds) }`. Not via `IHttpClientFactory`.
  - `OtlpAuthorizationRegistration.AddOtlpAuthorization(services, name)` (C4): singleton `OtlpBearerHeader` (resolve = `TokenProviderSection.Get(name)`, logger category `Pernix.OutboxRelay.Host.Telemetry`), singleton factory, `services.AddOptions<OtlpExporterOptions>().Configure<OtlpAuthorizedHttpClientFactory>((o, f) => o.HttpClientFactory = () => f.Create(o))`. Task 4 test I1 proves both signals use it. If it fails there, task 4 applies the C4 fallback.
  - `TelemetryLog` (C7): event 10 `OtlpAuthorizationFailed` (Warning), event 11 `OtlpAuthorizationRecovered` (Information), texts per design.
  - `TelemetryRegistration`: read `OtlpAuthorizationValidator.ReferenceKey`. Non-blank → `AddOtlpAuthorization(value.Trim())`. Blank/absent → nothing registered. Exporter lines, resource, instrumentation and the "logs never to OTLP" comment unchanged.
  - Tests U3 (fresh = same string instance, rotation rebuild once, failure text and no inner, cancellation → `timeout`, streak logging once + recovery once, disposed provider handled), U4 (`GC.GetAllocatedBytesForCurrentThread` delta 0 over N fresh `GetAsync` calls), U5 (sync and async add one header, existing headers preserved, failing header → inner not called).
  - **Required test (foreman ruling):** a hanging provider (fake `ITokenProvider` whose fetch never completes, wrapped by a real `TokenProviderSection`/`CachedTokenProvider`). A sync `HttpClient.Send` through `OtlpAuthorizedHttpClientFactory` with `TimeoutMilliseconds = 500` fails within the timeout + slack (≤ 2 s) with `OtlpAuthorizationException`/`TaskCanceledException` surfaced to the caller, never a hang. Afterwards no thread-pool thread is left blocked: run the sync send concurrently from more dedicated threads than `ThreadPool.GetMinThreads` worker count, all fail within the bound, then `ThreadPool.ThreadCount` returns to within baseline + small slack and a queued pool work item runs within 100 ms. Same scenario via `SendAsync` (grpc path) also bounded.

## Integration

- [ ] 4 Integration: fake OTLP receiver, header, rotation, failure, slow, parity, secrecy, logs
  - Deps: 1, 3
  - Isolation: worktree
  - Files: tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/FakeOtlpReceiver.cs, tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/TestOtlpTokenProvider.cs, tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/OtlpAuthorizationTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/OtlpAuthorizationFailureTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/OtlpExporterEnvironmentParityTests.cs, tests/Pernix.OutboxRelay.Integration.Tests/Telemetry/OtlpTelemetrySecrecyTests.cs, src/Pernix.OutboxRelay.Host/Telemetry/OtlpAuthorizationRegistration.cs, src/Pernix.OutboxRelay.Host/Telemetry/TelemetryRegistration.cs
  - Verify: run alone, no other Docker-heavy work concurrently; `dotnet test --project tests/Pernix.OutboxRelay.Integration.Tests --filter-namespace "Pernix.OutboxRelay.Integration.Tests.Telemetry"` green 3 runs in a row; full integration suite green once; the two `src/` files changed only if I1 forced the C4 fallback (state which in the commit message)
  - Purpose: Req2 AC1-AC3, AC5, Req4 AC1-AC5, Req6 AC3-AC4, Req8 AC1-AC6. Design Testing Strategy I1-I8, C4 design pin.
  - `FakeOtlpReceiver`: Kestrel on `127.0.0.1:0`, HTTP/1.1 + h2c (`Http1AndHttp2` on cleartext needs `Http2` endpoint for grpc, use two listeners if needed). Records per request: path, `Authorization` (raw), selected other headers. Responds `200` empty protobuf for `/v1/traces` and `/v1/metrics`, gRPC `OK` (`grpc-status: 0` trailer, empty message frame) for `TraceService/Export` and `MetricsService/Export`. Records any logs path too (for I8).
  - `TestOtlpTokenProvider` + factory, kind `TestOtlp`, registered through `ITokenProviderFactory` with `RelayFactory.WithServices`. Controllable value, failure (throw `HttpRequestException` with a sentinel message), delay/hang (`TaskCompletionSource`), call counter.
  - Relay setup: `RelayFactory().WithOutboxAsync(postgres, kafka)` + root settings `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:<port>`, `OTEL_EXPORTER_OTLP_PROTOCOL` per case, `OTEL_EXPORTER_OTLP_HEADERS=x-test=keep`, `OTEL_BSP_SCHEDULE_DELAY=200`, `OTEL_METRIC_EXPORT_INTERVAL=500`, `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider=otlp`, `OutboxRelay:TokenProviders:otlp:Kind=TestOtlp`.
  - I1: for `grpc` and `http/protobuf` both trace and metric requests carry `Bearer <fake>` and `x-test: keep`. **Design pin:** if metric (or trace) requests lack the header, the `Configure<…>` options hook did not reach that exporter. Then switch `OtlpAuthorizationRegistration`/`TelemetryRegistration` to the C4 fallback (per-signal `AddOtlpExporter` configure delegates using a registration-time holder resolved lazily on first request). Keep the no-reference path byte-for-byte `AddOtlpExporter()`, and re-run unit tests.
  - I2 rotation, I3 failure/recovery (zero receiver requests while failing, `/readyz` 200, a row delivered meanwhile, event 10 once, event 11 on recovery), I4 slow provider (`OTEL_EXPORTER_OTLP_TIMEOUT=1000`, export fails within about 1 s + slack, next export carries the completed token, provider called once), I5 absent reference (no `Authorization`, `OtlpBearerHeader` not registered, fake never called), I6 env parity (C1 vs SDK-resolved `OtlpExporterOptions` `Endpoint`/`Protocol` for traces and metrics over the U2 matrix), I7 secrecy (capturing logger provider + `EventListener` on `OpenTelemetry-Exporter-OpenTelemetryProtocol`, no fake token and no sentinel message across I2+I3), I8 logs never exported (no logs path request, no OTel `LoggerProvider` registered).

## Docs

- [ ] 5 Docs: configuration, runbook Cloud Run + Google Cloud Observability, embedding, example test
  - Deps: 1, 3
  - Files: docs/configuration.md, docs/runbook.md, docs/embedding.md, tests/Pernix.OutboxRelay.Unit.Tests/Configuration/CloudRunTelemetryExampleTests.cs
  - Verify: `dotnet test --project tests/Pernix.OutboxRelay.Unit.Tests` green including `CloudRunTelemetryExampleTests`, `CloudRunManagedKafkaExampleTests`, `CloudRunCloudSqlExampleTests`
  - Purpose: Req9 AC1-AC3. Design "Docs", U8. Requirements-gate rulings Q1, Q2 (binding).
  - `docs/configuration.md`: env table adds `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TIMEOUT`. New section "OTLP export authorization": key `OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider`, passthrough when absent, one token for traces and metrics, both protocols, `Authorization` header conflict, endpoint floor (https, or http to loopback: `localhost`, `127.0.0.0/8`, `::1`), failure isolation (export fails, relay ready, events 10/11, bound = `OTEL_EXPORTER_OTLP_TIMEOUT`), exact failure texts from design C2. Token providers gains `GoogleCloudTelemetry` (default scopes, `Scopes`, OAuth access token not self-signed JWT, event 400). "Logs and telemetry" keeps: logs never go to OTLP. Project attribution: `gcp.project_id` via `OTEL_RESOURCE_ATTRIBUTES`, relay derives nothing.
  - `docs/runbook.md` new § 2g "Cloud Run + Google Cloud Observability", **complete and copy-paste ready (Q1 ruling)**: `gcloud services enable telemetry.googleapis.com cloudtrace.googleapis.com monitoring.googleapis.com`. IAM on the service account: `roles/telemetry.tracesWriter` and `roles/monitoring.metricWriter` (gcloud commands). Deploy command. Full block starting exactly with `# relay.env.yaml (Google Cloud Observability)` containing `OTEL_EXPORTER_OTLP_ENDPOINT: https://telemetry.googleapis.com`, `OTEL_EXPORTER_OTLP_PROTOCOL: http/protobuf`, `OTEL_RESOURCE_ATTRIBUTES: gcp.project_id=<PROJECT_ID>`, `OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider: telemetry`, `OutboxRelay__TokenProviders__telemetry__Kind: GoogleCloudTelemetry`, plus the relay's existing minimal outbox/destination keys so it validates standalone. gRPC variant (`OTEL_EXPORTER_OTLP_PROTOCOL: grpc`, same endpoint). `x-goog-user-project` note (user credentials only, set once in `OTEL_EXPORTER_OTLP_HEADERS`, duplicates fail). Troubleshooting rows: event 10 (token fetch, check ADC/metadata), 403 (missing role or API not enabled), **missing `gcp.project_id` symptom row**: token works and no event 10, but nothing appears in Cloud Trace / Monitoring and OTel self-diagnostics show 400 / `INVALID_ARGUMENT` → set `gcp.project_id=<PROJECT_ID>` in `OTEL_RESOURCE_ATTRIBUTES`. How to enable OTel self-diagnostics (`OTEL_DIAGNOSTICS.json`). Event table adds 10, 11.
  - `docs/embedding.md` § 4 **(Q2 ruling)**: embedders own their OTel pipeline, and `Telemetry:Otlp:AuthorizationTokenProvider` is image-only. Reuse: resolve `TokenProviderSection` from DI, `Get(name)` → `ITokenProvider` (shared cache). Short snippet: a `DelegatingHandler` overriding `Send` (ct-bounded wait) and `SendAsync`, plugged into `OtlpExporterOptions.HttpClientFactory` with `HttpClient.Timeout` = exporter timeout. `AddGoogleCredentials()` also registers `GoogleCloudTelemetry`.
  - `CloudRunTelemetryExampleTests` (sibling of `CloudRunCloudSqlExampleTests`, same YAML loader approach): loads the `# relay.env.yaml (Google Cloud Observability)` block, substitutes placeholders, and passes `RelayConfigurationValidator` + `TokenProviderSection` (image kinds via `AddGoogleCredentials` factories) + `OtlpAuthorizationValidator` with zero failures. Asserts `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, and `gcp.project_id` inside `OTEL_RESOURCE_ATTRIBUTES` are present.

- [ ] 6 ADR 0020 and architecture doc
  - Deps: 4, 5
  - Files: docs/adr/0020-authorize-otlp-export-with-named-token-provider.md, docs/adr/README.md, docs/architecture/outbox-relay-host.md
  - Verify: none
  - Purpose: Req9 AC4.
  - ADR 0020 from `docs/adr/_template.md`, style of ADR 0017/0018: records requirements D1-D7, design C4 options hook (and the fallback, if task 4 applied it), probe facts (`HttpClientFactory` used for both protocols in OTel 1.20.1, `HttpClient.Timeout` is the bound), foreman ruling on the ct-bounded sync wait, gate rulings Q1-Q3. Alternatives: static header, collector sidecar with `googleclientauth`, relay-derived `gcp.project_id`, per-signal providers. Consequences: no new package, Host-only feature, events 10/11, `GoogleCloudTelemetry` kind, live check = post-release forvox smoke.
  - `docs/adr/README.md` index row. `docs/architecture/outbox-relay-host.md`: `TelemetryRegistration` row and Telemetry bullet mention optional bearer authorization from a named token provider, `Credentials.Google` kinds now include `GoogleCloudTelemetry`, link ADR 0020.
