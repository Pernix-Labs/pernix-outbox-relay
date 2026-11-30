---
status: approved
createdAt: 2026-11-30T09:42:12Z
updatedAt: 2026-11-30T09:45:03Z
approvedAt: 2026-11-30T09:45:03Z
---

# Requirements: Kafka authentication (SASL_SSL, OAUTHBEARER, pluggable token providers)

**Spec ID:** 2026-11-30-kafka-oauthbearer-auth
**Author:** Architect (Orca task task_8fcd5f8474c4)

## Introduction

Base: `main` `1ea2323`. Adopter forvox gap C1: relay cannot reach Google Cloud Managed Service for Apache Kafka, which blocks their GCP deploy. Managed Kafka requires `SASL_SSL` with `OAUTHBEARER` (recommended) or `PLAIN`.

Spec adds a declarative `Security` block per Kafka cluster (protocol, SASL mechanism, TLS server verification), a cloud-neutral token provider abstraction in Core, OAUTHBEARER token refresh on both Kafka clients, and a new Google credentials package that supplies the Managed Kafka token. Package is registered in the image, so Cloud Run needs config only.

Human principles (from goal): flexible, unopinionated, low-alloc, declarative config, clear descriptive naming.

Current state, relevant facts:
- `docs/configuration.md` Kafka: "v1 supports `PLAINTEXT` only. MSK IAM and SASL are not supported. The relay does not check `security.protocol`."
- `KafkaClusterOptions` (`src/Pernix.OutboxRelay.Destination.Kafka/KafkaClusterOptions.cs`) has `BootstrapServers` and `Producer` (`Dictionary<string, string>`, passed to librdkafka unchanged). `KafkaClusterSection` binds `OutboxRelay:KafkaClusters:<name>` strictly (`RelayOptionsBinder.BindSection<T>`, unknown keys refused) and is an `IRelaySectionValidator` (ADR 0012 D4, D5).
- `KafkaClientSettings.Build` merges `Producer` entries, then `bootstrap.servers`, then the forced per-`Ordering.Mode` set. Admin config gets `Producer` entries minus `dotnet.producer.*` plus `bootstrap.servers`.
- Send producer: `Nanov.Kafka` `RawProducerBuilder` (`KafkaDestinationFactory.BuildProducer`), one per outbox and destination, built on first send of a leadership term. `RawProducerBuilder` inherits `ProducerBuilder<Ignore, Ignore>.SetOAuthBearerTokenRefreshHandler`. Token set via `ClientExtensions.OAuthBearerSetToken(client, token, lifetimeMs, principal, extensions)` or `OAuthBearerSetTokenFailure`. Callback fires from client polling.
- Admin client: stock `Confluent.Kafka` `AdminClientBuilder` in `KafkaDestination.DescribeAsync`, short-lived, `DescribeTimeout` 15 s. Stock builder has `SetOAuthBearerTokenRefreshHandler` too.
- Both clients run on bundled librdkafka 2.16.0. librdkafka calls the refresh callback at client start and again at about 80% of token lifetime.
- `SendBound` = `message.timeout.ms` (`None` 30 s, `PerKey`/`Strict` null = infinite). Broker unreachable today: `None` sends time out, `PerKey`/`Strict` sends wait.
- Kafka log events 200-204 (`KafkaLog`). Relay never logs producer configuration.
- Http destination already keeps secrets in a named section, `OutboxRelay:HttpCredentials:<name>`, referenced by name (spec 2026-11-26-http-destination Req9).
- ADR 0005 allocation guard: `tests/Pernix.OutboxRelay.Unit.Tests/Allocation/` (`AllocationGuardTests`, `AllocationCeilings`).
- Image: `builder.AddOutboxRelay().AddPostgreSqlOutbox().AddKafkaDestination().AddHttpDestination()` (`src/Pernix.OutboxRelay.Host/Program.cs`).
- GCP Managed Kafka OAUTHBEARER token (Google Python quickstart `token_provider.py`): JWT-shaped `base64url(header).base64url(claims).base64url(access token)`, header `{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}`, claims include `exp`, `iat`, `iss`, `sub` (principal email), `scope`. Access token from ADC with scope `https://www.googleapis.com/auth/cloud-platform`. A raw access token is refused by the broker ("Access token is not a Google OAuth token").
- P24b (later spec) needs a Google token for Cloud SQL IAM database auth and will reuse the Google package.

Decisions taken here:
- **D1.** Google package name: `Pernix.OutboxRelay.Credentials.Google`. Role `Credentials` (supplies credentials to other relay packages), impl `Google`, per ADR 0012 D2. Covers Kafka now and Cloud SQL in P24b. Rejected: `Pernix.OutboxRelay.Google` (no role), `Pernix.OutboxRelay.Auth.Google` (`Auth` reads as inbound authentication), `Pernix.OutboxRelay.TokenProvider.Google` (narrower than P24b's use of the same credential).
- **D2.** Token provider abstraction lives in Core, cloud-neutral and transport-neutral. Instances are declared once under `OutboxRelay:TokenProviders:<name>` with a `Kind`, and referenced by name from a Kafka cluster (and from Postgres in P24b). Kinds are registered by packages. Reason: one ADC credential and one token cache serve many clusters and producers, and P24b needs the same reference from a non-Kafka package.
- **D3.** Scope includes all four librdkafka protocols (`Plaintext`, `Ssl`, `SaslPlaintext`, `SaslSsl`) and mechanisms `Plain`, `ScramSha256`, `ScramSha512`, `OAuthBearer`. Same config surface, few extra keys. GSSAPI, mTLS client certificates and native OIDC are not declarative (NG3, NG4, NG5).
- **D4.** `Security` absent = today's behavior, unchanged (passthrough). `Security` present = relay owns the security keys and refuses `Producer` entries that set them. No silent precedence fight.

## Alignment with Product Vision

`docs/product.md` "Configured only": a domain points the relay at a secured cluster with config, no relay code. "Transports added as modules": cloud code sits in its own role package, `Destination.Kafka` stays cloud-neutral, embedders pull Google dependencies only if they reference the package. "At least once, never lost": token or auth failure behaves like a broker outage, no row lost or dead-lettered.

## Goals

- **G1.** A Kafka cluster declares `Security` in config: protocol, SASL mechanism, credential or token provider, TLS server verification with system CAs by default and optional CA file.
- **G2.** `OAUTHBEARER` tokens come from a named, pluggable token provider and are refreshed before expiry on both the `Nanov.Kafka` send producer and the `Confluent.Kafka` admin client.
- **G3.** Package `Pernix.OutboxRelay.Credentials.Google` supplies the GCP Managed Kafka OAUTHBEARER token from ADC. `Destination.Kafka` has no Google dependency. Image registers the package, so Cloud Run works by config only.
- **G4.** `Plain`, `ScramSha256`, `ScramSha512` work with credentials from a named secrets section. `Ssl` works without SASL.
- **G5.** No password, token, access token or credential value appears in logs, fault text, validation messages or exceptions surfaced by the relay.
- **G6.** Send hot path unchanged. Allocation guard ceilings unchanged (ADR 0005).
- **G7.** Integration tests run against a `SASL_SSL`/`OAUTHBEARER` Kafka in Testcontainers with a fake token provider, including token refresh. Docs, packaging and image updated.

## Non-goals

- **NG1.** MSK IAM (AWS). Separate adopter gap. `Nanov.Kafka` AWS autowire is not used or exposed.
- **NG2.** Cloud SQL IAM token. P24b. This spec only makes the provider abstraction and the Google package reusable for it (Req3 AC6).
- **NG3.** GSSAPI/Kerberos. No adopter need.
- **NG4.** Declarative mTLS client certificate. No adopter need. `ssl.certificate.*` and `ssl.key.*` stay reachable through `Producer` passthrough (Req1 AC6).
- **NG5.** librdkafka native OIDC (`sasl.oauthbearer.method=oidc`) as a declarative option. A token provider kind can cover it later. Without `Security` the passthrough still reaches it, as today.
- **NG6.** A switch that turns off TLS server certificate or hostname verification. Use `CaFile` for private CAs. Tests use a generated CA.
- **NG7.** Explicit Google key file, workload identity federation config or service account impersonation settings. ADC already honors `GOOGLE_APPLICATION_CREDENTIALS` and federation config files.
- **NG8.** Moving Http destination `OAuth2ClientCredentials` onto the token provider abstraction. Http behavior unchanged.
- **NG9.** Hot reload of CA file, credentials or provider config. Read at start like all relay config.
- **NG10.** Changes to delivery, ordering, leadership, health, metrics or dead-letter semantics. Only Core change: the token provider abstraction and `TokenProviders` section (D2).

## Requirements

### Requirement 1: Cluster security config

**User Story:** As operator, I want to declare each cluster's security in one block, so that a secured cluster needs config only and misconfiguration fails at start.

#### Acceptance Criteria

1. WHEN `OutboxRelay:KafkaClusters:<name>:Security` absent THEN client config SHALL be exactly as today (passthrough, no new check).
2. WHEN `Security` present THEN `Security.Protocol` SHALL be required and one of `Plaintext`, `Ssl`, `SaslPlaintext`, `SaslSsl` (case-insensitive), mapped to librdkafka `security.protocol`.
3. WHEN `Protocol` is `SaslPlaintext` or `SaslSsl` THEN `Security.Sasl.Mechanism` SHALL be required and one of `Plain`, `ScramSha256`, `ScramSha512`, `OAuthBearer`, mapped to `sasl.mechanism`.
4. IF `Protocol` is `Plaintext` or `Ssl` AND `Security.Sasl` set THEN configuration stage SHALL fail naming the path.
5. IF `Protocol` is `Plaintext` or `SaslPlaintext` AND `Security.Tls` set THEN configuration stage SHALL fail naming the path.
6. WHEN `Security` present THEN relay SHALL own the security keys it sets (at least `security.protocol`, `sasl.mechanism`/`sasl.mechanisms`, `sasl.username`, `sasl.password`, `sasl.oauthbearer.*`, `enable.sasl.oauthbearer.unsecure.jwt`, `ssl.ca.location`, `ssl.ca.pem`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`, final list per design), and IF a `Producer` entry sets an owned key or its librdkafka alias THEN configuration stage SHALL fail naming the path and key, never the value. Non-owned keys SHALL pass through as today.
7. WHEN security keys built THEN they SHALL apply to both the send producer and the admin client.
8. WHEN `Security` block bound THEN unknown keys SHALL be refused (strict binding, same as `KafkaClusters` today).
9. WHEN a destination's `Security` is set THEN the dead-letter producer of that cluster SHALL use the same security config.

### Requirement 2: TLS server verification

**User Story:** As operator, I want TLS verified against system CAs by default and an optional CA file, so that managed clusters work with no TLS config and private clusters work with one key.

#### Acceptance Criteria

1. WHEN `Protocol` is `Ssl` or `SaslSsl` THEN relay SHALL enable server certificate verification and hostname verification (`ssl.endpoint.identification.algorithm=https`).
2. WHEN `Security.Tls.CaFile` unset THEN client SHALL verify against the system CA store of the image.
3. WHEN `Security.Tls.CaFile` set THEN client SHALL verify against that PEM file (`ssl.ca.location`).
4. IF `CaFile` does not exist or is not readable at start THEN configuration stage SHALL fail naming the path, not file content.
5. WHEN image built THEN it SHALL contain a system CA bundle librdkafka can load, verified by a TLS integration test or image smoke test (design picks).

### Requirement 3: Token provider abstraction (Core)

**User Story:** As package author, I want a cloud-neutral token provider contract, so that any package can supply bearer tokens to Kafka now and to Postgres later.

#### Acceptance Criteria

1. WHEN Core built THEN it SHALL expose a public token provider contract that returns a token value, its absolute expiry and an optional principal name, asynchronously, with cancellation. Names per design.
2. WHEN a package registers a provider kind THEN it SHALL do so with a registration extension method (ADR 0012 D3 style), idempotent, no assembly scanning.
3. WHEN config has `OutboxRelay:TokenProviders:<name>` THEN each entry SHALL declare `Kind` and kind-specific settings, bound strictly by the kind's package. Names SHALL be case-insensitive like other relay names.
4. IF `Kind` names an unregistered kind THEN configuration stage SHALL fail with `OutboxRelay.TokenProviders[<name>].Kind: token provider kind '<kind>' is not registered` (wording per design, same shape as unregistered transport).
5. WHEN a provider instance serves several consumers (clusters, producers, admin clients) THEN it SHALL fetch at most once concurrently (single-flight) and cache the token until expiry minus a refresh margin (design sets default).
6. WHEN contract and section designed THEN they SHALL carry no Kafka-specific type, so P24b can consume them from `Outbox.PostgreSql` without referencing `Destination.Kafka`.
7. IF `TokenProviders` section present AND no consumer references an entry THEN relay SHALL start (no failure for unused providers).

### Requirement 4: OAUTHBEARER on Kafka clients

**User Story:** As operator, I want Kafka clients to fetch and refresh tokens from the named provider, so that connections survive token expiry without restarts.

#### Acceptance Criteria

1. WHEN `Mechanism` is `OAuthBearer` THEN `Security.Sasl.TokenProvider` SHALL be required and SHALL name an entry in `OutboxRelay:TokenProviders`.
2. IF `TokenProvider` names a missing entry THEN configuration stage SHALL fail naming the path.
3. IF `Mechanism` is not `OAuthBearer` AND `TokenProvider` set THEN configuration stage SHALL fail naming the path.
4. WHEN send producer built (`Nanov.Kafka` `RawProducerBuilder`) THEN relay SHALL set an OAUTHBEARER refresh handler that sets the provider's token via `OAuthBearerSetToken` with lifetime = token expiry and principal = provider principal (fallback per design when provider returns none).
5. WHEN admin client built (`Confluent.Kafka` `AdminClientBuilder`) THEN relay SHALL set the same refresh handling.
6. WHEN librdkafka requests refresh THEN handler SHALL NOT block the client poll thread on provider network I/O beyond a design-set bound. Delivery reports SHALL keep flowing while a fetch runs.
7. WHEN token fetch fails THEN handler SHALL call `OAuthBearerSetTokenFailure` with a reason holding exception type only, SHALL log a warning (new `KafkaLog` event, id 205+) naming cluster and exception type, never token or credential, and librdkafka SHALL retry the refresh.
8. WHEN token fetch fails or broker rejects authentication THEN sends SHALL behave as in a broker outage today (`None` times out at `SendBound` as `DestinationFault`, `PerKey`/`Strict` wait). No row SHALL be dead-lettered or lost due to auth failure.
9. WHEN provider recovers THEN the next refresh SHALL restore delivery without producer rebuild or relay restart.
10. WHEN producer or admin client disposed THEN in-flight token fetch for it SHALL NOT keep it alive or set a token on a disposed client.

### Requirement 5: SASL PLAIN and SCRAM credentials

**User Story:** As operator, I want PLAIN/SCRAM credentials in a named secrets section, so that secrets come from env or SSM and never sit in the `Producer` map.

#### Acceptance Criteria

1. WHEN `Mechanism` is `Plain`, `ScramSha256` or `ScramSha512` THEN `Security.Sasl.Credential` SHALL be required and SHALL name an entry in `OutboxRelay:KafkaCredentials:<name>` with `Username` and `Password`.
2. WHEN `Destination.Kafka` registered THEN it SHALL bind `KafkaCredentials` through an `IRelaySectionValidator`, strict binding.
3. IF `Credential` names a missing entry, OR entry lacks `Username` or `Password` THEN configuration stage SHALL fail naming the path, never the value.
4. IF `Mechanism` is `OAuthBearer` AND `Credential` set THEN configuration stage SHALL fail naming the path.
5. IF `KafkaCredentials` present AND Kafka not registered THEN relay SHALL ignore the section (same as `KafkaClusters`).

### Requirement 6: Google credentials package

**User Story:** As GCP operator, I want a Google token provider registered in the image, so that the relay authenticates to Managed Kafka on Cloud Run with config only.

#### Acceptance Criteria

1. WHEN repo builds THEN project `src/Pernix.OutboxRelay.Credentials.Google` SHALL exist with assembly name, root namespace and `PackageId` `Pernix.OutboxRelay.Credentials.Google`, net10.0, lockstep version (`src/RelayPackage.props`), `PackageTags` appending `google;gcp`.
2. WHEN `.nuspec` inspected THEN it SHALL depend on `Pernix.OutboxRelay.Core` only among relay packages, SHALL NOT depend on `Destination.Kafka`, Hosting or `Confluent.Kafka`, and its third-party dependencies SHALL be justified in design (ADC library).
3. WHEN host calls the Google registration (name per design, chained from `AddOutboxRelay()` on `IServiceCollection` and `IHostApplicationBuilder`) THEN package SHALL register kind `GoogleManagedKafka`. Repeat calls SHALL add nothing.
4. WHEN `GoogleManagedKafka` fetches THEN it SHALL obtain an access token from ADC (metadata server on Cloud Run/GCE/GKE, `GOOGLE_APPLICATION_CREDENTIALS`, gcloud user ADC) with scope `https://www.googleapis.com/auth/cloud-platform` unless `Scopes` set.
5. WHEN token built THEN it SHALL match the GCP Managed Kafka OAUTHBEARER format (header `{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}`, claims `exp`, `iat`, `iss`, `sub`, `scope`, signature part = access token, base64url), byte layout pinned in design against Google's reference handler and covered by a test vector.
6. WHEN principal resolved THEN it SHALL be the credential's account email (metadata server service account email, key file `client_email`, or impersonated account), overridable by optional `Principal` setting. IF none resolvable AND `Principal` unset THEN fetch SHALL fail with a message naming the setting.
7. WHEN expiry returned THEN it SHALL be the access token's expiry. Token SHALL be refreshed by Req3 AC5 caching, not by fixed interval.
8. WHEN image composes relay THEN `Program.cs` SHALL call the Google registration and `Pernix.OutboxRelay.Host.csproj` SHALL reference the package.
9. WHEN package designed THEN its credential acquisition SHALL be reusable for a plain access-token kind (P24b Cloud SQL) without changing `GoogleManagedKafka` behavior. This spec ships only `GoogleManagedKafka`.

### Requirement 7: Secrets never logged

**User Story:** As security reviewer, I want no secret in any relay output, so that logs and traces are safe to ship.

#### Acceptance Criteria

1. WHEN any validation, log, fault or exception text built THEN it SHALL NOT contain `Password`, token values, access tokens, ADC key material or `CaFile` content.
2. WHEN token fetch fails THEN logged text SHALL contain exception type and, for HTTP failures, status code only. Provider response bodies SHALL NOT be logged.
3. WHEN librdkafka logs THEN relay SHALL forward as today. Domain that enables `debug` owns that output (existing rule, docs restate it for SASL).
4. WHEN tests run THEN a test SHALL capture all log output across a SASL_SSL/OAUTHBEARER run with refresh and assert the fake token values and a fake PLAIN password are absent.

### Requirement 8: Tests

**User Story:** As maintainer, I want broker-level tests for each auth path, so that refresh and TLS behavior are proven, not assumed.

#### Acceptance Criteria

1. WHEN integration tests run THEN a Testcontainers Kafka SHALL expose a `SASL_SSL` listener with `OAUTHBEARER`, TLS from a CA generated at test time, and tests SHALL use `Security.Tls.CaFile`.
2. WHEN OAUTHBEARER test runs THEN token SHALL come from a fake provider kind registered by the test assembly through the public contract (proves pluggability without Google).
3. WHEN refresh test runs THEN fake tokens SHALL have short lifetime and broker re-authentication SHALL be enabled (`connections.max.reauth.ms`), and test SHALL assert at least two fetches and continuous delivery across a re-authentication.
4. WHEN admin path tested THEN topic describe SHALL succeed under OAUTHBEARER.
5. WHEN failure test runs THEN provider failure SHALL pause delivery per Req4 AC8 and recovery SHALL resume it per Req4 AC9.
6. WHEN TLS tests run THEN a broker certificate not signed by the configured CA SHALL fail connection.
7. WHEN SASL tests run THEN `Plain` SHALL be covered at broker level. SCRAM and `Ssl`-only coverage level per design (unit-level config mapping minimum).
8. WHEN Google package tested THEN tests SHALL run without GCP access, against a fake metadata/token endpoint, and SHALL check the Req6 AC5 test vector.
9. WHEN config validation tested THEN each configuration-stage failure in Req1-Req6 SHALL have a unit test asserting path and absence of value.

### Requirement 9: Docs and packaging

**User Story:** As operator, I want docs that show a GCP Managed Kafka config end to end, so that I deploy without reading code.

#### Acceptance Criteria

1. WHEN `docs/configuration.md` read THEN Kafka section SHALL replace "v1 supports `PLAINTEXT` only" with the `Security` block, owned-key list, `KafkaCredentials`, `TokenProviders` and a GCP Managed Kafka example (bootstrap `:9092`, `SaslSsl`, `OAuthBearer`, `GoogleManagedKafka`).
2. WHEN docs read THEN required IAM role for the Cloud Run service account (`roles/managedkafka.client`) SHALL be stated.
3. WHEN `dotnet pack` runs THEN it SHALL yield `Pernix.OutboxRelay.Credentials.Google` beside the existing packages.
4. WHEN spec closes THEN an ADR SHALL record D1-D4.

## Non-Functional Requirements

### Code Architecture and Modularity
- `Destination.Kafka` references no cloud SDK. Cloud code lives only in `Credentials.Google`.
- Core gains only the token provider contract, kind registration and `TokenProviders` section. Core names no concrete kind (ADR 0012 D4).
- Security config mapping is one unit (build-time), separate from send path.

### Performance
- `KafkaRawProducer.Produce` and the delivery report path unchanged. Allocation guard cells and `AllocationCeilings` values unchanged (ADR 0005).
- Token refresh allocations are off the hot path, at most once per refresh per provider instance plus one set call per client.

### Security
- TLS verification on whenever TLS is on. No off switch (NG6).
- Secrets only from `KafkaCredentials`, `TokenProviders` settings or ADC. Never in `Producer` once `Security` is set (Req1 AC6).
- Req7 applies to every new path.

### Reliability
- Auth and token failures never lose or dead-letter rows (Req4 AC8).
- Refresh failure retried by librdkafka. Provider recovers without restart (Req4 AC9).

### Usability
- All new failures reported in the configuration stage, before broker or token calls, with section-relative paths.
- Config names say what they do: `Security`, `Protocol`, `Sasl.Mechanism`, `Sasl.TokenProvider`, `Sasl.Credential`, `Tls.CaFile`, `TokenProviders`, `KafkaCredentials`.

## Open questions

1. [ ] Q1. Confirm package name `Pernix.OutboxRelay.Credentials.Google` (D1).
2. [ ] Q2. Confirm token providers as a Core-owned named section `OutboxRelay:TokenProviders` (D2), versus provider settings inline per cluster (simpler, but duplicates config per cluster and gives P24b no shared reference).
3. [ ] Q3. Live GCP check: CI has no GCP. Should acceptance include a manual smoke run against forvox's Managed Kafka (who runs it, which environment), or are the fake-endpoint test vector and Testcontainers tests enough?
