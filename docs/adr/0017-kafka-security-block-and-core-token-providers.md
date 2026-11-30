# 0017. Declare Kafka security in a `Security` block and supply OAUTHBEARER tokens from named Core token providers

**Status:** Accepted
**Date:** 2026-11-30
**Deciders:** Apostolos Stephanou
**Related specs:** [2026-11-30-kafka-oauthbearer-auth](../specs/2026-11-30-kafka-oauthbearer-auth/)

## Context

The relay reached Kafka over `PLAINTEXT` only. `KafkaClusters:<name>` held `BootstrapServers` and a `Producer` map passed to librdkafka unchanged, and the relay did not check `security.protocol`. Google Cloud Managed Service for Apache Kafka requires `SASL_SSL` with `OAUTHBEARER` (or `PLAIN`), so an adopter could not deploy the relay on GCP.

An OAUTHBEARER token expires. librdkafka asks for a new one through a refresh callback at client start and at about 80% of the token lifetime, and the callback runs on the client poll thread, which also delivers send reports. Two client families need it: the `Nanov.Kafka` raw producer on the send path and the stock `Confluent.Kafka` admin client for topic describe.

The Managed Kafka token is not a raw Google access token. It is a JWT-shaped string (`{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}` header, `exp`, `iat`, `iss`, `scope`, `sub` claims, access token as the third part) built from Application Default Credentials (ADC). A later spec (P24b, Cloud SQL IAM database auth) needs a Google token for PostgreSQL from the same credential.

Constraints:

- Product principle "configured only": a secured cluster needs configuration, no relay code.
- [ADR 0012](./0012-lean-hosting-and-role-named-provider-packages.md): packages are named by role, register through idempotent extension methods, and Core names no concrete provider. `Destination.Kafka` must stay cloud-neutral.
- [ADR 0005](./0005-allocation-conscious-hot-path.md): the send path and the allocation guard ceilings stay unchanged.
- At least once: an auth or token failure must not lose or dead-letter a row.
- No secret in logs, fault text, validation messages or surfaced exceptions.

## Decision

A Kafka cluster declares its security in an optional `Security` block that the relay maps to librdkafka keys it owns, and OAUTHBEARER tokens come from Core-owned named token providers, refreshed off the poll thread, with the Google kind in its own `Pernix.OutboxRelay.Credentials.Google` package built on `Google.Apis.Auth`.

- **D1. Package `Pernix.OutboxRelay.Credentials.Google`.** Role `Credentials` (it supplies credentials to other relay packages), implementation `Google`, per ADR 0012 D2. It registers kind `GoogleManagedKafka` through `AddGoogleCredentials()` (on `IServiceCollection` and `IHostApplicationBuilder`, idempotent). Credential acquisition (`IGoogleAccessTokenSource`) is separate from the Managed Kafka encoding (`GoogleManagedKafkaToken`), so P24b adds a plain access-token kind on the same source.
- **D2. Core-owned named token providers, `Kind` + `<Kind>` block.** Core exposes `AccessToken` (value, absolute expiry, optional principal, `ToString()` hides the value), `ITokenProvider`, `ITokenProviderFactory` and `TokenProviderSection`, all free of Kafka types. Instances are declared once under `OutboxRelay:TokenProviders:<name>` with `Kind: X` and settings in a child named `X`, the same shape as `Transport: Kafka` + `Kafka: {...}` on destinations. A Kafka cluster references one by name (`Security.Sasl.TokenProvider`). Packages register kinds as `ITokenProviderFactory`. An unregistered kind fails the configuration stage, a duplicate kind throws, unused entries are validated but never created.
- **D3. All four protocols and four mechanisms.** `Security.Protocol` is `Plaintext`, `Ssl`, `SaslPlaintext` or `SaslSsl`. `Security.Sasl.Mechanism` is `Plain`, `ScramSha256`, `ScramSha512` or `OAuthBearer`. `Plain` and SCRAM take credentials by name from `OutboxRelay:KafkaCredentials:<name>`. TLS always verifies the server certificate and hostname, against the system CA store (`ssl.ca.location=probe`) or `Security.Tls.CaFile`. There is no switch that turns verification off. GSSAPI, declarative mTLS client certificates and librdkafka native OIDC are out of scope. Without `Security` they stay reachable through `Producer`, and mTLS keys pass through even with `Security`.
- **D4. `Security` absent is passthrough, `Security` present owns the security keys.** Without `Security` the client configuration is exactly as before. With `Security` the relay sets `security.protocol`, `sasl.mechanism`, `sasl.username`, `sasl.password`, every `sasl.oauthbearer.` key, `enable.sasl.oauthbearer.unsecure.jwt`, `ssl.ca.location`, `ssl.ca.pem`, `ssl.ca.certificate.stores`, `enable.ssl.certificate.verification` and `ssl.endpoint.identification.algorithm`, and refuses a `Producer` entry that sets one of them or its alias (`sasl.mechanisms`), naming the path and key, never the value. The same keys go to the send producer, the dead-letter producer and the admin client.
- **D5. One cache per provider name.** `TokenProviderSection.Get(name)` wraps each provider in one `CachedTokenProvider` per name per process, shared by every cluster, producer, dead-letter producer and admin client that names it. A fresh token returns as a completed `ValueTask` with no lock and no allocation. A stale token is fetched once (single-flight) and cached until expiry minus `min(5 min, lifetime / 2)`. A failure is not cached. One caller's cancellation does not cancel the shared fetch. Kinds implement only the fetch.
- **D6. Non-blocking refresh.** `KafkaOAuthBearerRefresher`, one per client handle, never waits on the poll thread. A cached token is set inline. A pending fetch returns at once and the token is set from the thread pool. A failure calls `OAuthBearerSetTokenFailure` with the provider name and `TokenFailure.Describe` (exception type, socket error or HTTP status only) and logs `KafkaTokenRefreshFailed` (event 205), and librdkafka retries the refresh. A disposed client is detached first and never receives a set or failure call. Auth failure behaves like a broker outage: `None` sends time out as destination faults, `PerKey` and `Strict` sends wait, and the next successful refresh restores delivery without a producer rebuild or restart.
- **D7. `Google.Apis.Auth` for ADC.** `ApplicationDefaultAccessTokenSource` gets the access token, its expiry and the account email through `GoogleCredential.GetApplicationDefaultAsync()`, scoped to `https://www.googleapis.com/auth/cloud-platform` unless `Scopes` is set. The account email comes from the service account, impersonated or metadata server credential, or from the `Principal` setting.
- **D8. The image build checks the CA bundle.** The default `ssl.ca.location=probe` needs a system CA bundle in the runtime image. The Dockerfile build stage copies `/etc/ssl/certs/ca-certificates.crt` from the runtime base image and runs `test -s` on it, so a base image without the bundle, shell-less or not, fails the build. The host registers `AddGoogleCredentials()`, so Cloud Run with Managed Kafka needs configuration only.

## Alternatives considered

- **Package names `Pernix.OutboxRelay.Google`, `Pernix.OutboxRelay.Auth.Google`, `Pernix.OutboxRelay.TokenProvider.Google`** — the first has no role, `Auth` reads as inbound authentication, and `TokenProvider` is narrower than P24b's use of the same credential.
- **Google token code inside `Destination.Kafka`** — puts a cloud SDK in every Kafka embedder's dependency graph and gives P24b nothing to reference from `Outbox.PostgreSql`.
- **Provider settings inline per cluster** — simpler for one cluster, but duplicates the settings, the credential and the token cache per cluster and gives P24b no shared reference.
- **One cache per client or per cluster** — every producer and admin client would fetch its own token from ADC. One cache per name fetches once per refresh for the whole process.
- **`Security` and `Producer` both allowed, one silently winning** — an operator could not tell which value librdkafka got. Refusing the overlap makes the conflict a startup failure.
- **Blocking refresh on the poll thread (sync wait on the fetch)** — a slow metadata server or token endpoint would stall delivery reports for every send of that producer.
- **Hand-rolled ADC (metadata server, key file JWT signing, gcloud user credentials, external account files)** — reimplements credential discovery, signing and federation that Google maintains, with less test coverage. A plain HTTP call covers the metadata server only and breaks local and key-file use.
- **librdkafka native OIDC (`sasl.oauthbearer.method=oidc`)** — needs a client id and secret and a token endpoint, which Managed Kafka does not use, and cannot produce the Google token format.
- **A TLS verification off switch** — hides misconfiguration and invites production use. `CaFile` covers private CAs, and tests use a generated CA.
- **Image CA check as a separate CI step** — a check inside the Dockerfile fails every image build, local and CI, with no extra step to keep in sync.

## Consequences

- **New third-party dependency.** `Google.Apis.Auth` enters the repo, and with it, transitively, `Google.Apis.Core` and `Newtonsoft.Json`. They are confined to `Pernix.OutboxRelay.Credentials.Google`: `PackageGraphTests.Credentials_google_depends_on_core_and_google_apis_auth_only` fixes its dependencies to Core and `Google.Apis.Auth`, and `PackageGraphTests.Google_dependencies_stay_in_credentials_google` fails if any `Google.Apis.*` package or `Newtonsoft.Json` reaches the closure of Core, `Destination.Kafka`, `Destination.Http`, `Outbox.PostgreSql` or Hosting. `Google.Apis.Auth` is pinned centrally in `Directory.Packages.props` (`1.78.0`). NuGet audit gates all three (`NuGetAuditMode=all`, `NuGetAuditLevel=high`, warnings as errors, [ADR 0013](./0013-adopt-pernix-ci-and-tag-only-versions.md)), so a high advisory on any of them fails the build. The host references the package, so the image carries all three. An embedder that does not reference `Credentials.Google` pulls none of them.
- The relay ships a sixth lockstep package, `Pernix.OutboxRelay.Credentials.Google`.
- Core's public surface grows by `AccessToken`, `ITokenProvider`, `ITokenProviderFactory`, `TokenProviderSection`, `TokenProviderServiceCollectionExtensions.AddTokenProviders` and `TokenFailure`. `AddOutboxRelayCore`, `AddKafkaDestination` and `AddGoogleCredentials` each call `AddTokenProviders()`, so each works standalone.
- Any package or host can add a token kind by registering an `ITokenProviderFactory`, with no Core change. Tests use this for a fake kind. P24b consumes `ITokenProvider` from `Outbox.PostgreSql` without referencing Kafka.
- The send path and the allocation guard ceilings are unchanged. Token work runs once per refresh per provider name plus one set call per client.
- New log events: 205 `KafkaTokenRefreshFailed` (Warning), 400 Google provider identity on first fetch (Information), 401 Google credential without expiry, 5 min fallback (Debug). None carries a token, password, access token or response body.
- An auth failure at startup surfaces as the existing probe `describe timed out` failure, with event 205 or librdkafka's authentication error (202) beside it to name the cause.
- The Google token layout follows Google's reference Python handler, not a formal specification, with compact JSON and integer seconds. A test vector pins it. CI has no GCP access, so the real check is a post-release smoke on Managed Kafka. `ssl.ca.location=probe` on the statically linked librdkafka is also proven only by that smoke. The fallback is `Tls.CaFile=/etc/ssl/certs/ca-certificates.crt`.
- Hot reload of credentials, CA files and provider settings stays unsupported, like the rest of the relay configuration.
