# Outbox Relay runbook

Deploying and running the relay with a PostgreSQL outbox and a Kafka destination. Settings, defaults, log events and metric meanings are in [`configuration.md`](configuration.md) and [`delivery.md`](delivery.md). This runbook links to them and repeats only the alert table.

## 1. Scope

- One relay deployment per domain, 2 replicas. One replica leads each outbox and delivers. The other takes over when the leader stops or loses its PostgreSQL session.
- Outbox: a PostgreSQL table created from [`sql/postgresql/V001__create_outbox.sql`](../sql/postgresql/V001__create_outbox.sql), in `Ordering.Mode` `PerKey`.
- Destinations: one Kafka topic, plus a second Kafka topic for dead letters.
- Delivery is at least once. Consumers deduplicate (section 7).
- Reference: [Outbox configuration](configuration.md#outbox-configuration), [Startup validation](configuration.md#startup-validation), [PostgreSQL prerequisites](configuration.md#postgresql-prerequisites), [Graceful stop](delivery.md#graceful-stop), [Operator actions](delivery.md#operator-actions), [Health](configuration.md#health), [Metrics](configuration.md#metrics).

## 2. Deploy

- Image: `ghcr.io/pernix-labs/pernix-outbox-relay:<version>`.
- Set env `SERVICE_VERSION=<version>` in the deployment. Without it, telemetry `service.version` is `0.0.0-ci.g<sha7>`, the CI build version baked into the image.
- `SERVICE_COMMIT` comes from the image and needs no setting.

### 2a. appsettings

One `PerKey` outbox on table `public.outbox`, delivering to Kafka destination `Snapshots`, with dead letters to Kafka destination `SnapshotsDlq`. Relay settings sit under the `OutboxRelay` section. The file is [`docs/runbook-appsettings.example.json`](runbook-appsettings.example.json). `RunbookExampleTests` binds and validates it, and checks that this section embeds it verbatim.

```json
{
  "OutboxRelay": {
    "KafkaClusters": {
      "Main": {
        "BootstrapServers": "b-1.msk:9092,b-2.msk:9092",
        "Producer": {
          "security.protocol": "PLAINTEXT"
        }
      }
    },
    "Destinations": [
      {
        "Name": "Snapshots",
        "Transport": "Kafka",
        "Kafka": {
          "Cluster": "Main",
          "Topic": "riskbackoffice.snapshots"
        }
      },
      {
        "Name": "SnapshotsDlq",
        "Transport": "Kafka",
        "Kafka": {
          "Cluster": "Main",
          "Topic": "riskbackoffice.snapshots.dlq"
        }
      }
    ],
    "Outboxes": [
      {
        "Name": "ConfigSnapshots",
        "Destination": "Snapshots",
        "Database": {
          "Provider": "PostgreSql",
          "Connection": "Main",
          "Table": "public.outbox"
        },
        "Polling": {
          "Interval": "00:00:01",
          "BatchSize": 500
        },
        "Retry": {
          "MaxRetryAttempts": 3,
          "InitialDelay": "00:00:10",
          "BackoffMultiplier": 2.0,
          "MaxDelay": "00:05:00"
        },
        "DeadLetter": {
          "Destination": "SnapshotsDlq"
        },
        "Ordering": {
          "Mode": "PerKey",
          "OnPermanentFailure": "Continue"
        }
      }
    ]
  }
}
```

- `OutboxRelay:ConnectionStrings:Main` is not in the file. It holds a password, so it comes from a Kubernetes secret as env var `OutboxRelay__ConnectionStrings__Main`. A root `ConnectionStrings__Main` is not read. Startup refuses an empty or missing value.
- The image ships `appsettings.json` with the diagnostics listener and `HostOptions:ShutdownTimeout` `00:00:28`, which covers the default 27 s stop budget (`OutboxRelay:StopBudget`). A different budget needs `ShutdownTimeout` at least budget + 1 s (2d). `HostOptions`, `Kestrel` and `Logging` stay at the root. Mount the domain settings as `/app/appsettings.Production.json` (the ASP.NET Core default environment is `Production`), or set them as env vars (2b).
- The topics must exist before the first start. `SnapshotsDlq` must not be compacted. Startup describes both and refuses a missing topic or a compacted dead-letter topic.
- `Ordering.OnPermanentFailure` `Continue` dead-letters a permanently failed row and moves on. `Block` holds its key until an operator acts (section 6c).

### 2b. The same settings as environment variables

```sh
OutboxRelay__ConnectionStrings__Main=<from secret>
OutboxRelay__KafkaClusters__Main__BootstrapServers=b-1.msk:9092,b-2.msk:9092
OutboxRelay__KafkaClusters__Main__Producer__security.protocol=PLAINTEXT
OutboxRelay__Destinations__0__Name=Snapshots
OutboxRelay__Destinations__0__Transport=Kafka
OutboxRelay__Destinations__0__Kafka__Cluster=Main
OutboxRelay__Destinations__0__Kafka__Topic=riskbackoffice.snapshots
OutboxRelay__Destinations__1__Name=SnapshotsDlq
OutboxRelay__Destinations__1__Transport=Kafka
OutboxRelay__Destinations__1__Kafka__Cluster=Main
OutboxRelay__Destinations__1__Kafka__Topic=riskbackoffice.snapshots.dlq
OutboxRelay__Outboxes__0__Name=ConfigSnapshots
OutboxRelay__Outboxes__0__Destination=Snapshots
OutboxRelay__Outboxes__0__Database__Provider=PostgreSql
OutboxRelay__Outboxes__0__Database__Connection=Main
OutboxRelay__Outboxes__0__Database__Table=public.outbox
OutboxRelay__Outboxes__0__Polling__Interval=00:00:01
OutboxRelay__Outboxes__0__Polling__BatchSize=500
OutboxRelay__Outboxes__0__Retry__MaxRetryAttempts=3
OutboxRelay__Outboxes__0__Retry__InitialDelay=00:00:10
OutboxRelay__Outboxes__0__Retry__BackoffMultiplier=2.0
OutboxRelay__Outboxes__0__Retry__MaxDelay=00:05:00
OutboxRelay__Outboxes__0__DeadLetter__Destination=SnapshotsDlq
OutboxRelay__Outboxes__0__Ordering__Mode=PerKey
OutboxRelay__Outboxes__0__Ordering__OnPermanentFailure=Continue
```

The librdkafka key `security.protocol` keeps its dot in the variable name. Durations use `hh:mm:ss`. A bare number (`"Interval": "5"`) is refused.

### 2c. Upgrading from root-level settings

This image reads relay settings only under `OutboxRelay`. Before rolling it out, move every relay key in each source the deployment uses ([Migrating from root-level settings](configuration.md#migrating-from-root-level-settings) has the full mapping):

- **SSM Parameter Store.** Move parameters `.../Outboxes/...`, `.../Destinations/...`, `.../KafkaClusters/...` and `.../ConnectionStrings/<name>` to `.../OutboxRelay/Outboxes/...`, `.../OutboxRelay/Destinations/...`, `.../OutboxRelay/KafkaClusters/...` and `.../OutboxRelay/ConnectionStrings/<name>`.
- **Helm values.** Rename env keys `Outboxes__*`, `Destinations__*`, `KafkaClusters__*` and `ConnectionStrings__*` to `OutboxRelay__Outboxes__*`, `OutboxRelay__Destinations__*`, `OutboxRelay__KafkaClusters__*` and `OutboxRelay__ConnectionStrings__*`. The secret reference for the connection string becomes `OutboxRelay__ConnectionStrings__Main`.
- **Mounted appsettings and command line.** Nest the relay sections under `"OutboxRelay"` and prefix command-line keys with `OutboxRelay:`.
- `HostOptions`, `Kestrel`, `Logging`, `SERVICE_*` and `OTEL_*` do not change.

A pod started with only root-level relay settings finds no outbox, logs `StartupFailed` with `OutboxRelay.Outboxes: at least one outbox is required` and exits `1` (section 6e). The relay does not name root keys one by one, so use the mapping above. Root keys left behind are ignored. After the migration, remove them from appsettings, SSM parameter paths, Helm env values and the command line.

### 2d. Cloud Run

Cloud Run sends SIGKILL 10 s after SIGTERM. Set an 8 s stop budget and a 9 s host shutdown timeout, so the relay and the host finish before it:

```json
{
  "HostOptions": { "ShutdownTimeout": "00:00:09" },
  "OutboxRelay": { "StopBudget": "00:00:08" }
}
```

As env vars: `OutboxRelay__StopBudget=00:00:08` and `HostOptions__ShutdownTimeout=00:00:09`. The leader drains sends until T0 + 5.926 s, runs commits and disposes until T0 + 7.407 s and closes its session by T0 + 8 s ([Graceful stop](delivery.md#graceful-stop)). Startup logs `StopBudgetConfigured` (event 133) with these offsets. A shorter budget cuts more in-flight work on stop: cut rows stay in the table and the next leader sends them again, so expect more duplicates, never loss.

### 2e. Cloud Run + GCP Managed Kafka

The 2b settings on Cloud Run, delivering to a GCP Managed Service for Apache Kafka cluster over SASL_SSL with OAUTHBEARER. The relay authenticates as the Cloud Run service account through the `GoogleManagedKafka` token provider. No Kafka secret is stored. Settings: [Kafka security](configuration.md#kafka-security), [Token providers](configuration.md#token-providers).

Prerequisites:

- A service account for the relay with `roles/managedkafka.client` on the project or the cluster:

  ```sh
  gcloud projects add-iam-policy-binding <project> \
    --member=serviceAccount:outbox-relay@<project>.iam.gserviceaccount.com \
    --role=roles/managedkafka.client
  ```

- The same service account can read the connection string secret (`roles/secretmanager.secretAccessor` on `<secret>`).
- `<subnet-with-kafka-access>` is a subnet the cluster's network configuration names, so the bootstrap address resolves and routes inside the VPC.
- Both topics exist. The dead-letter topic is not compacted.

Deploy:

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

`relay.env.yaml`, complete apart from the connection string, which `--set-secrets` supplies. It includes the 2d stop budget. Values are quoted so YAML keeps them as strings. `CloudRunManagedKafkaExampleTests` loads this block and validates it.

```yaml
# relay.env.yaml
SERVICE_VERSION: "<version>"
HostOptions__ShutdownTimeout: "00:00:09"
OutboxRelay__StopBudget: "00:00:08"
OutboxRelay__TokenProviders__Gcp__Kind: "GoogleManagedKafka"
OutboxRelay__KafkaClusters__Main__BootstrapServers: "bootstrap.<cluster-id>.<region>.managedkafka.<project>.cloud.goog:9092"
OutboxRelay__KafkaClusters__Main__Security__Protocol: "SaslSsl"
OutboxRelay__KafkaClusters__Main__Security__Sasl__Mechanism: "OAuthBearer"
OutboxRelay__KafkaClusters__Main__Security__Sasl__TokenProvider: "Gcp"
OutboxRelay__Destinations__0__Name: "Events"
OutboxRelay__Destinations__0__Transport: "Kafka"
OutboxRelay__Destinations__0__Kafka__Cluster: "Main"
OutboxRelay__Destinations__0__Kafka__Topic: "<topic>"
OutboxRelay__Destinations__1__Name: "EventsDlq"
OutboxRelay__Destinations__1__Transport: "Kafka"
OutboxRelay__Destinations__1__Kafka__Cluster: "Main"
OutboxRelay__Destinations__1__Kafka__Topic: "<dead-letter-topic>"
OutboxRelay__Outboxes__0__Name: "Main"
OutboxRelay__Outboxes__0__Destination: "Events"
OutboxRelay__Outboxes__0__Database__Provider: "PostgreSql"
OutboxRelay__Outboxes__0__Database__Connection: "Main"
OutboxRelay__Outboxes__0__Database__Table: "public.outbox"
OutboxRelay__Outboxes__0__Polling__Interval: "00:00:01"
OutboxRelay__Outboxes__0__Polling__BatchSize: "500"
OutboxRelay__Outboxes__0__Retry__MaxRetryAttempts: "3"
OutboxRelay__Outboxes__0__Retry__InitialDelay: "00:00:10"
OutboxRelay__Outboxes__0__Retry__BackoffMultiplier: "2.0"
OutboxRelay__Outboxes__0__Retry__MaxDelay: "00:05:00"
OutboxRelay__Outboxes__0__DeadLetter__Destination: "EventsDlq"
OutboxRelay__Outboxes__0__Ordering__Mode: "PerKey"
OutboxRelay__Outboxes__0__Ordering__OnPermanentFailure: "Continue"
```

Every key is dot-free, so Cloud Run accepts each name. Do not set `security.protocol` or any other [owned key](configuration.md#kafka-security) under `Producer`: `Security` sets them and startup refuses the duplicate.

**`Security.Tls.CaFile`.** Leave it unset for Managed Kafka. The brokers present certificates from a public CA, and the relay sets `ssl.ca.location=probe`, so librdkafka finds the image's system bundle. Set it when:

- the broker certificate comes from a private or self-signed CA: point it at a PEM file with that CA, mounted into the container;
- `probe` does not find the system bundle (TLS handshake failures in event 202 against a public-CA broker): set `OutboxRelay__KafkaClusters__Main__Security__Tls__CaFile: "/etc/ssl/certs/ca-certificates.crt"`.

Startup logs `GoogleTokenProviderReady` (event 400) with the service account email once the first token is fetched. That is the identity the broker sees.

Troubleshooting:

| Symptom | Cause | Fix |
|---|---|---|
| `KafkaTokenRefreshFailed` (event 205) with `InvalidOperationException`, then `describe timed out` at start | No ADC in the container, or ADC cannot report an email (gcloud user login, external account) and no `Principal` is set | On Cloud Run, check `--service-account`. Otherwise set `OutboxRelay__TokenProviders__Gcp__GoogleManagedKafka__Principal` to the identity's email. |
| Event 205 with `HttpRequestException` or `TokenResponseException` | Metadata server or token endpoint unreachable, or IAM refuses the token | Check egress to `metadata.google.internal` and the service account's state. |
| `KafkaClientError` (event 202) with an authentication error, no 205 | The broker rejects the token: the service account lacks `roles/managedkafka.client`, or the token format is wrong | Grant the role (prerequisites). If the role is present, report the 202 text with the relay version. |
| Event 202 with an SSL handshake or certificate verify error | Wrong CA, or `probe` found no bundle | See `Security.Tls.CaFile` above. |
| `OutboxRelay.Destinations[<name>]: topic '<topic>' describe timed out` at start, no 205 or 202 | The bootstrap address does not resolve or route from the subnet, or the port is not `9092` | Check `--network`, `--subnet`, the cluster's network configuration and `BootstrapServers`. |
| `OutboxRelay.KafkaClusters[Main].Producer.<key>: set by Security; remove it` | A `Producer` entry sets a key `Security` owns | Remove the `Producer` entry. |

### 2f. Cloud Run + Cloud SQL (IAM database authentication)

The 2e deployment with the outbox on Cloud SQL for PostgreSQL. The relay logs in to Cloud SQL as the Cloud Run service account through the `GoogleCloudSql` token provider: each new connection sends a fresh OAuth2 access token as its password. No database password is stored. Settings: [PostgreSQL token password](configuration.md#postgresql-token-password), [`GoogleCloudSql`](configuration.md#googlecloudsql).

Prerequisites, in addition to 2e:

- IAM database authentication on the instance. `--database-flags` replaces the instance's whole flag list, so repeat every flag already set:

  ```sh
  gcloud sql instances patch <instance> --database-flags=cloudsql.iam_authentication=on
  ```

- An IAM database user for the service account. Its name is the email without `.gserviceaccount.com`:

  ```sh
  gcloud sql users create outbox-relay@<project>.iam --instance=<instance> --type=cloud_iam_service_account
  ```

- `roles/cloudsql.instanceUser` for the service account. Add `roles/cloudsql.client` for the proxy variants below:

  ```sh
  gcloud projects add-iam-policy-binding <project> \
    --member=serviceAccount:outbox-relay@<project>.iam.gserviceaccount.com \
    --role=roles/cloudsql.instanceUser
  ```

- The section 3 grants, to the IAM database user. The name needs quotes in SQL:

  ```sql
  GRANT SELECT, UPDATE, DELETE ON public.outbox TO "outbox-relay@<project>.iam";
  GRANT pg_monitor TO "outbox-relay@<project>.iam";
  ```

- A direct connection to the instance's private IP, or the Cloud SQL Auth Proxy (a TCP tunnel, it keeps session advisory locks). No Cloud SQL Managed Connection Pooling and no PgBouncer (section 3).
- The instance's server CA in Secret Manager, readable by the service account (`roles/secretmanager.secretAccessor`):

  ```sh
  gcloud sql instances describe <instance> --format='value(serverCaCert.cert)' > server-ca.pem
  gcloud secrets create <server-ca-secret> --data-file=server-ca.pem
  ```

- `<subnet>` reaches both the Kafka cluster and the instance's private IP.

Deploy. The connection string holds no secret, so it sits in `relay.env.yaml`. `--set-secrets` mounts the server CA as a file:

```sh
gcloud run deploy outbox-relay \
  --image=<registry>/outbox-relay:<version> \
  --service-account=outbox-relay@<project>.iam.gserviceaccount.com \
  --network=<vpc> --subnet=<subnet> --vpc-egress=private-ranges-only \
  --no-cpu-throttling --min-instances=1 \
  --set-secrets=/etc/relay/cloudsql/server-ca.pem=<server-ca-secret>:latest \
  --env-vars-file=relay.env.yaml
```

`relay.env.yaml`, the 2e block plus the connection string, the `CloudSql` token provider and the outbox's `PasswordTokenProvider`. `CloudRunCloudSqlExampleTests` loads this block and validates it.

```yaml
# relay.env.yaml (Cloud SQL)
SERVICE_VERSION: "<version>"
HostOptions__ShutdownTimeout: "00:00:09"
OutboxRelay__StopBudget: "00:00:08"
OutboxRelay__ConnectionStrings__Main: "Host=<private-ip>;Port=5432;Database=<db>;SSL Mode=VerifyCA;Root Certificate=/etc/relay/cloudsql/server-ca.pem"
OutboxRelay__TokenProviders__Gcp__Kind: "GoogleManagedKafka"
OutboxRelay__TokenProviders__CloudSql__Kind: "GoogleCloudSql"
OutboxRelay__KafkaClusters__Main__BootstrapServers: "bootstrap.<cluster-id>.<region>.managedkafka.<project>.cloud.goog:9092"
OutboxRelay__KafkaClusters__Main__Security__Protocol: "SaslSsl"
OutboxRelay__KafkaClusters__Main__Security__Sasl__Mechanism: "OAuthBearer"
OutboxRelay__KafkaClusters__Main__Security__Sasl__TokenProvider: "Gcp"
OutboxRelay__Destinations__0__Name: "Events"
OutboxRelay__Destinations__0__Transport: "Kafka"
OutboxRelay__Destinations__0__Kafka__Cluster: "Main"
OutboxRelay__Destinations__0__Kafka__Topic: "<topic>"
OutboxRelay__Destinations__1__Name: "EventsDlq"
OutboxRelay__Destinations__1__Transport: "Kafka"
OutboxRelay__Destinations__1__Kafka__Cluster: "Main"
OutboxRelay__Destinations__1__Kafka__Topic: "<dead-letter-topic>"
OutboxRelay__Outboxes__0__Name: "Main"
OutboxRelay__Outboxes__0__Destination: "Events"
OutboxRelay__Outboxes__0__Database__Provider: "PostgreSql"
OutboxRelay__Outboxes__0__Database__Connection: "Main"
OutboxRelay__Outboxes__0__Database__Table: "public.outbox"
OutboxRelay__Outboxes__0__Database__PasswordTokenProvider: "CloudSql"
OutboxRelay__Outboxes__0__Polling__Interval: "00:00:01"
OutboxRelay__Outboxes__0__Polling__BatchSize: "500"
OutboxRelay__Outboxes__0__Retry__MaxRetryAttempts: "3"
OutboxRelay__Outboxes__0__Retry__InitialDelay: "00:00:10"
OutboxRelay__Outboxes__0__Retry__BackoffMultiplier: "2.0"
OutboxRelay__Outboxes__0__Retry__MaxDelay: "00:05:00"
OutboxRelay__Outboxes__0__DeadLetter__Destination: "EventsDlq"
OutboxRelay__Outboxes__0__Ordering__Mode: "PerKey"
OutboxRelay__Outboxes__0__Ordering__OnPermanentFailure: "Continue"
```

The connection string sets no `Username`: the relay uses the token's principal, `outbox-relay@<project>.iam`. It sets no `Password`, and startup refuses one.

**TLS.** A direct private-IP connection needs `SSL Mode=VerifyCA` with the instance server CA as `Root Certificate`. The server certificate name does not match an IP, so `VerifyFull` fails. An instance with a CAS-based server CA, reached through its DNS name, can use `VerifyFull`. Startup refuses any other `SSL Mode` and `Trust Server Certificate=true` for a host that is not local. When the instance's server CA rotates, update `<server-ca-secret>` before the switch and redeploy.

Proxy variants. Both hosts are local, so the token never leaves the container's network namespace and the relay requires no `SSL Mode`. The proxy owns TLS to Cloud SQL. Both need `roles/cloudsql.client`. Drop `--set-secrets` for the CA:

- **Cloud Run Cloud SQL connection** (a Unix socket). Add `--add-cloudsql-instances=<project>:<region>:<instance>` to the deploy and set:

  ```yaml
  OutboxRelay__ConnectionStrings__Main: "Host=/cloudsql/<project>:<region>:<instance>;Database=<db>"
  ```

- **Cloud SQL Auth Proxy sidecar** on `127.0.0.1:5432`, started without `--auto-iam-authn` (the relay sends the token itself), with `--private-ip` for a private-IP instance. Set:

  ```yaml
  OutboxRelay__ConnectionStrings__Main: "Host=127.0.0.1;Port=5432;Database=<db>"
  ```

**Startup rule.** A token fetch that fails at start fails startup: `StartupFailed` with `database unreachable (token provider 'CloudSql' failed (...))`, exit `1`, and Cloud Run restarts the container. After start, token failures behave like a database outage (event 104, `/readyz` 503, no leadership, no row lost) and recover without a restart (event 105).

**Session.** The leader session outlives its token's expiry, because Cloud SQL checks the token at login only. The relay does not reconnect on token expiry. A lost session reopens with a fresh token. The user name is taken once per process, so a new service account needs a redeploy, which a service account change on Cloud Run is anyway.

Startup logs `GoogleCloudSqlTokenProviderReady` (event 402) with the service account email and the Cloud SQL user name once the first token is fetched. That is the user the database sees.

Troubleshooting:

| Symptom | Cause | Fix |
|---|---|---|
| `StartupFailed` with `OutboxRelay.Outboxes[Main]: database unreachable (token provider 'CloudSql' failed (<type>))` | The token fetch failed at start: no ADC in the container, metadata server or token endpoint unreachable, or IAM refuses the token | Cloud Run restarts the container. Check `--service-account` and egress to `metadata.google.internal`. |
| Event 104 `database unreachable (token provider 'CloudSql' failed (<type>))`, `/readyz` 503, after a healthy start | The token fetch failed, or took longer than 4 s (`TimeoutException`), while opening a connection | The worker retries and logs event 105 on recovery, no restart. If it persists, check as in the row above. An open leader session keeps delivering. |
| `table 'public.outbox' could not be validated (28P01)` or `(28000)` at start, or event 104 with `PostgresException 28P01` | Cloud SQL rejects the token: `cloudsql.iam_authentication` is off, the IAM database user is missing, the service account lacks `roles/cloudsql.instanceUser`, or the user name differs | Check the prerequisites. `gcloud sql users list --instance=<instance>` must list `outbox-relay@<project>.iam`, the user name event 402 shows. |
| Startup failure or event 104 with an exception type and no SqlState, on a direct private IP | TLS verification failed: wrong or outdated `Root Certificate`, or `VerifyFull` against the per-instance CA on an IP | Use `SSL Mode=VerifyCA` with the server CA from `gcloud sql instances describe`. Refresh the secret after a CA rotation. |
| `database unreachable (token provider 'CloudSql' reported no principal; set Username in the connection string)` | ADC reports no email (gcloud user login, external account credentials) and `Principal` is unset | Set `OutboxRelay__TokenProviders__CloudSql__GoogleCloudSql__Principal` to the identity's email, or `Username` in the connection string. |

### 2g. Cloud Run + Google Cloud Observability

The 2e deployment exporting traces and metrics straight to Google Cloud Observability through the Telemetry API (`https://telemetry.googleapis.com`), with no collector. The `GoogleCloudTelemetry` token provider supplies the Cloud Run service account's access token as the `Authorization` header of each export request. No telemetry secret is stored. Logs are not exported: they stay on stdout, where Cloud Logging collects them. Settings: [OTLP export authorization](configuration.md#otlp-export-authorization), [`GoogleCloudTelemetry`](configuration.md#googlecloudtelemetry).

Prerequisites, in addition to 2e:

- The Telemetry, Cloud Trace and Cloud Monitoring APIs:

  ```sh
  gcloud services enable telemetry.googleapis.com cloudtrace.googleapis.com monitoring.googleapis.com --project=<PROJECT_ID>
  ```

- `roles/telemetry.tracesWriter` and `roles/monitoring.metricWriter` for the service account:

  ```sh
  gcloud projects add-iam-policy-binding <PROJECT_ID> \
    --member=serviceAccount:outbox-relay@<PROJECT_ID>.iam.gserviceaccount.com \
    --role=roles/telemetry.tracesWriter
  gcloud projects add-iam-policy-binding <PROJECT_ID> \
    --member=serviceAccount:outbox-relay@<PROJECT_ID>.iam.gserviceaccount.com \
    --role=roles/monitoring.metricWriter
  ```

- Egress to `telemetry.googleapis.com`. With `--vpc-egress=private-ranges-only`, as in the deploy below, public Google APIs go out directly.

Deploy, the 2e command unchanged:

```sh
gcloud run deploy outbox-relay \
  --image=<registry>/outbox-relay:<version> \
  --service-account=outbox-relay@<PROJECT_ID>.iam.gserviceaccount.com \
  --network=<vpc> --subnet=<subnet-with-kafka-access> --vpc-egress=private-ranges-only \
  --no-cpu-throttling --min-instances=1 \
  --set-secrets=OutboxRelay__ConnectionStrings__Main=<secret>:latest \
  --env-vars-file=relay.env.yaml
```

`relay.env.yaml`, the 2e block plus three `OTEL_*` lines, the `telemetry` token provider and the reference to it. Replace `<PROJECT_ID>` with the project ID, not its number. `CloudRunTelemetryExampleTests` loads this block and validates it.

```yaml
# relay.env.yaml (Google Cloud Observability)
SERVICE_VERSION: "<version>"
HostOptions__ShutdownTimeout: "00:00:09"
OTEL_EXPORTER_OTLP_ENDPOINT: "https://telemetry.googleapis.com"
OTEL_EXPORTER_OTLP_PROTOCOL: "http/protobuf"
OTEL_RESOURCE_ATTRIBUTES: "gcp.project_id=<PROJECT_ID>"
OutboxRelay__StopBudget: "00:00:08"
OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider: "telemetry"
OutboxRelay__TokenProviders__telemetry__Kind: "GoogleCloudTelemetry"
OutboxRelay__TokenProviders__Gcp__Kind: "GoogleManagedKafka"
OutboxRelay__KafkaClusters__Main__BootstrapServers: "bootstrap.<cluster-id>.<region>.managedkafka.<PROJECT_ID>.cloud.goog:9092"
OutboxRelay__KafkaClusters__Main__Security__Protocol: "SaslSsl"
OutboxRelay__KafkaClusters__Main__Security__Sasl__Mechanism: "OAuthBearer"
OutboxRelay__KafkaClusters__Main__Security__Sasl__TokenProvider: "Gcp"
OutboxRelay__Destinations__0__Name: "Events"
OutboxRelay__Destinations__0__Transport: "Kafka"
OutboxRelay__Destinations__0__Kafka__Cluster: "Main"
OutboxRelay__Destinations__0__Kafka__Topic: "<topic>"
OutboxRelay__Destinations__1__Name: "EventsDlq"
OutboxRelay__Destinations__1__Transport: "Kafka"
OutboxRelay__Destinations__1__Kafka__Cluster: "Main"
OutboxRelay__Destinations__1__Kafka__Topic: "<dead-letter-topic>"
OutboxRelay__Outboxes__0__Name: "Main"
OutboxRelay__Outboxes__0__Destination: "Events"
OutboxRelay__Outboxes__0__Database__Provider: "PostgreSql"
OutboxRelay__Outboxes__0__Database__Connection: "Main"
OutboxRelay__Outboxes__0__Database__Table: "public.outbox"
OutboxRelay__Outboxes__0__Polling__Interval: "00:00:01"
OutboxRelay__Outboxes__0__Polling__BatchSize: "500"
OutboxRelay__Outboxes__0__Retry__MaxRetryAttempts: "3"
OutboxRelay__Outboxes__0__Retry__InitialDelay: "00:00:10"
OutboxRelay__Outboxes__0__Retry__BackoffMultiplier: "2.0"
OutboxRelay__Outboxes__0__Retry__MaxDelay: "00:05:00"
OutboxRelay__Outboxes__0__DeadLetter__Destination: "EventsDlq"
OutboxRelay__Outboxes__0__Ordering__Mode: "PerKey"
OutboxRelay__Outboxes__0__Ordering__OnPermanentFailure: "Continue"
```

`gcp.project_id` tells the Telemetry API which project the data belongs to. The relay does not derive it. To add more resource attributes, separate them with commas: `"gcp.project_id=<PROJECT_ID>,deployment.environment=prod"`.

**gRPC.** Set `OTEL_EXPORTER_OTLP_PROTOCOL: "grpc"` and keep the endpoint. The exporter reaches `telemetry.googleapis.com:443` over HTTP/2 with the same header.

**`x-goog-user-project`.** Leave it unset on Cloud Run: a service account token already belongs to its project. Set it only when ADC is a user login (`gcloud auth application-default login`, a local run), and only once, in `OTEL_EXPORTER_OTLP_HEADERS: "x-goog-user-project=<PROJECT_ID>"`. The relay never adds it. A request that carries it twice fails.

**Startup rule.** Startup does not fetch a telemetry token and does not fail on one. Token failures after start fail export only: `/readyz` stays 200 and delivery continues. The relay logs `GoogleTokenProviderReady` (event 400) for `telemetry` with the service account email on the first export, beside the event 400 of the `Gcp` provider.

| Event | Name | Level | When |
|---|---|---|---|
| 10 | `OtlpAuthorizationFailed` | Warning | Export authorization started failing: token provider name and reason. Once per streak. |
| 11 | `OtlpAuthorizationRecovered` | Information | Export authorized again after event 10. |
| 400 | `GoogleTokenProviderReady` | Information | First token of the `telemetry` provider: credential type and service account email. |

**SDK self-diagnostics.** The relay does not see export responses. A 400, 403 or other rejection shows only in the OpenTelemetry SDK's self-diagnostics log. The SDK reads `OTEL_DIAGNOSTICS.json` from the working directory, `/app` in the image, and writes `<process>.<pid>.log` to `LogDirectory`. Cloud Run offers no shell to read that file, so reproduce locally with a derived image:

```sh
cat > OTEL_DIAGNOSTICS.json <<'EOF'
{ "LogDirectory": "/otel-diag", "FileSize": 1024, "LogLevel": "Warning" }
EOF
printf 'FROM <registry>/outbox-relay:<version>\nCOPY OTEL_DIAGNOSTICS.json /app/\n' > Dockerfile.diag
docker build -f Dockerfile.diag -t outbox-relay-diag .
mkdir -p otel-diag && chmod 777 otel-diag
sed -n 's/^\([A-Za-z0-9_]*\): "\(.*\)"$/\1=\2/p' relay.env.yaml > relay.env
docker run --rm --env-file=relay.env \
  -e OutboxRelay__ConnectionStrings__Main='<connection-string>' \
  -e OTEL_EXPORTER_OTLP_HEADERS='x-goog-user-project=<PROJECT_ID>' \
  -e GOOGLE_APPLICATION_CREDENTIALS=/adc.json \
  -v "$HOME/.config/gcloud/application_default_credentials.json:/adc.json:ro" \
  -v "$PWD/otel-diag:/otel-diag" \
  outbox-relay-diag
```

The relay must start for export to run, so the database and broker must be reachable from the container. The log names the HTTP status or gRPC status of each failed export. Remove the file once done: the log grows to `FileSize` KiB and wraps.

Troubleshooting:

| Symptom | Cause | Fix |
|---|---|---|
| `OtlpAuthorizationFailed` (event 10) naming `telemetry` and an exception type | The token fetch failed: no ADC in the container, or the metadata server or token endpoint is unreachable | On Cloud Run, check `--service-account` and egress to `metadata.google.internal`. Locally, run `gcloud auth application-default login` or set `GOOGLE_APPLICATION_CREDENTIALS`. Export resumes on its own (event 11). |
| Event 10 with reason `timeout` | The token fetch took longer than `OTEL_EXPORTER_OTLP_TIMEOUT` | The fetch continues and the next export uses it. If it repeats, check the metadata server path as above. |
| No event 10, nothing in Cloud Trace or Monitoring, self-diagnostics show 403 or `PERMISSION_DENIED` | The service account lacks `roles/telemetry.tracesWriter` or `roles/monitoring.metricWriter`, or the Telemetry, Cloud Trace or Cloud Monitoring API is not enabled | Run the prerequisites. One signal missing points at that signal's role. |
| Token works and no event 10, but nothing appears in Cloud Trace or Monitoring, and self-diagnostics show 400 or `INVALID_ARGUMENT` | `gcp.project_id` is missing from `OTEL_RESOURCE_ATTRIBUTES`, or names a wrong project | Set `OTEL_RESOURCE_ATTRIBUTES: "gcp.project_id=<PROJECT_ID>"` and redeploy. |
| Self-diagnostics show requests failing after `x-goog-user-project` was set | The header is sent twice | Set it once, in `OTEL_EXPORTER_OTLP_HEADERS` only, and only for user credentials. |
| `StartupFailed` with `OutboxRelay.Telemetry.Otlp.AuthorizationTokenProvider: OTEL_EXPORTER_OTLP_HEADERS must not set header 'Authorization'` | A static `Authorization` header is set beside the token provider | Remove it from `OTEL_EXPORTER_OTLP_HEADERS`. |
| `StartupFailed` with `... OTEL_EXPORTER_OTLP_ENDPOINT must use https, or http to a loopback host (host '<host>')` | The endpoint is `http` to a remote host | Use `https://telemetry.googleapis.com`. |

## 3. Database prerequisites

- **DDL.** The domain applies [`V001__create_outbox.sql`](../sql/postgresql/V001__create_outbox.sql) with its own migration tool. The relay never runs DDL. The `route` column is required: startup refuses an outbox table without it. Startup also refuses an outbox table whose relay columns differ from V001 in type or nullability, so apply the script's column definitions unchanged.
- **Grants** for the relay's role, the minimum set:

  ```sql
  GRANT SELECT, UPDATE, DELETE ON public.outbox TO outbox_relay;
  GRANT pg_monitor TO outbox_relay;  -- or pg_read_all_stats; needed for outbox.gate_lag only
  ```

  The role must also reach the table (`CONNECT` on the database, `USAGE` on its schema). Startup refuses a role without `SELECT`, `UPDATE` or `DELETE` and names the missing privilege. Without `pg_monitor` the relay starts, logs `GateLagUnavailable` (event 132) once and reports no `outbox.gate_lag`.
- **Producer grant** for each publishing application role, for example:

  ```sql
  GRANT USAGE ON SCHEMA public TO riskbackoffice_app;
  GRANT INSERT ON public.outbox TO riskbackoffice_app;
  ```

  No `SELECT`, no sequence grant. Details: [client packages](client-packages.md#grants).
- **`idle_in_transaction_session_timeout`** for the domain's application roles, for example:

  ```sql
  ALTER ROLE riskbackoffice_app SET idle_in_transaction_session_timeout = '60s';
  ```

  A forgotten open transaction anywhere on the cluster stops every `PerKey` and `Strict` outbox there (section 6b). The relay does not set it.
- **Direct connection only.** No RDS Proxy, no PgBouncer transaction pooling, no Cloud SQL Managed Connection Pooling. Leadership uses session advisory locks, which do not survive them ([ADR 0003](adr/0003-leadership-by-postgresql-session-advisory-lock.md)). The Cloud SQL Auth Proxy is allowed: it is a TCP tunnel, each relay connection is its own server session, so it keeps advisory locks (section 2f).
- **Primary only.** Point the connection string at the primary (writer) endpoint. Startup refuses a read-only standby.

Details: [PostgreSQL prerequisites](configuration.md#postgresql-prerequisites).

## 4. Health

| Endpoint | 200 means | 503 means |
|---|---|---|
| `GET :5612/livez` | The process is up and every outbox worker loop runs and makes progress. | A worker loop stopped, or a worker is stuck on an await past its due time. Kubernetes restarts the pod. |
| `GET :5612/readyz` | The host has started, is not stopping, and every outbox database is reachable. | Starting, stopping, or an outbox database is unreachable. |

Neither fails on a broker outage, a gate stall, a delivery pause or a lock held by the other replica. A Kafka `PerKey` or `Strict` send has no timeout and never counts as stuck. Those conditions show in metrics and alerts (section 5), not in health. Details: [Health](configuration.md#health).

## 5. Alerts

Rules use Prometheus-style names. Map them to how your backend names the OTel metrics (`outbox.head_age` may arrive as `outbox_head_age_seconds`). Stats gauges come from the leader only, so `max by (outbox)` reads the leader's value.

| Alert | Rule (illustrative PromQL) | For |
|---|---|---|
| Leader count | `sum by (outbox) (outbox_leader) != 1` | 2m |
| Head age | `max by (outbox) (outbox_head_age) > 60` (assumed target, Q1) | 5m |
| Gate stall | `max by (outbox) (outbox_gate_lag) > 10 and on (outbox) max by (outbox) (outbox_pending) > 0` | 2m |
| Blocked | `max by (outbox) (outbox_blocked) > 0` (not summed across modes) | 1m |
| Destination faults | `sum by (outbox) (rate(outbox_destination_faults[5m])) > 0` | 10m |
| Pending growth | `deriv(outbox_pending[30m]) > 0` | 30m |
| Failed rows | max by (outbox) (outbox_retrying + outbox_blocked) > 100000 (assumed, Q1) | 15m |

`outbox.blocked` counts rows on `Strict` and keys on `PerKey`. Never sum it across outboxes of different modes.

First actions:

1. **Leader count.** `0`: no replica leads. Check `/readyz` and events 104 (`OutboxDatabaseUnreachable`) and 106 (`WorkerFaulted`). `2`: two replicas report leading, which points at a pooler between the relay and PostgreSQL. Check the connection goes direct (section 3). Flapping: section 6d.
2. **Head age.** Rows wait longer than the target. Read it with `outbox.gate_lag` and `outbox.retrying`. Gate lag high: section 6b. Destination faults rising: section 6a. Neither: check `outbox.pending` growth (a producer burst or a hot key, see [Scopes and sending](delivery.md#scopes-and-sending)).
3. **Gate stall.** A transaction holds the gate. Section 6b.
4. **Blocked.** A `Block` row holds its key (`PerKey`) or the outbox (`Strict`). Find it with the list query in [Operator actions](delivery.md#operator-actions), read `last_error`, fix the cause, then retry it from scratch or skip it. Act promptly: while failed rows keep changing, a blocked `PerKey` key with a large backlog of later rows is re-walked continuously (section 6c).
5. **Destination faults.** The outbox pauses on each fault. Read `DeliveryPaused` (event 110) for the error text. On a Kafka destination with `Routes`, a fault from a send's produce call or delivery report starts `route '<route>' topic '<topic>': `, naming the route and topic of the faulted send. Three faults keep their text without the prefix: `<code>: producer cannot be built`, `Local_Fatal: producer failed fatally before delivery report` and `Local_State: topic not described, ValidateAsync has not run`. On an `Http` destination with `Routes`, a status fault starts `route '<route>': `, for example `route 'alerts': HTTP 503`. Transport faults (connect, DNS, TLS, reset and `SendTimeout`) keep their text without the prefix ([Http delivery behavior](configuration.md#delivery-behavior)). Broker or topic problem: section 6a. Authorization or missing topic: fix the Kafka side. No restart is needed.
6. **Pending growth.** Delivery is slower than inserts. Check Head age, Gate stall and Destination faults first. If none fires, the producer rate exceeds the relay's rate for this mode ([Delivery (`PerKey` and `Strict`)](delivery.md#delivery-perkey-and-strict)).
7. **Failed rows.** Find the cause through the `Blocked` and `Destination faults` entries, then reset or delete failed rows ([Operator actions](delivery.md#operator-actions)). On `PerKey` and `Strict` the sum equals failed rows (one failed row per blocked key). On `None`, `outbox_blocked` is 0. Held rows and unmapped dead letters (section 6c, "Dead-letter route not mapped") count as failed rows. The failed-row summary and the stats statement both scan every failed row, see "Keep failed rows well below 500k per outbox" in [Operator actions](delivery.md#operator-actions).

Logs: `StatsUnavailable` (event 130) means the five stats gauges are absent until `StatsAvailable` (event 131). Absent gauges do not fire the rules above. Delivery is not affected.

## 6. Incidents

### 6a. Broker outage

- `PerKey` and `Strict` Kafka sends run with `message.timeout.ms` `0`: they wait for the broker instead of failing. No retry is spent, no pause, no dead letter. The outage shows as rows staying in the table: `outbox.head_age` and `outbox.pending` grow. `/livez` stays 200.
- When Kafka returns, the waiting sends complete and delivery resumes in order without action.
- Do not restart the relay to "unstick" it. A restart or rolling update during the outage abandons waiting sends at the stop drain deadline (20 s with the default budget). They are sent again by the next leader and can land twice ([Duplicates](delivery.md#duplicates)).
- `None` outboxes time out after 30 s (`Local_MsgTimedOut`), pause (`DeliveryPaused`, event 110) and resume (`DeliveryResumed`, event 112).
- Tested: `BrokerOutageTests` pauses Kafka for 180 s with `PerKey` and `Strict` sends in flight ([Broker-outage test](delivery.md#broker-outage-test-opt-in)).

### 6b. Gate stall

A long or forgotten write transaction anywhere on the PostgreSQL cluster, or a prepared transaction, stops every `PerKey` and `Strict` outbox on the cluster. `outbox.gate_lag` shows its age. `/livez` and `/readyz` stay 200.

Find the holder:

```sql
SELECT pid, usename, datname, application_name, state, xact_start, now() - xact_start AS age
FROM pg_stat_activity
WHERE backend_xid IS NOT NULL
ORDER BY xact_start;

SELECT gid, database, owner, prepared, now() - prepared AS age
FROM pg_prepared_xacts
ORDER BY prepared;
```

End it, after the owning team agrees:

- A running or idle-in-transaction session: `SELECT pg_terminate_backend(<pid>);`
- A prepared transaction: connect to its `database` and run `ROLLBACK PREPARED '<gid>';` (or `COMMIT PREPARED '<gid>';` if its owner says it must commit).

Delivery resumes on the next read. Prevent it with `idle_in_transaction_session_timeout` (section 3). Prepared transactions are not covered by that timeout.

### 6c. Blocked or failed rows

- List, retry from scratch, skip: [Operator actions](delivery.md#operator-actions). On `PerKey` and `Strict` a reset or delete is picked up within about one `Polling.Interval`. On `PerKey`, while the cursor walks a backlog, the rewind waits for the walk's end, or 60 s after the walk's last progress (no read for lack of room, reads of only overflowing rows, or reads that end at or before the furthest row already read in this walk, such as the re-read after an overflow move-back), whichever comes first (Large blocked-key backlog below). No restart.
- A dead-letter pending row (`retry_count` above `Retry.MaxRetryAttempts`, not held: `last_error` not starting `route not mapped: `) keeps retrying its dead letter. Its send error is in `DeadLetterFailed` (event 119).
- **Held rows** (`MessageHeld`, event 125, `last_error` starting `route not mapped: `). Cause: the destination does not accept the row's route. A routed row on a one-address destination (a Kafka destination with `Topic`), a NULL route on a `Routes` destination, or a route the `Routes` map lacks ([Routing](delivery.md#routing)). The row is held in place: no retry spent, never dead-lettered or dropped. `PerKey` holds its key, `Strict` holds the outbox, `None` skips the row. Find them with "List held rows" in [Operator actions](delivery.md#operator-actions). Fix the configuration (map the route) or the producer (write a mapped route), then restart the relay: routes are fixed at startup. Held rows then deliver within `Retry.MaxDelay`, or at once after retry from scratch. Skip a row that must not be delivered.
- **Dead-letter route not mapped.** Symptom: `DeadLetterFailed` (event 119) with error `dead-letter route not mapped: <route>` (`(none)` for a NULL route) at each attempt, then `DeadLetterRetryScheduled` (event 122). No `outbox.destination_faults`, no pause. The row counts in `outbox_retrying`, so it shows in the `Failed rows` alert. Unlike a held row, its `last_error` keeps the original failure reason and does not start with `route not mapped: `. Cause: configuration drift since the startup coverage check. The dead-letter destination's `Routes` lacks the row's route ([Dead letters](delivery.md#dead-letters)). Fix: map the route in the dead-letter destination's `Routes` and restart the relay. The row dead-letters on its next due read. On `PerKey` and `Strict` it holds its scope until then.
- `MessageBlocked` (event 123) logs each blocked row once. `MessageDropped` (event 120) means a message was lost because no `DeadLetter.Destination` was set.
- **Large blocked-key backlog.** After each applied rewind (`DeliveryRewound`, event 124, Debug) the `PerKey` cursor re-walks the later rows of blocked keys, ⌈N / `Polling.BatchSize`⌉ reads for N rows. A failure, summary or safety rewind asked for while a walk runs waits until that walk reaches the gate frontier (a read returns fewer than `Polling.BatchSize` rows) while the walk progresses, or 60 s after its last progress (no read for lack of room, reads of only overflowing rows, or reads that end at or before the furthest row already read in this walk, such as the re-read after an overflow move-back), so a walk that keeps progressing completes ([Rewind](delivery.md#scopes-and-sending)). The safety rewind is asked for 60 s after the last applied rewind and then waits the same way. Measured: one blocked key holding 1M later rows of its own, `Polling.BatchSize` 500 and 1000, with no churn, one key failing on every send, or ten. A row released behind the backlog is delivered 1.25–2.56 s after the release. Under churn (one key or ten failing on every send), a stream of 50 msg/s over 100 other keys for 120 s behind the backlog arrives in full (6,000 / 6,000), p95 2.56–2.73 s, max 2.96–4.04 s. Read load while failed rows keep changing: the relay re-walks the backlog continuously, 38–45 walks per minute at 1M, 2,000 reads per walk at `Polling.BatchSize` 500 and 1,000 at 1000. That is about 43,000–84,000 reads and about 31–34 s of PostgreSQL server time per minute (estimated from walk counts and the measured per-read time). Limit: while the walk progresses, a release behind the backlog takes at most two walks plus one `Polling.Interval`, for any N. That stays within 30 s up to about 6.5M later rows (extrapolated from walk times measured at 1M and 3M, not measured). Above that it grows with N, about 4.2 s per million later rows plus one `Polling.Interval` (extrapolated), and delivery continues. This assumes new rows arrive slower than the cursor reads them, because a progressing walk ends only at a short read. The cursor read about 560k–750k rows/s end to end at 1M (measured). If the walk stops progressing, the rewind applies 60 s after its last progress. Still act on the `Blocked` alert: clearing the blocked or failing rows saves that read load. Once the blocked head is cleared, the key's own later rows drain one at a time at about 145 msg/s (measured at 1M), so 1M rows take about 1.9 h (extrapolated).

### 6d. Leadership flapping or `LeadershipReleasePending`

- Events: `LeadershipAcquired` 101, `LeadershipLost` 102 (with a sanitized reason), `LeadershipReleased` 103, `OutboxDatabaseUnreachable` 104, `OutboxDatabaseReachable` 105, `WorkerFaulted` 106, `LeadershipReleasePending` 107.
- **Flapping** (101 and 102 alternating, `outbox.leader` sum dipping to 0): the session keeps failing. Causes: network loss to the database, a database failover, the 5 s session deadline (for example a failed-row summary over very many failed rows, see the Failed rows alert), or a pooler between the relay and PostgreSQL. Fix the database path. Each takeover can resend rows the old leader sent but had not deleted (section 7).
- **`LeadershipReleasePending` (107)** on stop or lock loss: the leader could not release its lock cleanly (abandoned command, failed or timed-out unlock, broken connection, failed close, or "session close abandoned at stop deadline"). The lock stays held until PostgreSQL ends that backend, after about 11 s on network loss (server keepalives). The other replica takes over then. One 107 per rollout is harmless. Repeated 107 points at the database path.
- Check who holds the lock: `SELECT l.pid, a.application_name, a.client_addr FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory' AND l.granted;`. The relay's sessions use `application_name` `outbox-relay`.

### 6e. `CrashLoopBackOff` on `StartupFailed`

Startup checks are fatal. The pod logs one `StartupFailed` entry (event 2, Critical) and exits 1. The entry lists every failure of the first stage that failed: configuration, then outbox tables and databases, then destinations, then destination bounds and routes ([Startup validation](configuration.md#startup-validation)). Fix every listed failure and restart. A later stage can then report its own failures. Messages name setting paths, outboxes, destinations and tables, never connection string values or secrets. Relay setting paths start with `OutboxRelay.`.

`OutboxRelay.Outboxes: at least one outbox is required` means no outbox is configured under `OutboxRelay`. On an upgraded image this usually means the deployment still uses root-level relay settings. Move them (section 2c).

The `Database` transport is removed. A destination with `Transport` `Database` fails startup with `OutboxRelay.Destinations[<name>].Transport: transport 'Database' is not registered`.

### 6f. Known untested risks

- **Network loss while PostgreSQL sends a reply**. Not tested on PostgreSQL. The relay forces `tcp_user_timeout` 11000 and TCP keepalives on its sessions, and a session command has a 5 s deadline. Watch for 102 and 107 during network incidents.
- **Blocked-key backlog above 1M rows.** Re-walk under churn is measured up to 1M later rows of one blocked key (section 6c). Above about 6.5M later rows a release behind the backlog can take more than 30 s: at most two walks plus one `Polling.Interval` while the walk progresses, about 4.2 s per million later rows plus one `Polling.Interval` (extrapolated, not measured).

## 7. Duplicates

Consumers deduplicate on the producer's idempotency key, which the producer puts in `headers` or `payload` ([Write-order rule](delivery.md#write-order-rule)). Dead-letter consumers deduplicate on `x-original-outbox` and `x-original-id`.

Duplicates happen when:

- the leader stops or loses its lock after Kafka confirmed a send but before the row was deleted;
- the leader stops or loses its lock with sends in flight, and they land after the next leader sent the same rows (for example a rolling update during a broker outage). These can arrive out of order. First deliveries per key (`PerKey`) or per outbox (`Strict`) stay in gate order;
- a `None` send times out after 30 s but lands (Kafka `PerKey` and `Strict` sends have no timeout);
- a dead letter lands but the stop or lock loss comes before the commit.

Bound per loss event on `Strict`: at most `Polling.BatchSize` rows, one contiguous range in gate order. Only rows the old leader read and had not deleted can be sent again, and `Strict` holds at most `Polling.BatchSize` rows. The `Strict` leader-loss tests assert this bound. Details: [Duplicates](delivery.md#duplicates).
