# Outbox Relay configuration

## Configuration

Sources, last wins:

1. `appsettings.json` (+ `appsettings.{Environment}.json`)
2. Environment variables
3. Command line

All sources are loaded once at startup. There is no reload. A config change needs a restart.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `SERVICE_NAME` | `outbox-relay` | Service name. Sets OTel `service.name`. |
| `EnvironmentName` | none | Logged at startup. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | SDK default | OTLP collector endpoint. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | SDK default | OTLP protocol (`grpc` or `http/protobuf`). |
| `OTEL_EXPORTER_OTLP_HEADERS` | none | Static headers on every export request, `key1=value1,key2=value2`. Must not set `Authorization` when [OTLP export authorization](#otlp-export-authorization) is on. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | `10000` | Export request timeout in milliseconds. With OTLP export authorization it also bounds the token wait. |
| `OTEL_SERVICE_NAME` | `SERVICE_NAME` | Overrides OTel `service.name`. |
| `OTEL_RESOURCE_ATTRIBUTES` | none | Extra OTel resource attributes. Overrides `service.name` if set there. Google Cloud Observability needs `gcp.project_id=<project>` here. |
| `KESTREL__ENDPOINTS__DIAGNOSTICS__URL` | `http://+:5612` | Diagnostics (health) listener. |

The image's exporter (`AddOtlpExporter()`, OpenTelemetry .NET 1.20.1) reads only the generic `OTEL_EXPORTER_OTLP_*` variables above and ignores the per-signal variants (`OTEL_EXPORTER_OTLP_TRACES_*`, `OTEL_EXPORTER_OTLP_METRICS_*`). Traces and metrics share one endpoint, protocol, header set and timeout. An unreachable OTLP collector does not affect startup.

## Outbox configuration

All relay settings live under the `OutboxRelay` section, bound once at startup from the configuration chain above. The image and a host that embeds `Pernix.OutboxRelay.Hosting` read the same section, so the settings copy across unchanged. `HostOptions`, `Kestrel` and `Logging` stay at the root.

- `OutboxRelay:ConnectionStrings`: name → connection string.
- `OutboxRelay:KafkaClusters`: name → `BootstrapServers`, `Producer` (librdkafka producer properties) and `Security`, see [Kafka security](#kafka-security).
- `OutboxRelay:KafkaCredentials`: name → SASL username and password for Kafka clusters, see [`KafkaCredentials`](#kafkacredentials).
- `OutboxRelay:TokenProviders`: name → bearer token source, see [Token providers](#token-providers).
- `OutboxRelay:Destinations[]`: where an outbox delivers. This build registers transports `Kafka` (cluster, and topic or routes) and `Http` (URL or routes, see [Http](#http)).
- `OutboxRelay:HttpCredentials`: name → secrets for `Http` destinations, see [`HttpCredentials`](#httpcredentials).
- `OutboxRelay:Outboxes[]`: one entry per outbox table.
- `OutboxRelay:StopBudget`: the leader stop budget, see [Graceful stop](delivery.md#graceful-stop).

The relay reads connection strings only from `OutboxRelay:ConnectionStrings`. A root `ConnectionStrings` entry is never used as a fallback.

Example, the design page § Configuration example reduced to one `Kafka` destination and no `DeadLetter`. To dead-letter, add a second entry to `OutboxRelay:Destinations[]` and name it in `OutboxRelay:Outboxes[].DeadLetter.Destination`:

```json
{
  "OutboxRelay": {
    "ConnectionStrings": {
      "MainDb": "Host=orders-db;Port=5432;Database=orders;Username=outbox_relay"
    },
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
        "Name": "OrdersTopic",
        "Transport": "Kafka",
        "Kafka": {
          "Cluster": "Main",
          "Topic": "orders.events"
        }
      }
    ],
    "Outboxes": [
      {
        "Name": "Orders",
        "Destination": "OrdersTopic",
        "Database": {
          "Provider": "PostgreSql",
          "Connection": "MainDb",
          "Table": "outbox"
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
        "Ordering": {
          "Mode": "PerKey",
          "OnPermanentFailure": "Continue"
        }
      }
    ]
  }
}
```

| Setting | Default | Rule |
|---|---|---|
| `OutboxRelay.ConnectionStrings.<name>` | none | Must exist and be non-empty when a `Database.Connection` names it. A root `ConnectionStrings.<name>` does not satisfy it. |
| `OutboxRelay.KafkaClusters.<name>` | none | Must exist when a `Kafka.Cluster` names it. `Producer` entries pass to librdkafka unchecked by the relay, except that a cluster with `Security` refuses the keys `Security` owns ([Kafka security](#kafka-security)). A property librdkafka rejects fails startup, see [Startup validation](#startup-validation). |
| `OutboxRelay.Destinations[].Name` | required | Unique. |
| `OutboxRelay.Destinations[].Transport` | required | A registered transport: `Kafka`, which requires `Pernix.OutboxRelay.Destination.Kafka` registered (`AddKafkaDestination`), or `Http`, which requires `Pernix.OutboxRelay.Destination.Http` registered (`AddHttpDestination`). The image registers both. Any other value is refused. |
| `OutboxRelay.Destinations[].Kafka.Cluster` | required for `Kafka` | Names an `OutboxRelay.KafkaClusters` entry. A `Kafka` destination accepts only `Name`, `Transport` and `Kafka`. Any other block is an unknown setting. |
| `OutboxRelay.Destinations[].Kafka.Topic`, `.Kafka.Routes` | exactly one for `Kafka` | `Topic` is one topic and takes rows with no route. `Routes` maps route → topic and takes rows whose route is a key, see [Routing](delivery.md#routing). Both set or neither set is refused. An empty `Routes` object counts as not set. Every `Routes` value must be non-blank. Two routes may map to the same topic. A main send writes no route header, so consumers of a shared topic cannot tell its routes apart, and on a compacted shared topic same-key rows of different routes replace each other. Route keys are checked as described in [Startup validation](#startup-validation). |
| `OutboxRelay.Outboxes[].Name` | required | Unique. |
| `OutboxRelay.Outboxes[].Destination` | required | Names an `OutboxRelay.Destinations[]` entry. |
| `OutboxRelay.Outboxes[].Database.Provider` | required | `PostgreSql`, which requires `Pernix.OutboxRelay.Outbox.PostgreSql` registered (`AddPostgreSqlOutbox`). The image registers it. `SqlServer` is not registered and is refused. |
| `OutboxRelay.Outboxes[].Database.Connection` | required | Names an `OutboxRelay.ConnectionStrings` entry. |
| `OutboxRelay.Outboxes[].Database.Table` | required | Plain (`outbox`) or schema-qualified (`public.outbox`). |
| `OutboxRelay.Outboxes[].Database.PasswordTokenProvider` | none | Absent or blank = the connection string authenticates as before. Names an [`OutboxRelay.TokenProviders`](#token-providers) entry whose token is the password of every new connection of the outbox. `PostgreSql` only. Rules: [PostgreSQL token password](#postgresql-token-password). |
| `OutboxRelay.Outboxes[].Polling.Interval` | `00:00:01` | Greater than `00:00:00`. Wait before the next read when the last read was short or the worker is at its 10 × `BatchSize` hold limit. |
| `OutboxRelay.Outboxes[].Polling.BatchSize` | `500` | At least `1`, at most `1000`. Rows per read. The worker holds at most 10 × `BatchSize` rows. |
| `OutboxRelay.Outboxes[].Retry.MaxRetryAttempts` | `3` | At least `0`. Retries after a transient message fault. `0` makes the first failure final. |
| `OutboxRelay.Outboxes[].Retry.InitialDelay` | `00:00:10` | Greater than `00:00:00`. First retry delay, first dead-letter retry delay and first pause. |
| `OutboxRelay.Outboxes[].Retry.BackoffMultiplier` | `2.0` | At least `1.0`. Delay growth per retry and per consecutive pause. |
| `OutboxRelay.Outboxes[].Retry.MaxDelay` | `00:05:00` | At least `Retry.InitialDelay`. Longest retry delay or pause, and the delay before a held row is checked again. |
| `OutboxRelay.Outboxes[].DeadLetter.Destination` | none (off) | Absent or empty = dead-lettering off. Names an `OutboxRelay.Destinations[]` entry other than the outbox's own destination. It may have one address or declare `Routes`. With `Routes`, each dead letter goes to the address mapped for its original route. The outbox's destination must then declare `Routes`, and every one of its route keys must be a dead-letter route key. Extra dead-letter keys are allowed. There is no fallback for an unmapped route. See [Startup validation](#startup-validation) and [ADR 0019](adr/0019-per-route-dead-letter-destinations.md). |
| `OutboxRelay.Outboxes[].Ordering.Mode` | required | `None`, `PerKey` or `Strict`. Must be in the provider's supported modes (`PostgreSql`: all three). See [Delivery (`PerKey` and `Strict`)](delivery.md#delivery-perkey-and-strict). |
| `OutboxRelay.Outboxes[].Ordering.OnPermanentFailure` | `Continue` | `Continue` or `Block`. `Block` is refused with `Mode` `None`: `OutboxRelay.Outboxes[<name>].Ordering.OnPermanentFailure: Block is not allowed when Ordering.Mode is None`. See [Block](delivery.md#block). |
| `OutboxRelay.StopBudget` | `00:00:27` | `TimeSpan` (`hh:mm:ss`), at least `00:00:04`, at most `1.00:00:00`. Env var `OutboxRelay__StopBudget`. Bounds the whole leader stop, phase deadlines derive from it, see [Graceful stop](delivery.md#graceful-stop). `HostOptions:ShutdownTimeout` must be at least `StopBudget` + 1 s. Read once at startup. Takes no child keys. |

A `Kafka` destination with `Routes` instead of `Topic`. Rows with route `alerts` go to `risk.alerts`, rows with route `audit` go to `risk.audit`:

```json
{ "Name": "RiskEvents", "Transport": "Kafka",
  "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts", "audit": "risk.audit" } } }
```

A dead-letter destination with `Routes`. Dead letters of route `alerts` go to `risk.alerts.dlq`, of route `audit` to `risk.audit.dlq`:

```json
"Destinations": [
  { "Name": "risk", "Transport": "Kafka",
    "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts", "audit": "risk.audit" } } },
  { "Name": "risk-dlq", "Transport": "Kafka",
    "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts.dlq", "audit": "risk.audit.dlq" } } }
],
"Outboxes": [ { "Name": "risk", "Destination": "risk", "DeadLetter": { "Destination": "risk-dlq" } } ]
```

Outboxes with and without routes cannot share one dead-letter destination. A dead-letter destination with `Routes` is refused for an outbox whose destination has one address. Use two dead-letter destinations: the routed outbox names one with `Routes`, the single-address outbox names a separate single-address one:

```json
"Destinations": [
  { "Name": "risk", "Transport": "Kafka",
    "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts", "audit": "risk.audit" } } },
  { "Name": "risk-dlq", "Transport": "Kafka",
    "Kafka": { "Cluster": "Main", "Routes": { "alerts": "risk.alerts.dlq", "audit": "risk.audit.dlq" } } },
  { "Name": "orders", "Transport": "Kafka", "Kafka": { "Cluster": "Main", "Topic": "orders.events" } },
  { "Name": "orders-dlq", "Transport": "Kafka", "Kafka": { "Cluster": "Main", "Topic": "orders.events.dlq" } }
],
"Outboxes": [
  { "Name": "risk", "Destination": "risk", "DeadLetter": { "Destination": "risk-dlq" } },
  { "Name": "orders", "Destination": "orders", "DeadLetter": { "Destination": "orders-dlq" } }
]
```

Durations use `hh:mm:ss`. Enum values and all names are case-insensitive. Unknown settings, bare-number durations (`"Interval": "5"`) and numeric enum values (`"Mode": "1"`) are refused at startup.

Environment variables override single settings with `__` as separator and the array index as a segment, starting with `OutboxRelay__`:

```sh
OutboxRelay__Outboxes__0__Polling__BatchSize=1000
OutboxRelay__Outboxes__0__DeadLetter__Destination=   # empty: dead-lettering off
OutboxRelay__ConnectionStrings__MainDb=<from secret>
```

The command line uses the same paths with `:`, for example `--OutboxRelay:Outboxes:0:Polling:BatchSize=1000`.

At least one outbox is required. With no `OutboxRelay:Outboxes` entry, startup fails with `OutboxRelay.Outboxes: at least one outbox is required`. The rule is the same in the image and in a host that embeds the relay.

## Refused in this build

The relay refuses to start on a configuration that names a feature this build lacks, so no setting reads as active when it is not. Each refusal is a configuration failure, collected with every other configuration failure into the one `StartupFailed` entry, exit `1`.

| Configuration | Message |
|---|---|
| `OutboxRelay.Destinations[].Transport` that names no registered transport | `OutboxRelay.Destinations[<name>].Transport: transport '<value>' is not registered` |

A `DeadLetter.Destination` that names no `OutboxRelay.Destinations[]` entry fails with `OutboxRelay.Outboxes[<name>].DeadLetter.Destination: destination '<value>' is not defined in Destinations`, and one that names the outbox's own destination with `OutboxRelay.Outboxes[<name>].DeadLetter.Destination: names the outbox's own destination '<destination>'`. A missing `Transport` is reported as `OutboxRelay.Destinations[<name>].Transport: required`. A destination without `Name` is named by its index (`OutboxRelay.Destinations[0]`).

## Startup validation

Before Kestrel listens and before any worker starts, the relay checks the configuration against the rules above, then checks every outbox table in its database, then checks every configured destination, then checks the bounds and routes each outbox's destinations declare, including whether a dead-letter destination with `Routes` covers the outbox's destination. Any failure logs one `StartupFailed` entry and exits `1`. The entry lists the failures of the first stage that failed: every configuration failure, or every table and database failure, or every destination failure, or every bounds and routes failure, so a fix can surface the next group on the following start. The generic host also logs its own start-failure entry for the same exception. Expect `CrashLoopBackOff`.

Every failure of a relay setting starts with `OutboxRelay.`, the section it came from. A `HostOptions.ShutdownTimeout` failure is not a relay setting and has no prefix. A missing connection string reads `OutboxRelay.Outboxes[<outbox>].Database.Connection: connection string '<name>' is not defined or empty in OutboxRelay.ConnectionStrings`.

Stop budget failures:

- `OutboxRelay.StopBudget: must be a duration in hh:mm:ss form` for a value that is not a `TimeSpan` in `hh:mm:ss` form, such as `8` or `8s`. The value is not echoed.
- `OutboxRelay.StopBudget: must be at least 00:00:04` for a value below the minimum, zero or negative.
- `OutboxRelay.StopBudget: must be at most 1.00:00:00` for a value above the maximum.
- `HostOptions.ShutdownTimeout: must be at least <StopBudget + 1 s> to cover the <StopBudget> s stop budget`, for example `HostOptions.ShutdownTimeout: must be at least 00:00:09 to cover the 8 s stop budget`. With the default budget the text is `HostOptions.ShutdownTimeout: must be at least 00:00:28 to cover the 27 s stop budget`. Not reported when `StopBudget` itself fails.

Configuration failures of a `Kafka` destination's `Topic` and `Routes`:

- `OutboxRelay.Destinations[<name>].Kafka: Topic and Routes are both set; set exactly one`
- `OutboxRelay.Destinations[<name>].Kafka: Topic or Routes is required when Transport is Kafka`
- `OutboxRelay.Destinations[<name>].Kafka.Routes.<route>: topic is required`

Database checks per outbox:

- The outbox database is reachable. An unreachable database (connect failure or timeout) is a startup failure, not a retry. With `Database.PasswordTokenProvider` set, a token fetch that fails or takes longer than 4 s at start is an unreachable database too, so it is a startup failure and the platform restarts the container. After start, token failures recover without a restart ([PostgreSQL token password](#postgresql-token-password)). A server error, such as a rejected password or a table name PostgreSQL refuses, is reported as `table '<table>' could not be validated (<SqlState>)`.
- The database is a primary. A read-only standby is refused.
- The table exists, resolved to the schema-qualified name PostgreSQL resolves for the connection's role.
- The table has columns `id`, `tx_id`, `message_key`, `payload`, `headers`, `route`, `created_at`, `retry_count`, `next_attempt_at`, `last_error`. Each missing column is named.
- Each of those columns has its V001 type and nullability, exactly as [`V001__create_outbox.sql`](../sql/postgresql/V001__create_outbox.sql) declares them. `character varying` for `text`, `json` for `jsonb`, `timestamp` for `timestamptz`, a type modifier such as `timestamptz(3)`, a domain, a nullable column that V001 declares `NOT NULL` and a `NOT NULL` `message_key`, `route` or `last_error` are all refused. Every mismatched column is named in V001 order: `table '<table>' columns differ from V001: tx_id xid8 NULL (expected xid8 NOT NULL)`.
- The connection's role has `SELECT`, `UPDATE` and `DELETE` on the table. Each missing privilege is named: `table '<table>' role lacks privileges: UPDATE`.
- No two outboxes resolve to the same table on the same database (for example `outbox` and `public.outbox`, one table through two connection names, or a connection string with and without `Database`). The database is identified by the server's own address, port and database name.
- No two outbox tables on one database share an advisory lock key. A collision names both outboxes.

Destination checks, per `OutboxRelay.Destinations[]` entry, in parallel, reported in configuration order. A `Kafka` destination runs these:

- The topic's configuration is described through the cluster (`max.message.bytes`, `cleanup.policy`, cached for the process per destination and topic). A `Routes` destination describes every distinct mapped topic in one request. Failures: `OutboxRelay.Destinations[<name>]: topic '<topic>' does not exist`, `... cannot be described (<ErrorCode>)`, `... describe timed out` (15 s). When several mapped topics fail, one message names every failing topic, joined with `; `.
- A destination named in any `OutboxRelay.Outboxes[].DeadLetter.Destination` must not be compacted, on every mapped topic for a `Routes` destination: `OutboxRelay.Destinations[<name>]: topic '<topic>' is compacted and cannot hold dead letters of outbox '<outbox>'`. When several mapped topics are compacted, one message names each, joined with `; `.
- One producer is built and disposed from the merged configuration, so a property librdkafka rejects fails here: `OutboxRelay.Destinations[<name>]: invalid producer configuration for cluster '<cluster>'`. The property value is not quoted. No message is sent.

Destination bounds and routes, per outbox, for its destination and its `DeadLetter.Destination`. The relay creates each destination as a leader does for that outbox's `Ordering.Mode`, reads the send bound and the routes it declares, and disposes it. Nothing is sent and no connection is opened. A `null` send bound means unbounded and is accepted. Kafka declares a send bound of 30 s on `None` and none on `PerKey` and `Strict`. Http declares its `SendTimeout` in every mode. This stage refuses only a transport that declares an unusable value:

- `OutboxRelay.Outboxes[<outbox>]: destination '<destination>' declares SendBound <bound>; must be greater than zero`

Routes (`null` = one address, see [Routing](delivery.md#routing)). A `Kafka` destination declares the keys of its `Routes`, or `null` when it has `Topic`. An `Http` destination declares the keys of its `Routes`, or `null` when it has `Url`. This stage refuses:

- `OutboxRelay.Outboxes[<outbox>]: destination '<destination>' declares an empty Routes set; Routes is null (one address) or names at least one route`
- `OutboxRelay.Outboxes[<outbox>]: destination '<destination>' declares route key '<key>'; must match ^[a-z0-9][a-z0-9._-]{0,62}$` (`route key (null)` for a null key)

These rules apply to a dead-letter destination's `Routes` too. For a dead-letter destination with `Routes`, this stage also refuses, one message per outbox:

- `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' has no dead-letter route for '<k1>', '<k2>' of destination '<main>'`, naming every route key of the outbox's destination that the dead-letter `Routes` lacks, in ordinal order.
- `OutboxRelay.Outboxes[<outbox>].DeadLetter.Destination: destination '<dl>' declares Routes but destination '<main>' has one address; name a separate single-address dead-letter destination`

A dead-letter destination shared by several outboxes is checked against each. A dead-letter destination with one address is accepted for any destination.

Messages name setting paths, outbox, destination, connection and cluster names, and the configured table. They never contain connection string values, `Producer` values or secrets.

## PostgreSQL prerequisites

- **Direct connection only.** No RDS Proxy, no PgBouncer transaction pooling. Leadership uses session advisory locks, which do not survive them. See [ADR 0003](adr/0003-leadership-by-postgresql-session-advisory-lock.md). The leader's 1 s check proves its own backend still holds the lock, so a lock stranded on a pooled backend reads as lost.
- **Primary only.** Sessions need a read-write primary. A standby is refused at startup, and a session that lands on one is treated as an unreachable database. With a host list (`Host=a,b`) the relay forces `Target Session Attributes=read-write` and `Load Balance Hosts=false`.
- **Lock key collisions.** The lock key is `hashtext()` of the schema-qualified table name, a 32-bit hash. Two outbox tables in one database whose keys collide are refused at startup. Rename one table.
- **DDL.** [`sql/postgresql/V001__create_outbox.sql`](../sql/postgresql/V001__create_outbox.sql) creates the outbox table, its indexes and vacuum thresholds. The domain applies it with its own migration tool. The relay never runs DDL. Index and constraint names are unique per schema, so a copy for a second outbox table in the same schema renames them together with the table.
- **Grants** (design page § Deployment): `SELECT, UPDATE, DELETE` on outbox tables, and `pg_monitor` (or `pg_read_all_stats`) for `outbox.gate_lag`. This version reads the catalog (`pg_class`, `pg_namespace`, `pg_attribute`, `pg_type`, `pg_constraint`, `pg_locks`) and statistics (`pg_stat_get_live_tuples`, `pg_partition_tree`, `pg_stat_activity`, `pg_prepared_xacts`), takes advisory locks, and runs `SELECT`, `UPDATE` and `DELETE` on outbox tables. `UPDATE` writes only `retry_count`, `next_attempt_at` and `last_error`. This release requires the `UPDATE` grant, which earlier releases did not use. A role without it is refused at startup. A role without `pg_monitor` is not refused: the relay logs `GateLagUnavailable` (event 132, Warning) once per outbox and reports no `outbox.gate_lag`. The other gauges and delivery are unaffected.
- **Domain settings.** Set `idle_in_transaction_session_timeout` for application roles, because a forgotten transaction stalls every `PerKey` and `Strict` outbox on the cluster (see [Gate](delivery.md#gate)). The relay does not set it.
- **Session settings.** The relay forces 5 s connect and command timeouts and TCP keepalives on every outbox connection (session, validation and stats). It forces `Pooling=false` on session and validation connections, and runs `SET tcp_keepalives_idle = 5`, `tcp_keepalives_interval = 2`, `tcp_keepalives_count = 3`, `tcp_user_timeout = 11000` on each session. The configured connection string cannot disable them. `ApplicationName` defaults to `outbox-relay`. The stats connection is pooled, at most 1 per outbox, with `ApplicationName=outbox-relay-stats:<outbox>`, and closed after 60 s idle, so a former leader's stats connection closes within about 70 s of losing the lock. It runs no `SET`: it takes `tcp_keepalives_idle` 5, `tcp_keepalives_interval` 2 and `tcp_keepalives_count` 3 as startup `Options`, appended to any configured `Options`.

### PostgreSQL token password

`OutboxRelay.Outboxes[].Database.PasswordTokenProvider` names an [`OutboxRelay.TokenProviders`](#token-providers) entry. Every new physical connection of the outbox (session, validation and stats) sends that provider's current token as its password. A stats connection reused from its pool fetches nothing. Use it for Cloud SQL IAM database authentication with the [`GoogleCloudSql`](#googlecloudsql) kind. The connection string then carries no secret:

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

- **Token reads.** Each open reads the provider's cache, which is shared by every outbox and Kafka cluster that names the entry. A fresh cached token is returned without I/O. The cache refreshes before expiry, so a reconnect gets a valid token and a rotated value reaches the next open.
- **Leader session.** The session is not closed when its login token expires, because Cloud SQL checks the token at login only. A lost session reopens with the current token.
- **Username.** `Username` in the connection string wins. Unset: the token's principal is the user name (`GoogleCloudSql` reports the Cloud SQL IAM database user). It is taken on the first open and kept for the process. With neither, the open fails with `token provider '<name>' reported no principal; set Username in the connection string`.
- **No password.** The connection string must not set `Password` or `Passfile`.

**TLS floor.** A token is a bearer secret, so it goes only to a verified server or a local host. When any host in `Host` is not local:

- `SSL Mode` must be `VerifyCA` or `VerifyFull`. `VerifyFull` checks the chain and the host name, `VerifyCA` the chain only.
- `Trust Server Certificate=true` is refused.

`Root Certificate` is a PEM file of the CA certificates that sign the server certificate. Unset: the system CA store. When set with a token, it must exist and be readable at start, for local hosts too.

A host is local when it is:

- a Unix-domain socket directory: the value starts with `/` (Npgsql connects to `<dir>/.s.PGSQL.<port>`), for example `/cloudsql/<project>:<region>:<instance>`;
- a loopback host: `localhost` (any case), an IPv4 literal in `127.0.0.0/8`, or `::1` (bracketed or not), with or without a port.

Detection uses the configured text only, no DNS. Every other value, including `::ffff:127.0.0.1`, is remote. A host list with one remote entry is remote. Local hosts are exempt because the token stays inside the host or pod network namespace and the proxy owns TLS to the database. Without `PasswordTokenProvider` the TLS keywords behave as before and none of these rules apply.

**Cloud SQL TLS.** Cloud SQL server certificates do not chain to a public root.

- Direct private IP with the per-instance CA: set `SSL Mode=VerifyCA` and the instance server CA as `Root Certificate`. The server certificate name does not match an IP, so `VerifyFull` fails.
- CAS-based server CA, connecting through the instance DNS name: `VerifyFull` works.
- Cloud SQL Auth Proxy or Cloud Run Cloud SQL connection (`Host=127.0.0.1` or `Host=/cloudsql/...`): local host, no `SSL Mode` requirement.

Configuration-stage failures, each under `OutboxRelay.Outboxes[<outbox>].Database`:

- `.PasswordTokenProvider: token provider '<name>' is not defined in TokenProviders`
- `.PasswordTokenProvider: provider '<provider>' does not support PasswordTokenProvider` (every provider other than `PostgreSql`)
- `.Connection: connection string sets Password; remove it when PasswordTokenProvider is set` (or `sets Passfile`)
- `.Connection: SSL Mode must be VerifyCA or VerifyFull when PasswordTokenProvider is set and Host is not local`
- `.Connection: Trust Server Certificate is not allowed when PasswordTokenProvider is set and Host is not local`
- `.Connection: Root Certificate file does not exist or cannot be read`

**Token failures.** A token fetch that fails, or takes longer than 4 s, fails the open within the 5 s open deadline. The fetch keeps running in the cache, so the next open can use it. The failure is classified like a connect failure:

| Where | Text |
|---|---|
| Runtime open | `Outboxes[<outbox>]: database unreachable (token provider '<name>' failed (<failure>))`, event 104, `/readyz` not ready, no leadership. The worker retries and recovers without a restart (event 105). |
| Stats read | The stats are unavailable with the same reason (event 130). |
| Startup | `OutboxRelay.Outboxes[<outbox>]: database unreachable (token provider '<name>' failed (<failure>))` in `StartupFailed`. The process exits and the platform restarts it. |

`<failure>` is the exception type with its socket error or HTTP status, for example `HttpRequestException: ConnectionError`, or `TimeoutException` for a slow fetch. A server that rejects the token (`28P01`, `28000`) is unreachable at runtime and `table '<table>' could not be validated (<SqlState>)` at start. A failed TLS verification is unreachable at runtime and a startup failure at start, with the exception type only. No text contains the token, the connection string or the exception message. A failing token provider does not affect a leader session that is already open, and no row is deleted, dead-lettered or skipped because of it.

## Kafka

- **Security.** `Security` on a cluster sets the protocol, SASL mechanism and TLS trust: `Plaintext`, `Ssl`, `SaslPlaintext` or `SaslSsl`, with `Plain`, `ScramSha256`, `ScramSha512` or `OAuthBearer`. See [Kafka security](#kafka-security). Without `Security` the relay sets no security key and does not check `security.protocol`. MSK IAM, Kerberos and mTLS through `Security` are not supported.
- **Client.** The send path uses `Nanov.Kafka` (raw producer), the admin client (topic describe) uses stock `Confluent.Kafka`. Both run over one bundled librdkafka 2.16.0. The version is logged at every start as `KafkaClientLoaded` (event 200).
- **One producer per outbox and destination.** No producer is shared between outboxes. It is built on the first send of a leadership term. On lock loss it is disposed without flushing, so messages still queued in the client are discarded and cannot land after the next leader's messages. On a `Routes` destination the one producer serves every mapped topic: each record goes to the topic mapped for its route.

Producer configuration, in merge order, last wins:

1. Every `OutboxRelay.KafkaClusters.<name>.Producer` entry, unchanged, except that a librdkafka alias of a forced property or of `bootstrap.servers` is renamed to the canonical key.
2. `bootstrap.servers` = `OutboxRelay.KafkaClusters.<name>.BootstrapServers`.
3. The cluster's `Security` keys ([Kafka security](#kafka-security)), when `Security` is set.
4. Forced per `Ordering.Mode` of the outbox. The dead-letter producer gets the same set as the outbox's own producer.

| Property | Alias rewritten to it | `None` | `PerKey` | `Strict` | Why |
|---|---|---|---|---|---|
| `enable.idempotence` | | `true` | `true` | `true` | No duplicates or reordering from client retries within one producer session. |
| `acks` | `request.required.acks` | `all` | `all` | `all` | Confirmed means written to all in-sync replicas. |
| `partitioner` | | `murmur2_random` | `murmur2_random` | `murmur2_random` | Same partition per key as Java producers. |
| `linger.ms` | `queue.buffering.max.ms` | `5` | `5` | `0` | Small batching delay. `Strict` sends one message at a time, so it waits for nothing. |
| `message.timeout.ms` | `delivery.timeout.ms` | `30000` | `0` (infinite) | `0` (infinite) | `None`: every send reports within 30 s. `PerKey`, `Strict`: a send waits out a broker outage instead of timing out and landing later, out of order. |
| `dotnet.producer.delivery.report.fields` | | `status` | `status` | `status` | No effect on the `Nanov.Kafka` raw send path. Its report is a view over the native message, and the relay reads only error, status and opaque. Kept in the forced set. |
| `dotnet.producer.enable.delivery.reports` | | `true` | `true` | `true` | The delivery report is the only delivery signal. Without it sends never complete. |

A `Producer` entry for `bootstrap.servers` or any forced property, or for one of the four aliases the relay rewrites (`metadata.broker.list` to `bootstrap.servers`, `request.required.acks` to `acks`, `queue.buffering.max.ms` to `linger.ms`, `delivery.timeout.ms` to `message.timeout.ms`), is overridden without a warning. For example `delivery.timeout.ms: 120000` still times `None` sends out at 30 s. The admin client that describes topics gets the `Producer` entries except `dotnet.producer.*` keys, with the four aliases rewritten, plus `bootstrap.servers` and the `Security` keys. The relay does not apply its forced values to the admin client. Dead-letter producers get the same `Security` keys as the outbox's own producer.

Pre-send checks:

Both checks use the configuration of the record's own topic: the `Topic`, or on a `Routes` destination the topic mapped for the record's route.

- **Size.** The relay computes an upper bound of the encoded record (key, value, header names and values, record and batch overhead) and refuses the record when it exceeds the smaller of the topic's `max.message.bytes` and the producer's `message.max.bytes` (default `1000000`). The check ignores compression, so with `compression.type` set a record that would fit compressed is still refused.
- **Compacted topics.** A null key is refused when `cleanup.policy` contains `compact`.

Kafka client errors and librdkafka log lines go to the relay log (`KafkaClientLog`, event 201, `KafkaClientError`, event 202). A failed OAUTHBEARER token refresh logs `KafkaTokenRefreshFailed` (event 205). The relay never logs producer configuration, keys, payloads, header values, `Password` values, tokens or `CaFile` contents. librdkafka debug lines are logged at `Debug`, and the default `Logging:LogLevel:Default` is `Information`, so a domain that sets the `debug` producer property sees that output only after it also sets `Logging:LogLevel:Pernix.OutboxRelay.Destination.Kafka` to `Debug`. The relay does not redact that output. That holds for SASL too: `debug` contexts such as `security` or `all` can print SASL and TLS handshake details. That choice and its output are the domain's.

| Event | Name | Level | When |
|---|---|---|---|
| 200 | `KafkaClientLoaded` | Information | Every start, with the librdkafka version. |
| 201 | `KafkaClientLog` | per librdkafka level | A librdkafka log line. |
| 202 | `KafkaClientError` | Warning | A librdkafka client error, including authentication and TLS handshake failures, with librdkafka's reason. |
| 203 | `KafkaProducerFatal` | Error | A producer failed fatally. It is rebuilt before the next send. |
| 204 | `KafkaProducerRebuilt` | Information | The producer was rebuilt after a fatal error. |
| 205 | `KafkaTokenRefreshFailed` | Warning | An OAUTHBEARER token fetch failed: cluster, token provider, exception type and socket error or HTTP status. Never the exception message or a token. |

### Kafka security

`OutboxRelay.KafkaClusters.<name>.Security` sets how the relay's producers and admin client authenticate to the cluster. Every key is checked at startup in the configuration stage, for every cluster, used or not.

| Setting | Default | Rule |
|---|---|---|
| `Security.Protocol` | required when `Security` is set | `Plaintext`, `Ssl`, `SaslPlaintext` or `SaslSsl`. |
| `Security.Sasl.Mechanism` | none | Required with `SaslPlaintext` and `SaslSsl`. `Plain`, `ScramSha256`, `ScramSha512` or `OAuthBearer`. `Sasl` is refused with `Plaintext` and `Ssl`. |
| `Security.Sasl.TokenProvider` | none | Required with `OAuthBearer`, refused with any other mechanism. Names an [`OutboxRelay.TokenProviders`](#token-providers) entry. |
| `Security.Sasl.Credential` | none | Required with `Plain`, `ScramSha256` and `ScramSha512`, refused with `OAuthBearer`. Names an [`OutboxRelay.KafkaCredentials`](#kafkacredentials) entry that has `Username` and `Password`. |
| `Security.Tls.CaFile` | none | PEM file of the CA certificates that sign the broker certificate. Must exist and be readable at startup. Unset: the system CA store. `Tls` is refused with `Plaintext` and `SaslPlaintext`. |

Mapping to librdkafka keys, applied to every producer (dead-letter producers included) and to the admin client:

| Config | librdkafka keys |
|---|---|
| `Protocol` | `security.protocol` = `plaintext`, `ssl`, `sasl_plaintext` or `sasl_ssl` |
| `Mechanism` | `sasl.mechanism` = `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER` |
| `Plain` or `Scram*` with `Credential` | `sasl.username`, `sasl.password` from `KafkaCredentials` |
| `OAuthBearer` | `sasl.oauthbearer.method=default`, `enable.sasl.oauthbearer.unsecure.jwt=false`, plus the relay's token refresh handler |
| `Ssl`, `SaslSsl` | `enable.ssl.certificate.verification=true`, `ssl.endpoint.identification.algorithm=https` |
| `Ssl`, `SaslSsl`, `CaFile` unset | `ssl.ca.location=probe` (librdkafka searches the standard system CA paths) |
| `Ssl`, `SaslSsl`, `CaFile` set | `ssl.ca.location=<CaFile>` |
| `Security` absent | nothing |

No setting turns certificate or hostname verification off. The image ships the system CA bundle at `/etc/ssl/certs/ca-certificates.crt`, and its build fails without it.

**Owned keys.** With `Security` set, a `Producer` entry for one of these keys fails startup with `OutboxRelay.KafkaClusters[<name>].Producer.<key>: set by Security; remove it`. The value is not echoed. Without `Security` they pass through as before.

`security.protocol`, `sasl.mechanism`, `sasl.mechanisms`, `sasl.username`, `sasl.password`, every `sasl.oauthbearer.*` key (including `sasl.oauthbearer.config`, `.method`, `.client.id`, `.client.secret`, `.scope`, `.token.endpoint.url` and `.extensions`), `enable.sasl.oauthbearer.unsecure.jwt`, `ssl.ca.location`, `ssl.ca.pem`, `ssl.ca.certificate.stores`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`.

Not owned, so they still pass through: `ssl.certificate.*`, `ssl.key.*`, `ssl.keystore.*`, `ssl.cipher.suites`, `ssl.curves.list`, `sasl.kerberos.*` and every other key.

**Startup failures**, each under `OutboxRelay.KafkaClusters[<name>].Security`:

- `.Protocol: required`
- `.Sasl.Mechanism: required when Protocol is <protocol>`
- `.Sasl: not allowed when Protocol is <protocol>`
- `.Tls: not allowed when Protocol is <protocol>`
- `.Tls.CaFile: file does not exist or cannot be read`
- `.Sasl.TokenProvider: required when Mechanism is OAuthBearer`
- `.Sasl.TokenProvider: token provider '<name>' is not defined in TokenProviders`
- `.Sasl.TokenProvider: only allowed when Mechanism is OAuthBearer`
- `.Sasl.Credential: required when Mechanism is <mechanism>`
- `.Sasl.Credential: credential '<name>' is not defined in KafkaCredentials`
- `.Sasl.Credential: credential '<name>' has no Username` or `has no Password`
- `.Sasl.Credential: not allowed when Mechanism is OAuthBearer`

Names of token providers and credentials are echoed. `Password` values, `Producer` values and `CaFile` contents never are. A CA file librdkafka cannot parse fails the destination stage as `invalid producer configuration for cluster '<cluster>'`.

**OAUTHBEARER refresh.** librdkafka asks for a token when a client starts and again before the current one expires. The relay answers from the named token provider's cache. A cached, fresh token is handed over at once on librdkafka's thread. Otherwise the fetch runs on the thread pool and librdkafka's thread never waits for it. One cache per `TokenProviders` name serves every cluster, producer, dead-letter producer and admin client that names it. The cache refreshes a token when less than 5 minutes, or half its lifetime if shorter, remain. The token's principal comes from the provider, or is the provider's name when it reports none.

**Refresh failure.** The relay reports the failure to librdkafka and logs `KafkaTokenRefreshFailed` (event 205) with the cluster, the token provider and the exception type with its socket error or HTTP status, for example `HttpRequestException: ConnectionRefused`. librdkafka retries the refresh. A failure is not cached: the next refresh fetches again. While the client has no valid token:

- At startup the topic describe fails with `describe timed out`, and event 205 above it names the cause.
- At run time sends wait in the client as during a broker outage. `None` sends time out at 30 s and the outbox pauses. `PerKey` and `Strict` sends wait. No row is lost.
- The next successful refresh lets librdkafka reconnect. No producer rebuild and no restart.

A broker that rejects a valid-looking token (wrong format, missing role) shows as `KafkaClientError` (event 202) with librdkafka's authentication reason, not as 205.

GCP Managed Kafka, port `9092`, SASL over TLS with OAUTHBEARER and the `GoogleManagedKafka` token provider ([Token providers](#token-providers)). Cloud Run deployment: [runbook, Cloud Run + GCP Managed Kafka](runbook.md#2e-cloud-run--gcp-managed-kafka).

```json
{
  "OutboxRelay": {
    "TokenProviders": {
      "Gcp": { "Kind": "GoogleManagedKafka" }
    },
    "KafkaClusters": {
      "Main": {
        "BootstrapServers": "bootstrap.<cluster-id>.<region>.managedkafka.<project>.cloud.goog:9092",
        "Security": {
          "Protocol": "SaslSsl",
          "Sasl": { "Mechanism": "OAuthBearer", "TokenProvider": "Gcp" }
        }
      }
    }
  }
}
```

SCRAM with a private CA:

```json
{
  "OutboxRelay": {
    "KafkaCredentials": {
      "Aiven": { "Username": "relay", "Password": "<from secret>" }
    },
    "KafkaClusters": {
      "Other": {
        "BootstrapServers": "kafka.example:9093",
        "Security": {
          "Protocol": "SaslSsl",
          "Sasl": { "Mechanism": "ScramSha512", "Credential": "Aiven" },
          "Tls": { "CaFile": "/etc/relay/kafka-ca.pem" }
        }
      }
    }
  }
}
```

### `KafkaCredentials`

`OutboxRelay:KafkaCredentials:<name>` holds SASL secrets apart from clusters, for `Plain`, `ScramSha256` and `ScramSha512`. Fields: `Username`, `Password`. Unknown fields are refused. Names are case-insensitive. Startup failures name the path, never a value. Set the password from a secret store or environment variable, never in a committed file:

```sh
OutboxRelay__KafkaCredentials__Aiven__Username=relay
OutboxRelay__KafkaCredentials__Aiven__Password=<from secret>
```

## Token providers

`OutboxRelay:TokenProviders:<name>` defines a bearer token source. Kafka `Security.Sasl.TokenProvider`, `Outboxes[].Database.PasswordTokenProvider` ([PostgreSQL token password](#postgresql-token-password)) and `Telemetry.Otlp.AuthorizationTokenProvider` ([OTLP export authorization](#otlp-export-authorization)) name one. The section belongs to Core, so a Kafka cluster and an outbox can name the same entry. Each entry has `Kind` and one block named exactly like the `Kind` value with that kind's settings:

```json
{
  "OutboxRelay": {
    "TokenProviders": {
      "Gcp": {
        "Kind": "GoogleManagedKafka",
        "GoogleManagedKafka": { "Principal": "outbox-relay@<project>.iam.gserviceaccount.com" }
      }
    }
  }
}
```

| Setting | Default | Rule |
|---|---|---|
| `TokenProviders.<name>.Kind` | required | A registered kind. The image registers `GoogleManagedKafka`, `GoogleCloudSql` and `GoogleCloudTelemetry`. |
| `TokenProviders.<name>.<Kind>` | none | The kind's settings. Optional when the kind needs none. The block name and `Kind` are case-insensitive. Any other key in the entry is refused. |

Startup failures, configuration stage:

- `OutboxRelay.TokenProviders[<name>].Kind: required`
- `OutboxRelay.TokenProviders[<name>].Kind: token provider kind '<kind>' is not registered`
- `OutboxRelay.TokenProviders[<name>]: unknown setting '<key>'`
- the kind's own failures under `OutboxRelay.TokenProviders[<name>].<Kind>`.

An entry no cluster, outbox or telemetry reference names is validated but never created, so it fetches nothing. Each named entry has one cache per process, shared by every client that names it. No token is fetched in the configuration stage. The first fetch happens when a consumer first asks for a token: the database check for an outbox, the topic describe in the destination stage for a Kafka cluster, the first export request for OTLP export authorization.

### `GoogleManagedKafka`

Package `Pernix.OutboxRelay.Credentials.Google`, registered with `AddGoogleCredentials()`. The image registers it. It takes an access token from Google Application Default Credentials (ADC) and wraps it in the OAUTHBEARER token format GCP Managed Service for Apache Kafka expects. On Cloud Run, GKE and Compute Engine ADC is the attached service account, read from the metadata server. Elsewhere it is `GOOGLE_APPLICATION_CREDENTIALS` or the gcloud user login.

| Setting | Default | Rule |
|---|---|---|
| `GoogleManagedKafka.Principal` | the ADC account email | Non-empty when set. The Kafka principal (`sub`) in the token. Set it when ADC cannot report an email: gcloud user login and external account (workload identity federation) credentials. |
| `GoogleManagedKafka.Scopes` | `["https://www.googleapis.com/auth/cloud-platform"]` | Each entry an absolute `https` URI. |

Failures: `...GoogleManagedKafka.Principal: must not be empty`, `...GoogleManagedKafka.Scopes[<i>]: must be an absolute https URI`, and `unknown setting` for any other key.

**IAM.** The identity needs `roles/managedkafka.client` on the project or the cluster. Without it the broker rejects the token (event 202).

The token's expiry is the access token's expiry. A credential that reports no expiry gets 5 minutes (event 401, Debug), so the relay refreshes often but safely. With no ADC, or no principal for the credential and no `Principal` setting, each refresh fails with event 205 naming `InvalidOperationException`.

| Event | Name | Level | When |
|---|---|---|---|
| 400 | `GoogleTokenProviderReady` | Information | Once per `GoogleManagedKafka` or `GoogleCloudTelemetry` token provider, on its first successful fetch: credential type and principal (an email, not a secret). Shows which identity the relay actually uses. |
| 401 | `GoogleTokenExpiryUnknown` | Debug | The credential reports no access token expiry and the token is not a JWT with `exp`. The 30 second fallback applies. |
| 402 | `GoogleCloudSqlTokenProviderReady` | Information | Once per `GoogleCloudSql` token provider, on its first successful fetch, in place of 400: credential type, IAM email and Cloud SQL database user name. Never the token. |

Access tokens, the wrapped token and Google error responses are never logged.

### `GoogleCloudSql`

Package `Pernix.OutboxRelay.Credentials.Google`, registered with `AddGoogleCredentials()`. The image registers it. It takes an OAuth2 access token from Google ADC for Cloud SQL IAM database authentication, used through `Outboxes[].Database.PasswordTokenProvider` ([PostgreSQL token password](#postgresql-token-password)). ADC is found as for [`GoogleManagedKafka`](#googlemanagedkafka). A service account key file gets an access token from Google's token endpoint, never a self-signed JWT, because Cloud SQL refuses those.

| Setting | Default | Rule |
|---|---|---|
| `GoogleCloudSql.Principal` | the ADC account email | Non-empty when set. An IAM email. Set it when ADC cannot report an email: gcloud user login and external account (workload identity federation) credentials. |
| `GoogleCloudSql.Scopes` | `["https://www.googleapis.com/auth/sqlservice.login"]` | Each entry an absolute `https` URI. |

Failures: `...GoogleCloudSql.Principal: must not be empty`, `...GoogleCloudSql.Scopes[<i>]: must be an absolute https URI`, and `unknown setting` for any other key.

**Database user name.** The token's principal is the Cloud SQL IAM database user: the email with a trailing `.gserviceaccount.com` removed (any case), other emails unchanged. `outbox-relay@<project>.iam.gserviceaccount.com` becomes `outbox-relay@<project>.iam`, `dev@example.com` stays `dev@example.com`. The same rule applies to `Principal`. It becomes the connection's `Username` unless the connection string sets one. With no email and no `Principal`, the token has no principal, so the connection string needs `Username`.

**IAM.** The instance needs the flag `cloudsql.iam_authentication=on` and an IAM database user for the identity. The identity needs `roles/cloudsql.instanceUser`, plus `roles/cloudsql.client` for the Cloud SQL Auth Proxy or the Cloud Run Cloud SQL connection. Without them the server rejects the token (`28P01` or `28000`). Cloud Run deployment: [runbook, Cloud Run + Cloud SQL](runbook.md#2f-cloud-run--cloud-sql-iam-database-authentication).

The token's expiry is the access token's expiry, with the same fallback and event 401 as `GoogleManagedKafka`. With no ADC each fetch fails with `InvalidOperationException`.

### `GoogleCloudTelemetry`

Package `Pernix.OutboxRelay.Credentials.Google`, registered with `AddGoogleCredentials()`. The image registers it. It takes an OAuth2 access token from Google ADC for the Google Cloud Telemetry API (`https://telemetry.googleapis.com`), used through `Telemetry.Otlp.AuthorizationTokenProvider` ([OTLP export authorization](#otlp-export-authorization)). ADC is found as for [`GoogleManagedKafka`](#googlemanagedkafka). The token is always an OAuth access token from the metadata server or Google's token endpoint. A service account key file never yields a self-signed JWT.

| Setting | Default | Rule |
|---|---|---|
| `GoogleCloudTelemetry.Scopes` | `["https://www.googleapis.com/auth/trace.append", "https://www.googleapis.com/auth/monitoring.write"]` | Each entry an absolute `https` URI. An empty list uses the default. The default covers traces and metrics with least privilege. Set `["https://www.googleapis.com/auth/cloud-platform"]` to widen it. |

Failures: `...GoogleCloudTelemetry.Scopes[<i>]: must be an absolute https URI`, and `unknown setting` for any other key. The kind has no `Principal`: the token's principal is the ADC account email, or none.

**IAM.** The identity needs `roles/telemetry.tracesWriter` for traces and `roles/monitoring.metricWriter` for metrics. The project needs the Telemetry, Cloud Trace and Cloud Monitoring APIs enabled. Without them the endpoint rejects the export (403). Cloud Run deployment: [runbook, Cloud Run + Google Cloud Observability](runbook.md#2g-cloud-run--google-cloud-observability).

The first successful fetch logs event 400 with the credential type and account email. The token's expiry is the access token's expiry, with the same fallback and event 401 as `GoogleManagedKafka`.

## OTLP export authorization

`OutboxRelay:Telemetry:Otlp:AuthorizationTokenProvider` names a [token provider](#token-providers). Its token becomes the `Authorization: Bearer <token>` header of every OTLP trace and metric export request. Use it for an endpoint that takes short-lived tokens, such as Google Cloud Observability with [`GoogleCloudTelemetry`](#googlecloudtelemetry).

```json
{
  "OutboxRelay": {
    "Telemetry": { "Otlp": { "AuthorizationTokenProvider": "telemetry" } },
    "TokenProviders": { "telemetry": { "Kind": "GoogleCloudTelemetry" } }
  }
}
```

As env vars: `OutboxRelay__Telemetry__Otlp__AuthorizationTokenProvider=telemetry` and `OutboxRelay__TokenProviders__telemetry__Kind=GoogleCloudTelemetry`.

| Setting | Default | Rule |
|---|---|---|
| `Telemetry.Otlp.AuthorizationTokenProvider` | none | An entry in `TokenProviders` (case-insensitive). Non-empty when set. |

The image owns this setting. A host that embeds `Pernix.OutboxRelay.Hosting` owns its OpenTelemetry pipeline, see [Embedding, telemetry](embedding.md#4-add-relay-telemetry-opt-in).

**Absent.** Without the setting, export is unchanged: the same exporters, configured only by `OTEL_EXPORTER_OTLP_*`, no endpoint or header check and no token provider resolved. Any other key under `OutboxRelay:Telemetry` or `OutboxRelay:Telemetry:Otlp` is refused either way.

**Rules when set.**

- **One token for traces and metrics.** Both exporters use the one cache of the named entry. A Kafka cluster or outbox naming the same entry shares that cache too.
- **Both protocols.** `grpc` and `http/protobuf` carry the header. The token is read per request, so a rotated token is used from the next request on, retries included.
- **Static headers.** Other headers in `OTEL_EXPORTER_OTLP_HEADERS` (for example `x-goog-user-project`) are sent unchanged beside `Authorization`. `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TRACES_HEADERS` and `OTEL_EXPORTER_OTLP_METRICS_HEADERS` must not set `Authorization` (any case). Startup refuses it rather than pick one. The exporter ignores the two per-signal header variables, but startup still checks them.
- **Endpoint floor.** The effective endpoint (`OTEL_EXPORTER_OTLP_ENDPOINT`, else the SDK default for `OTEL_EXPORTER_OTLP_PROTOCOL`: `http://localhost:4317` for `grpc` and `http://localhost:4318` for `http/protobuf`) must use `https`, or `http` to a loopback host: `localhost` (any case), an IPv4 address in `127.0.0.0/8`, or `::1`. The host is read as text, with no DNS lookup. An IPv4-mapped IPv6 address such as `::ffff:127.0.0.1` is not loopback. `https` verifies the server certificate and host name against the system CA store, with no off switch.

**Failure isolation.** A token failure fails telemetry export only:

- Startup never waits for a telemetry token, and a failing token fails neither startup, `/readyz` nor `/livez`. Delivery is not affected.
- A failed or slow fetch fails that export request. No request goes out without `Authorization`. The SDK drops or retries the batch by its own policy.
- The wait is bounded by the exporter timeout, `OTEL_EXPORTER_OTLP_TIMEOUT` (default 10 s). A fetch still running at the bound continues in the cache, and a later export uses it.
- The relay logs event 10 once when failures start and event 11 once when an export authorizes again. No restart is needed.

| Event | Name | Level | When |
|---|---|---|---|
| 10 | `OtlpAuthorizationFailed` | Warning | First token failure of a streak: token provider name and reason (`timeout`, or the exception type and its HTTP status or socket error). |
| 11 | `OtlpAuthorizationRecovered` | Information | First authorized export after a streak: token provider name. |

Neither event, nor any startup failure, carries a token, a header value or URL parts beyond scheme and host. The relay does not inspect export responses: a rejected token (401, 403) or rejected data (400) shows only in the SDK's self-diagnostics ([runbook, Cloud Run + Google Cloud Observability](runbook.md#2g-cloud-run--google-cloud-observability)).

**Project attribution.** The relay derives no project. Set `gcp.project_id=<project>` in `OTEL_RESOURCE_ATTRIBUTES` for Google Cloud Observability, which rejects data without it. Set `x-goog-user-project` in `OTEL_EXPORTER_OTLP_HEADERS` only when needed (user credentials), once.

Startup failures, configuration stage:

- `OutboxRelay.Telemetry: unknown setting '<key>'`
- `OutboxRelay.Telemetry.Otlp: unknown setting '<key>'`
- `OutboxRelay.Telemetry.Otlp.AuthorizationTokenProvider: must not be empty`
- `OutboxRelay.Telemetry.Otlp.AuthorizationTokenProvider: token provider '<name>' is not defined in TokenProviders`
- `OutboxRelay.Telemetry.Otlp.AuthorizationTokenProvider: <variable> must not set header 'Authorization'`, where `<variable>` is the `OTEL_EXPORTER_OTLP_*HEADERS` variable that sets it.
- `OutboxRelay.Telemetry.Otlp.AuthorizationTokenProvider: <variable> must be an absolute URI`
- `OutboxRelay.Telemetry.Otlp.AuthorizationTokenProvider: <variable> must use https, or http to a loopback host (host '<host>')`, where `<variable>` is the endpoint variable in effect, or `default` for the SDK default.

A failure that applies to both signals is listed once.

## Http

An `Http` destination sends one request per row. The body is the row's `payload` bytes, unchanged: no envelope, no re-encoding. The relay owns one `SocketsHttpHandler` per outbox and destination, built on the first send of a leadership term and disposed with the term, like the Kafka producer. Redirects are not followed, cookies are not kept and responses are not decompressed. The response body is drained up to 64 KB for connection reuse and is never read, logged or stored.

### Http settings

Every key sits under `OutboxRelay.Destinations[].Http`. An `Http` destination accepts only `Name`, `Transport` and `Http`. Unknown keys are refused. Enum values (`Method`, `Mode`, `Scheme`, `Encoding`, `ClientCredentialsIn`) are case-insensitive.

| Setting | Default | Rule |
|---|---|---|
| `Url` | none | Exactly one of `Url` and `Routes`. Absolute `http` or `https` URL. Scheme, host and port are literal. Placeholders only in path and query. No user info, no fragment. Literal path and query must be canonical: percent-encode reserved and non-ASCII characters, no dot segments. |
| `Routes.<route>` | none | Route → `{ "Url", "Method", "ContentType", "Headers" }`. Non-empty. Route keys match `^[a-z0-9][a-z0-9._-]{0,62}$`. `Url` is required, the other three override the destination value. Route `Headers` merge with destination `Headers`, the route entry wins on the same name. See [Routing](delivery.md#routing). |
| `Method` | `POST` | `POST`, `PUT` or `PATCH`. |
| `ContentType` | `application/octet-stream` | A media type. A forwarded row `content-type` header wins over it. |
| `Headers.<name>` | none | Request headers. Name is an RFC 9110 token. Value takes the [placeholders](#placeholders) without URL escaping. A value without placeholders is built once at startup. Refused: `Content-Type` (use `ContentType`), `Authorization` (use `Authentication`), the hop-by-hop and framing headers listed under [Header forwarding](#header-forwarding), and names the relay sets itself (the `Authentication` header, `Signing` headers, dead-letter headers). |
| `ForwardHeaders.Mode` | `All` | `All`, `None` or `Listed`. Which row headers become request headers. |
| `ForwardHeaders.Names` | none | Required when `Mode` is `Listed`, refused otherwise. RFC 9110 tokens. |
| `ForwardHeaders.Exclude` | none | Row headers never forwarded. RFC 9110 tokens. |
| `ForwardHeaders.NamePrefix` | none | Prepended to each forwarded header name, for example `x-outbox-`. RFC 9110 token characters. |
| `StatusCodes.Delivered` | `["2xx"]` | Codes that mean delivered. Entries are a code (`"409"`), a class (`"2xx"`) or a range (`"500-504"`), within 100-599. |
| `StatusCodes.Rejected` | `["400", "413", "414", "415", "422"]` | Permanent message fault: dead letter, drop or block per the outbox's policy. |
| `StatusCodes.Retried` | `[]` | Transient message fault: spends one retry. |
| `StatusCodes.Paused` | every other code | Destination fault: the outbox pauses with backoff, no retry spent. |
| `SendTimeout` | `00:00:30` | Greater than `00:00:00`. Covers the whole send: slot wait, token fetch, request, response headers. It is the destination's send bound in every ordering mode. |
| `ConnectTimeout` | `00:00:10` | Greater than `00:00:00` and at most `SendTimeout`. |
| `MaxRequestsInFlight` | `64` | At least `1`. Requests in flight per outbox and destination. A send waits for a free slot within `SendTimeout`, then fails with `timeout waiting for a request slot`. |
| `HttpVersion` | `"1.1"` | `"1.1"`, `"2"` or `"2-cleartext"`. See [`HttpVersion`](#httpversion). |
| `Authentication.Scheme` | `None` | `None`, `Basic`, `Bearer`, `ApiKey` or `OAuth2ClientCredentials`. Combines with `Tls.ClientCertificate`. |
| `Authentication.Credential` | none | Required for every scheme but `None`. Names an [`HttpCredentials`](#httpcredentials) entry that has the scheme's fields. |
| `Authentication.HeaderName` | none | `ApiKey` only, required. RFC 9110 token, not a reserved or content header. |
| `Authentication.ValuePrefix` | none | `ApiKey` only. Prepended to the key. |
| `Authentication.TokenUrl` | none | `OAuth2ClientCredentials` only, required. Absolute `https` URL, `http` only for a loopback host. Always sent over HTTP/1.1. |
| `Authentication.Scope`, `.Audience` | none | `OAuth2ClientCredentials` only. Sent as `scope` and `audience` form fields. |
| `Authentication.ClientCredentialsIn` | `Header` | `OAuth2ClientCredentials` only. `Header` (`Authorization: Basic`) or `Body` (`client_id`, `client_secret` form fields). |
| `Signing.Scheme` | none | Required when `Signing` is set. `StandardWebhooks` or `HmacSha256`. |
| `Signing.Credential` | none | Required. Names an `HttpCredentials` entry with `SigningSecret`. |
| `Signing.HeaderName` | none | `HmacSha256` only, required. RFC 9110 token, not a reserved or content header, not the `Authentication` header. |
| `Signing.Encoding` | `Hex` | `HmacSha256` only. `Hex` or `Base64`. |
| `Signing.ValuePrefix` | none | `HmacSha256` only. Prepended to the signature, for example `sha256=`. |
| `Signing.WebhookId` | `{outbox}-{id}` | `StandardWebhooks`. The `webhook-id` value. Takes the placeholders. |
| `Tls.CaCertificatePath` | none | PEM bundle of private CAs. The server chain must end in one of them. No setting disables certificate validation. Also applies to `Authentication.TokenUrl`, so the bundle must cover the token endpoint's CA too. |
| `Tls.ClientCertificate.CertificatePath`, `.KeyPath` | none | PEM client certificate and key, both required together. The client certificate is also offered to `Authentication.TokenUrl`. |
| `Tls.ClientCertificate.PfxPath` | none | PFX client certificate, instead of the PEM pair. |
| `Tls.ClientCertificate.Credential` | none | `PfxPath` only. Names an `HttpCredentials` entry with `CertificatePassword`. |
| `HealthProbe.Url` | none | Required when `HealthProbe` is set. Literal URL, no placeholders. Sent once at startup. |
| `HealthProbe.Method` | `HEAD` | `HEAD` or `GET`. |
| `HealthProbe.Expected` | `["2xx"]` | Status entries that pass, same format as `StatusCodes`. |
| `RequestMapper` | none | Name of an `IHttpRequestMapper` the host registered. Embedded hosts only, see [Hooks](embedding.md#http-hooks). The image registers none. |
| `ResponseClassifier` | none | Name of an `IHttpResponseClassifier` the host registered. Replaces `StatusCodes`. Embedded hosts only. |

A listed `StatusCodes` class replaces that class's default set. For example `"Rejected": ["400"]` makes `413`, `414`, `415` and `422` paused. A code in two classes is refused.

Array settings take an index in environment variables and on the command line:

```sh
OutboxRelay__Destinations__1__Http__StatusCodes__Retried__0=500
OutboxRelay__Destinations__1__Http__ForwardHeaders__Names__0=traceparent
```

### Placeholders

`Url`, `Routes.<route>.Url`, `Headers` values and `Signing.WebhookId` take a fixed set of placeholders. There are no expressions, defaults or unescaped variants.

| Placeholder | Value | Bad row data |
|---|---|---|
| `{outbox}`, `{destination}` | Configured names. Folded in at startup. | |
| `{route}` | The row's route. `Routes` destinations only, dead letters on a dead-letter destination with `Routes` included. | |
| `{id}` | Row id digits. | |
| `{key}` | Key as UTF-8. | Null or invalid UTF-8 key: permanent message fault. |
| `{key:hex}`, `{key:base64url}` | Key bytes encoded. | Null key: permanent message fault. |
| `{header:<name>}` | Row header value. | Missing header: permanent message fault. |

In a URL every rendered value is percent-encoded (RFC 3986 unreserved characters kept). A rendered value that forms a whole path segment of exactly `.` or `..` is a permanent message fault. In a header value no escaping applies, and a CR, LF or NUL is a permanent message fault. Fault text names the placeholder or header, never the value.

### `HttpVersion`

| Value | Protocol | URL scheme |
|---|---|---|
| `"1.1"` | HTTP/1.1 keep-alive. | `http` or `https` |
| `"2"` | HTTP/2 negotiated by ALPN. A server without h2 fails the request as a destination fault. No downgrade. | `https` only |
| `"2-cleartext"` | HTTP/2 with prior knowledge (h2c), no upgrade. For sidecars and meshes. | `http` only |

The rule applies to every URL of the destination: `Url`, each `Routes` entry and `HealthProbe.Url`. `"2"` with an `http` URL fails startup with `Http.HttpVersion: "2" requires https URLs; use "2-cleartext" for prior-knowledge h2c`, so a scheme typo never turns into cleartext HTTP/2. `TokenUrl` always uses HTTP/1.1. Under HTTP/2 the relay opens another connection when `MaxRequestsInFlight` exceeds the server's stream limit.

### Header forwarding

Request headers come from three sources. On an equal name (case-insensitive) the later source wins:

1. Forwarded row headers, per `ForwardHeaders`.
2. `Headers`.
3. Relay-owned headers: `Authentication`, `Signing`, `Content-Type`, `Content-Length`, dead-letter headers.

Never forwarded: `Connection`, `Keep-Alive`, `Proxy-Connection`, `Transfer-Encoding`, `TE`, `Trailer`, `Upgrade`, `Host`, `Content-Length`, `Expect`, `Authorization`, `Proxy-Authorization`, `Cookie`. A forwarded `content-type` sets the request `Content-Type`. Forwarded `Allow`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Content-Location`, `Content-MD5`, `Content-Range`, `Expires` and `Last-Modified` go on the content headers. A row header whose name is not an RFC 9110 token, whose value has CR, LF or NUL, or that differs from another row header only by case is a permanent message fault. It is never dropped silently. Request header values are sent as UTF-8. A row `traceparent` reaches the endpoint unchanged: the relay adds no trace headers of its own.

`All` is the default, so every row header reaches the endpoint. For an endpoint outside your trust boundary, set `Mode` `Listed` with the headers its contract needs, or list internal headers in `Exclude`.

### `HttpCredentials`

`OutboxRelay:HttpCredentials:<name>` holds secrets apart from destinations, so they survive reordering of `Destinations[]`. Unknown fields are refused. Startup failures name the path, never a value.

| Field | Used by |
|---|---|
| `Username`, `Password` | `Authentication.Scheme` `Basic` |
| `Token` | `Bearer` |
| `ApiKey` | `ApiKey` |
| `ClientId`, `ClientSecret` | `OAuth2ClientCredentials` |
| `SigningSecret` | `Signing`. `StandardWebhooks`: `whsec_` + base64. `HmacSha256`: raw UTF-8. |
| `CertificatePassword` | `Tls.ClientCertificate.Credential` (PFX) |

Set secrets as environment variables or from a secret store, never in a committed file:

```sh
OutboxRelay__HttpCredentials__<name>__<field>=<secret>
OutboxRelay__HttpCredentials__Ledger__ApiKey=<from secret>
OutboxRelay__HttpCredentials__Billing__ClientSecret=<from secret>
```

OAuth2 tokens are fetched with `grant_type=client_credentials`, cached until `expires_in` minus 60 s, refreshed by one caller at a time, and shared by every outbox that uses the destination. A token response without `expires_in` is cached until the endpoint answers `401`. A `401` drops the cached token and pauses the outbox. The next send fetches a new one.

### Examples

Minimal. One URL, `POST`, raw payload, every row header forwarded:

```json
{ "Name": "OrdersHook", "Transport": "Http",
  "Http": { "Url": "https://orders-sink.internal.example/events" } }
```

Routed, OAuth2 and CloudEvents binary mode. The producer writes `ce-type` and `content-type` row headers. `Headers` adds the constant attributes and the event id:

```json
{
  "OutboxRelay": {
    "HttpCredentials": {
      "Billing": { "ClientId": "outbox-relay", "ClientSecret": "<from secret>" }
    },
    "Destinations": [
      {
        "Name": "BillingEvents",
        "Transport": "Http",
        "Http": {
          "Routes": {
            "invoices": { "Url": "https://billing.example.com/events/invoices" },
            "payments": { "Url": "https://billing.example.com/events/payments" }
          },
          "Headers": {
            "ce-id": "{outbox}-{id}",
            "ce-source": "/orders",
            "ce-specversion": "1.0"
          },
          "ForwardHeaders": { "Mode": "Listed", "Names": ["ce-type", "content-type", "traceparent"] },
          "Authentication": {
            "Scheme": "OAuth2ClientCredentials",
            "Credential": "Billing",
            "TokenUrl": "https://auth.example.com/oauth2/token",
            "Scope": "events.write"
          }
        }
      }
    ]
  }
}
```

Fully custom. Templated URL, `PUT`, own status contract, HTTP/2, API key, Standard Webhooks signing, private CA with mTLS, health probe and a host request mapper:

```json
{
  "Name": "LedgerSink",
  "Transport": "Http",
  "Http": {
    "Url": "https://ledger.internal.example/accounts/{key:base64url}/entries?source={outbox}",
    "Method": "PUT",
    "ContentType": "application/vnd.ledger.entry+json",
    "Headers": { "Idempotency-Key": "{outbox}-{id}", "X-Tenant": "{header:tenant-id}" },
    "ForwardHeaders": { "Mode": "Listed", "Names": ["traceparent", "tenant-id"], "NamePrefix": "x-outbox-" },
    "StatusCodes": { "Delivered": ["2xx", "409"], "Rejected": ["400", "422"], "Retried": ["423"] },
    "SendTimeout": "00:00:10",
    "ConnectTimeout": "00:00:03",
    "MaxRequestsInFlight": 16,
    "HttpVersion": "2",
    "Authentication": { "Scheme": "ApiKey", "HeaderName": "X-Api-Key", "Credential": "Ledger" },
    "Signing": { "Scheme": "StandardWebhooks", "Credential": "LedgerSigning" },
    "Tls": {
      "CaCertificatePath": "/etc/relay/tls/internal-ca.pem",
      "ClientCertificate": { "CertificatePath": "/etc/relay/tls/client.crt", "KeyPath": "/etc/relay/tls/client.key" }
    },
    "HealthProbe": { "Url": "https://ledger.internal.example/healthz", "Method": "GET" },
    "RequestMapper": "ledger-envelope"
  }
}
```

`RequestMapper` fails startup in the image, which registers no hook. Drop it there.

### CloudEvents binary mode

There is no CloudEvents mode. Binary mode is plain header forwarding:

1. The producer writes the payload as the event data and sets row headers `ce-type` and `content-type` (and any other `ce-*` attribute that varies per event).
2. `Headers` sets the constant attributes, `"ce-source": "/orders"` and `"ce-specversion": "1.0"`, and `"ce-id": "{outbox}-{id}"`.
3. Default forwarding (`All`) or a `Listed` set that names the `ce-*` and `content-type` headers carries the rest.

The request is a conformant CloudEvents HTTP binary-mode request. Structured mode (a JSON envelope) is not built in. An embedded host can build it with a request mapper.

### Delivery behavior

- **Status classes.** `Delivered` deletes the row. `Rejected` is a permanent message fault. `Retried` spends one retry. `Paused` is a destination fault: the outbox pauses with backoff and spends no retry. Fault text is `HTTP 503`, or `route 'alerts': HTTP 503` on a `Routes` destination. It never holds the URL, key, header values or response text.
- **Transport failures pause.** Connect, DNS, TLS, reset and `SendTimeout` failures are destination faults, for example `HttpRequestException: ConnectionError` or `timeout after 00:00:30`. A send never throws for a delivery failure.
- **`Retry-After` is ignored.** The outbox pause backoff applies (`Retry.InitialDelay`, growing by `Retry.BackoffMultiplier` to `Retry.MaxDelay`).
- **`500` pauses by default, and a poison row stalls the outbox.** A row the endpoint always answers with `500` pauses the outbox again on every attempt, and no later row is delivered. Alert on a steadily rising `outbox.destination_faults`. When the endpoint's contract says `500` means a bad message, move it to `Retried` (`"Retried": ["500"]`), so the row spends retries and then dead-letters, drops or blocks.
- **One dead host pauses all routes.** A destination fault on any route pauses the whole outbox, so a `Routes` destination whose routes point at different hosts stalls every route when one host is down. Use one destination, and one outbox, per host when the hosts fail independently.
- **Order across timeouts.** On `PerKey` and `Strict` a request that timed out may still reach the endpoint after its resend, so the endpoint can see A, B, then the late A. HTTP has no unbounded send that would prevent it. Send an idempotency key (for example `"Idempotency-Key": "{outbox}-{id}"`) and deduplicate on it. An endpoint that needs strict order must check its own sequence in the payload. The relay provides none.
- **Dead letters.** An `Http` destination can be a dead-letter destination with a single `Url` or with `Routes`. With `Routes`, a dead letter uses the route's `Url`, `Method`, `Headers` and `ContentType`, as a main send of that route does. It sends the same body with `x-dead-letter-reason`, `x-retry-attempts`, `x-original-destination`, `x-original-outbox`, `x-original-id`, `x-failed-at` and `x-original-route`, the same names and values as Kafka dead letters, replacing producer headers with those names. `Http` and `Kafka` dead-letter into each other. See [Dead letters](delivery.md#dead-letters).
- **Liveness.** A send counts as stuck `SendTimeout` + 10 s after it started, in every ordering mode.

### Proxy

The relay uses a proxy only when `HTTPS_PROXY`, `HTTP_PROXY` or `ALL_PROXY` is set and non-empty, in exact upper or lower case (`https_proxy`). `NO_PROXY` then applies as .NET reads it. With none of them set, no proxy is used and the system proxy settings are not consulted (that lookup cost about 539 B per request, measured on macOS).

### Startup checks

The configuration stage checks every rule above, with no I/O. The destination stage then runs, per `Http` destination:

- With `OAuth2ClientCredentials`: one token fetch.
- With `HealthProbe`: one probe request, which must answer a status in `Expected`.

No request goes to `Url` or a `Routes` URL. Failures name the destination and host only: `OutboxRelay.Destinations[<name>]: ...`.

### Logs and telemetry

| Event | Name | Level | When |
|---|---|---|---|
| 300 | `HttpClientCreated` | Debug | Handler built: destination, host, max connections. |
| 301 | `HttpTokenRefreshFailed` | Warning | OAuth2 token fetch failed: destination, token host, status code or exception type. |
| 302 | `HttpProbeFailed` | Warning | Startup probe failed: destination, host, method, status code or exception type. |

The relay never logs a URL path or query, header values, body, response body or credentials. Delivery outcomes use the Core metrics and events, see [Metrics](#metrics).

Logs never go to OTLP. The image exports traces and metrics only, with or without [OTLP export authorization](#otlp-export-authorization).

Request duration comes from .NET's own `System.Net.Http` meter (`http.client.request.duration`), not a relay instrument. Add it in an embedded host:

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(m => m.AddOutboxRelayInstrumentation().AddMeter("System.Net.Http"));
```

OpenTelemetry HttpClient tracing instrumentation records `url.full` on each span. A templated URL then puts keys and header values in your traces. Leave that instrumentation off, or redact `url.full`, when URLs carry row data.

## Migrating from root-level settings

Breaking change for the image. Earlier images read relay settings from the root (`Outboxes`, `Destinations`, `KafkaClusters`, `ConnectionStrings`). This image reads them only from the `OutboxRelay` section. Move every relay setting in every configuration source: appsettings, SSM Parameter Store, Helm env values and the command line.

| Source | Before | After |
|---|---|---|
| appsettings | `Outboxes`, `Destinations`, `KafkaClusters` | `OutboxRelay:Outboxes`, `OutboxRelay:Destinations`, `OutboxRelay:KafkaClusters` |
| appsettings | `ConnectionStrings:<name>` (relay) | `OutboxRelay:ConnectionStrings:<name>` |
| env | `Outboxes__0__Polling__BatchSize` | `OutboxRelay__Outboxes__0__Polling__BatchSize` |
| env | `ConnectionStrings__Main` | `OutboxRelay__ConnectionStrings__Main` |
| SSM Parameter Store | `.../Outboxes/0/...`, `.../Destinations/...`, `.../KafkaClusters/...`, `.../ConnectionStrings/<name>` | `.../OutboxRelay/Outboxes/0/...`, `.../OutboxRelay/Destinations/...`, `.../OutboxRelay/KafkaClusters/...`, `.../OutboxRelay/ConnectionStrings/<name>` |
| Helm values env keys | `Outboxes__*`, `Destinations__*`, `KafkaClusters__*`, `ConnectionStrings__*` | `OutboxRelay__Outboxes__*`, `OutboxRelay__Destinations__*`, `OutboxRelay__KafkaClusters__*`, `OutboxRelay__ConnectionStrings__*` |
| command line | `--Outboxes:0:...` | `--OutboxRelay:Outboxes:0:...` |
| all | `HostOptions`, `Kestrel`, `Logging`, `SERVICE_*`, `OTEL_*` | unchanged |

The image ignores root-level relay settings. An image whose outboxes are still at the root finds no `OutboxRelay:Outboxes` entry, logs `StartupFailed` with `OutboxRelay.Outboxes: at least one outbox is required` and exits `1`. The relay does not check root keys one by one, so the failure does not name the keys to move. Use the table above. Root keys left behind after the move are ignored. Remove them from every source (appsettings, SSM Parameter Store paths, Helm env values and the command line) so no reader mistakes them for live settings. A root `ConnectionStrings:<name>` is never a fallback: an outbox whose connection is missing under `OutboxRelay:ConnectionStrings` fails with `OutboxRelay.Outboxes[<outbox>].Database.Connection: connection string '<name>' is not defined or empty in OutboxRelay.ConnectionStrings`.

## Health

| Endpoint | Meaning |
|---|---|
| `GET :5612/livez` | 200 while the process is up and every outbox worker loop runs and makes progress. 503 if a worker loop stops, or a worker is past its progress due time (stuck on an await), while the host is not stopping. Database and broker outages, gate stalls and delivery pauses do not affect it. A Kafka `None` send counts as stuck 30 s + 10 s after it started. A Kafka `PerKey` or `Strict` send never does, because it has no timeout. An Http send counts as stuck `SendTimeout` + 10 s after it started, in every mode. |
| `GET :5612/readyz` | 200 while the host has started, is not stopping and every outbox database is reachable. 503 while any outbox database is unreachable. A lock held by another replica does not affect it. |

## Metrics

| Metric | Meaning |
|---|---|
| `outbox.leader` | Gauge, unit `{leader}`, attribute `outbox` = outbox `Name`. `1` while this replica leads the outbox, `0` otherwise. Alert when the sum across replicas is not `1`. |
| `outbox.delivered` | Counter, unit `{message}`, attribute `outbox` = outbox `Name`. Messages the original destination confirmed. Dead letters do not count. A message sent again after a lost delete counts again. |
| `outbox.message_faults` | Counter, unit `{message}`, attributes `outbox` and `destination` (original or dead-letter destination `Name`). `+1` per message fault, malformed `headers` included. |
| `outbox.destination_faults` | Counter, unit `{message}`, attributes `outbox` and `destination`. `+1` per destination fault. Alert when it keeps rising. |
| `outbox.dead_lettered` | Counter, unit `{message}`, attributes `outbox` and `destination` (dead-letter destination `Name`). `+1` per dead letter confirmed. |
| `outbox.pending` | Gauge, unit `{message}`, attribute `outbox`. Estimate of rows not failed (`retry_count = 0`), see [`outbox.pending` error bounds](#outboxpending-error-bounds). Alert when it grows steadily. |
| `outbox.retrying` | Gauge, unit `{message}`, attribute `outbox`. Failed rows not blocked: waiting to retry, dead-letter pending and held. On `None` it also shows the read cost, see [Delivery (`Ordering.Mode` `None`)](delivery.md#delivery-orderingmode-none). |
| `outbox.blocked` | Gauge, unit `1`, attribute `outbox`. `Strict`: blocked rows. `PerKey`: blocked keys, each blocked NULL-key row counts as one. `None`: `0`. Do not sum across modes: it counts rows on `Strict` and keys on `PerKey`. Alert on any value above `0`. |
| `outbox.head_age` | Gauge, unit `s`, attribute `outbox`. Age of the first row in read order (`id` on `None`, `(tx_id, id)` on `PerKey` and `Strict`), in any state. `0` when the table is empty. Alert when it is above the outbox's latency target. See [`outbox.head_age` under long transactions](#outboxhead_age-under-long-transactions). |
| `outbox.gate_lag` | Gauge, unit `s`, attribute `outbox`. Age of the oldest transaction anywhere on the PostgreSQL cluster that holds the [gate](delivery.md#gate): running transactions with an assigned xid and prepared transactions. `0` when none. Reported for every `Ordering.Mode`. Needs `pg_monitor`, see [PostgreSQL prerequisites](#postgresql-prerequisites). Alert when it is above a few seconds while rows are pending. |

The five outbox stats gauges are reported by the leader only. Non-leader replicas report no series for the outbox. The leader reads the stats with one statement on its own stats connection, never the session, within 1 s of acquiring the lock and then every 15 s. The cadence is fixed and not configurable. A read is bounded by a 5 s deadline. A gauge reports nothing while the last read failed, while the last successful read is older than 30 s, and on a replica that does not lead. `outbox.gate_lag` also reports nothing when the role lacks `pg_monitor`. Stats failures never affect delivery, leadership, `/livez` or `/readyz`.

| Event | Name | Level | When |
|---|---|---|---|
| 130 | `StatsUnavailable` | Warning | `Outbox stats unavailable for outbox {Outbox}: {Reason}`. Once when reads start failing, at start or after a success. Reasons include the provider's reason (unreachable, deadline, server error, `read-only standby`), `stats read exceeded 10 s`, and `stats loop faulted: <exception type name>`. |
| 131 | `StatsAvailable` | Information | `Outbox stats available again for outbox {Outbox}`. First successful read after a failure. |
| 132 | `GateLagUnavailable` | Warning | `Outbox gate lag unavailable for outbox {Outbox}: {Reason}`. Once per outbox per process, when the role cannot see gate lag. Reason `role lacks pg_monitor (pg_read_all_stats)`. |

### `outbox.pending` error bounds

`outbox.pending` is an estimate from PostgreSQL live-tuple statistics minus failed rows, not a count.

- Inserts appear up to about 10 s after a burst, longer while a producer connection stays busy, so it reads low and can read `0` while rows exist.
- It drifts about 1–2% after an autovacuum or auto-analyze re-estimate. It is exact after `VACUUM` or `ANALYZE`.
- A partitioned outbox sums its leaf partitions.

Alert on sustained growth, never on one sample.

### `outbox.head_age` under long transactions

A long-running producer transaction that has written (it holds an xid and the gate) affects `outbox.head_age`:

- Its uncommitted rows are not counted. `outbox.head_age` shows the first committed row in read order only.
- On commit its rows appear with `created_at` = its start time. On `PerKey` and `Strict` they sort first, so `outbox.head_age` can jump to the transaction's age in one read.
- It keeps the relay's deleted rows from being vacuumed, so the head probe walks their dead index entries before the first live row (measured 20 ms at 200k dead entries). The relay's own read walks the same entries. A probe past the 5 s deadline fails the read (event 130, gauges absent). Delivery is not affected.

Read `outbox.head_age` together with `outbox.gate_lag`.
