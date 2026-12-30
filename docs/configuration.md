# Kafka Backup Configuration Reference

Complete reference for all configuration options in Kafka Backup.

---

## Table of Contents

1. [Configuration File Format](#configuration-file-format)
2. [Global Options](#global-options)
3. [Source Configuration](#source-configuration)
4. [Target Configuration](#target-configuration)
5. [OAuth Configuration](#oauth-configuration)
6. [Schema Registry Configuration](#schema-registry-configuration)
7. [Storage Configuration](#storage-configuration)
8. [Backup Configuration](#backup-configuration)
9. [Offset Storage Configuration](#offset-storage-configuration)
10. [Restore Configuration](#restore-configuration)
11. [Environment Variables](#environment-variables)
12. [CLI Arguments](#cli-arguments)

---

## Configuration File Format

Configuration files use YAML format. The top-level `mode` field determines whether it's a backup or restore configuration.

```yaml
# Backup configuration
mode: backup
backup_id: "my-backup"
source: { ... }
storage: { ... }
backup: { ... }
```

```yaml
# Restore configuration
mode: restore
backup_id: "my-backup"
target: { ... }
storage: { ... }
restore: { ... }
```

---

## Global Options

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `mode` | string | Yes | - | Operation mode: `backup` or `restore` |
| `backup_id` | string | Yes, here or [elsewhere](#backup-id) | - | Unique identifier for the backup |

### Backup ID

The backup ID is taken from the first of these that is set:

1. `--backup-id` on the command line
2. `backup_id` in the configuration file
3. the `BACKUP_ID` environment variable

With `backup_id` left out of the file, one configuration serves many backups:

```bash
kafka-backup backup --config backup.yaml --backup-id "daily-$(date +%F)"
BACKUP_ID=daily-2026-12-30 kafka-backup restore --config restore.yaml
```

`BACKUP_ID` does not override a `backup_id` in the file. To combine it with
other text, reference it there: `backup_id: "orders-${BACKUP_ID}"` (see
[Environment Variables](#environment-variables)). Commands that take `--path`
use `BACKUP_ID` when `--backup-id` is missing, except `list`, where the ID
narrows the listing.

A new backup ID starts a new, full backup; the same one continues the backup
set it names.

### Example

```yaml
mode: backup
backup_id: "daily-backup-2025-01-15"
```

---

## Source Configuration

Configuration for the Kafka cluster to read from (backup mode).

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `bootstrap_servers` | list[string] | Yes | - | Kafka broker addresses |
| `topics.include` | list[string] | No | `["*"]` | Topics to include (glob patterns) |
| `topics.exclude` | list[string] | No | `[]` | Topics to exclude (glob patterns) |
| `security.security_protocol` | string | No | `PLAINTEXT` | Security protocol |
| `security.sasl_mechanism` | string | No | - | SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI, OAUTHBEARER; see below). The older spellings SCRAM-SHA256 / SCRAM-SHA512 are still accepted |
| `security.sasl_username` | string | No | - | SASL username |
| `security.sasl_password` | string | No | - | SASL password |
| `security.ssl_ca_location` | string | No | - | Path to CA certificate |
| `security.ssl_certificate_location` | string | No | - | Path to client certificate |
| `security.ssl_key_location` | string | No | - | Path to client key |
| `security.oauth.provider` | string | With OAUTHBEARER | - | The token provider this cluster authenticates with: a key of the top-level [`oauth.providers`](#oauth-configuration) |
| `security.oauth.extensions` | map | No | - | SASL extensions sent with the token. Confluent Cloud: `logicalCluster` (`lkc-...`) and `identityPoolId` (`pool-...`, or a comma-separated list) |

`sasl_mechanism: OAUTHBEARER` (Confluent Cloud identity pools, or any cluster
that validates OAuth tokens) takes its token from a provider defined in the
top-level `oauth` section; see [OAuth Configuration](#oauth-configuration) and
the [OAuth guide](oauth.md). OAUTHBEARER without a `security.oauth` binding, or
a binding on a cluster that uses another mechanism, is an error before
anything connects.

Unknown keys under `source.security` and `target.security` are an error, not a
warning, because a misspelt or misplaced security setting connects with
different credentials than intended. That includes the keys inside
`security.oauth`.

### Topic Patterns

Topics support glob patterns:

| Pattern | Matches |
|---------|---------|
| `*` | All topics |
| `orders` | Exact match |
| `orders-*` | Topics starting with "orders-" |
| `*-events` | Topics ending with "-events" |
| `orders-*-v2` | Topics like "orders-us-v2", "orders-eu-v2" |

### Example

```yaml
source:
  bootstrap_servers:
    - kafka1.example.com:9092
    - kafka2.example.com:9092
    - kafka3.example.com:9092
  topics:
    include:
      - "orders-*"
      - "payments"
      - "user-events"
    exclude:
      - "*-test"
      - "*-staging"
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: SCRAM-SHA-512
    sasl_username: backup-user
    sasl_password: ${KAFKA_PASSWORD}
    ssl_ca_location: /etc/kafka/certs/ca.pem
```

### Connection Options

TCP-level settings for the source (and, for restore, the target) cluster.
All are optional and live under `source.connection` / `target.connection`.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `connection.tcp_keepalive` | bool | `true` | Send TCP keepalive probes so idle connections are not silently dropped by NATs, load balancers or cloud Kafka front-ends |
| `connection.keepalive_time_secs` | integer | `60` | Idle time before the first keepalive probe |
| `connection.keepalive_interval_secs` | integer | `20` | Interval between keepalive probes |
| `connection.tcp_nodelay` | bool | `true` | Disable Nagle's algorithm (lower request latency) |
| `connection.fetch_max_wait_ms` | integer | `500` | Broker Fetch wait in ms, 0–30000; older remote reads may use this too. With KIP-1018, remote reads use broker `remote.fetch.max.wait.ms` instead. Does not extend client timeouts or the no-progress budget |
| `connection.connections_per_broker` | integer | `4` | TCP connections kept per broker; concurrent partitions share them, so raise this on high-latency links |
| `connection.produce_api_version` | integer | unset (negotiated) | Pin the Produce API version, `7` or `8`. Normally left unset: since 0.31.0 the client asks every broker for its versions (ApiVersions) on each connect and sends the highest one both sides have, at most 8, so Redpanda releases that take Produce `0..7` get version 7 on their own. A value set here wins over the negotiated one. Versions below 7 are rejected: every batch this client produces is zstd-compressed, which brokers accept from version 7. Only Produce requests follow it; a backup never produces |

```yaml
source:
  bootstrap_servers: ["kafka1.example.com:9092"]
  connection:
    tcp_keepalive: true
    keepalive_time_secs: 30
    keepalive_interval_secs: 10
    connections_per_broker: 8
```

#### Connection loss and automatic reconnect

A dropped or reset broker connection does not fail a run. When a request
fails with a connection-level error the client reconnects (TCP, TLS and SASL
again) and retries the request once, immediately; the backup fetch path,
restore produce path and record purging additionally retry up to 5 times with
linear back-off (0.5 s, 1 s, … 2.5 s), so a broker or proxy that resets
connections for a few seconds is ridden out. What counts as a connection-level
error is decided from the OS error *kind* and code — connection reset,
aborted or refused, broken pipe, not connected, timed out, unexpected EOF,
network/host unreachable, and the Windows Winsock equivalents (`10052`,
`10053`, `10054`, `10057`, `10058`, `10060`, `10061`) — not from the error
message text, which is localized and differs per platform.

You will see it in the logs as:

```
WARN kafka_backup_core::kafka::client: Connection error on Fetch request, reconnecting and retrying: Kafka error: Connection error during read response length (ConnectionReset): Connection reset by peer (os error 104)
WARN kafka_backup_core::kafka::partition_router: Connection error fetching orders/3 (attempt 1/5), retrying after 500ms: ...
```

Such errors are counted under `error_type="broker_connection"` in
`kafka_backup_errors_total`. If a run still fails after the retries, the
outage lasted longer than the retry window (roughly 8 s per request); check
broker availability and the keepalive settings above, and simply re-run — a
backup resumes from its checkpoint.

### TLS/SSL Configuration

kafka-backup supports TLS encryption for Kafka connections, including custom CA certificates and mutual TLS (mTLS) authentication.

#### Security Protocols

| Protocol | Description |
|----------|-------------|
| `PLAINTEXT` | No encryption (default) |
| `SSL` | TLS encryption |
| `SASL_PLAINTEXT` | SASL authentication without TLS |
| `SASL_SSL` | SASL authentication with TLS encryption |

#### Custom CA Certificates

When connecting to Kafka brokers that use internal or self-signed certificates, specify the CA certificate path:

```yaml
source:
  bootstrap_servers: ["kafka:9093"]
  security:
    security_protocol: SSL
    ssl_ca_location: /etc/kafka/certs/ca.pem
```

This is required when:
- Your Kafka cluster uses certificates signed by an internal CA
- You're using self-signed certificates
- The default system/webpki root certificates don't include your CA

#### Mutual TLS (mTLS)

For clusters requiring client certificate authentication, provide both the client certificate and private key:

```yaml
source:
  bootstrap_servers: ["kafka:9093"]
  security:
    security_protocol: SSL
    ssl_ca_location: /etc/kafka/certs/ca.pem
    ssl_certificate_location: /etc/kafka/certs/client.pem
    ssl_key_location: /etc/kafka/certs/client-key.pem
```

**Important:** Both `ssl_certificate_location` and `ssl_key_location` must be provided together for mTLS. Providing only one will result in an error.

#### SASL + SSL

Combine TLS encryption with SASL authentication:

```yaml
source:
  bootstrap_servers: ["kafka:9093"]
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: SCRAM-SHA-512
    sasl_username: myuser
    sasl_password: ${KAFKA_PASSWORD}
    ssl_ca_location: /etc/kafka/certs/ca.pem
```

#### OAuth (SASL/OAUTHBEARER)

```yaml
source:
  bootstrap_servers: ["pkc-xxxxx.westeurope.azure.confluent.cloud:9092"]
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: OAUTHBEARER
    oauth:
      provider: entra-backup
      extensions:
        logicalCluster: lkc-abc123

oauth:
  providers:
    entra-backup:
      type: oidc_client_credentials
      token_endpoint_url: https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/token
      client_id: <app id>
      client_secret: ${ENTRA_BACKUP_CLIENT_SECRET}
      scope: api://<api app id>/.default
```

See [OAuth Configuration](#oauth-configuration).

#### Certificate Format

All certificate and key files must be in PEM format:
- CA certificate: Standard X.509 PEM certificate
- Client certificate: X.509 PEM certificate
- Private key: PKCS#1 (RSA), PKCS#8, or SEC1 (EC) PEM format

---

## Target Configuration

Configuration for the Kafka cluster to write to (restore mode).

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `bootstrap_servers` | list[string] | Yes | - | Kafka broker addresses |
| `topics.include` | list[string] | No | `["*"]` | Topics to restore (glob/regex patterns) |
| `topics.exclude` | list[string] | No | `[]` | Topics to exclude |
| `security.security_protocol` | string | No | `PLAINTEXT` | Security protocol |
| `security.sasl_mechanism` | string | No | - | SASL mechanism (as for the source) |
| `security.sasl_username` | string | No | - | SASL username |
| `security.sasl_password` | string | No | - | SASL password |
| `security.ssl_ca_location` | string | No | - | Path to CA certificate |
| `security.ssl_certificate_location` | string | No | - | Path to client certificate |
| `security.ssl_key_location` | string | No | - | Path to client key |

### Regex Pattern Support

In restore mode, topic patterns support regex when prefixed with `~`:

| Pattern | Type | Matches |
|---------|------|---------|
| `orders-*` | Glob | Topics starting with "orders-" |
| `~orders-.*` | Regex | Topics matching regex `orders-.*` |
| `~^(orders\|payments)$` | Regex | Exactly "orders" or "payments" |

### Example

```yaml
target:
  bootstrap_servers:
    - kafka-restore.example.com:9092
  topics:
    include:
      - "orders-*"           # Glob pattern
      - "~payments-v[0-9]+"  # Regex pattern
    exclude:
      - "*-internal"
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: PLAIN
    sasl_username: restore-user
    sasl_password: ${KAFKA_PASSWORD}
```

---

## OAuth Configuration

Token providers for clusters that use `sasl_mechanism: OAUTHBEARER` (v0.29.0+).
A cluster names one with `security.oauth.provider`; `source` and `target` bind
independently. The [OAuth guide](oauth.md) has every option, the token cache
semantics, a Confluent Cloud and Microsoft Entra ID walkthrough and a
troubleshooting table.

| Option | Type | Description |
|--------|------|-------------|
| `oauth.providers.<name>.type` | string | `oidc_client_credentials` (Entra ID, Okta, Auth0, Keycloak, any RFC 6749 provider), `azure_managed_identity` (Azure VMs and scale sets, through IMDS), `azure_workload_identity` (AKS) or `file` (a token kept fresh by another process) |
| `oauth.cache.refresh_fraction` | float | Refresh a token after this share of its lifetime (default `0.8`)... |
| `oauth.cache.refresh_before_expiry` | duration | ...or this long before it expires, whichever is earlier (default `5m`) |
| `oauth.cache.clock_skew` | duration | A token is valid while `exp - clock_skew > now` (default `30s`) |
| `oauth.cache.min_refresh_interval` | duration | Never refresh sooner than this after a fetch (default `30s`) |

`oidc_client_credentials` takes `token_endpoint_url` or `issuer` (exactly
one), `client_id`, `client_secret`, and optionally `client_auth` (`basic`,
the default, or `post`), `scope`, `audience`, `extra_params`, `ca_cert` and
`allow_insecure_http`. `azure_managed_identity` takes `scope` or `resource`
and optionally `client_id` (a user-assigned identity). `azure_workload_identity`
takes `scope`; the rest defaults to the `AZURE_*` variables the AKS webhook
injects. `file` takes `path` and optionally `expires_at_file`.

Unknown keys anywhere under `oauth` are errors. Client secrets and tokens are
never logged or serialised.

```yaml
oauth:
  providers:
    entra-backup:
      type: oidc_client_credentials
      token_endpoint_url: https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/token
      client_id: <app id>
      client_secret: ${ENTRA_BACKUP_CLIENT_SECRET}
      scope: api://<api app id>/.default
    aks:
      type: azure_workload_identity
      scope: api://<api app id>/.default
  cache:
    refresh_fraction: 0.8
    refresh_before_expiry: 5m
    clock_skew: 30s
    min_refresh_interval: 30s
```

---

## Schema Registry Configuration

A Confluent Schema Registry to snapshot with a backup, or to restore before
the records of a restore, so restored records resolve to their schemas under
their original schema IDs (v0.30.0+). In a backup configuration `url` is the
registry to snapshot; in a restore configuration it is the registry to
restore into. The [Schema Registry guide](schema-registry.md) explains the
restore strategies, the mode guard, the report and Confluent Cloud.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `schema_registry.enabled` | bool | `true` | `false` skips the registry without removing the section |
| `schema_registry.url` | string | required | Registry URL (`http://` or `https://`) |
| `schema_registry.auth.type` | string | `none` | `none`; `basic` (`username`, `password`; a Confluent Cloud API key and secret); `mtls` (`client_cert`, `client_key`, optional `ca_cert`); `oauth` (`provider`, optional `target_sr_cluster` and `identity_pool_id`) |
| `schema_registry.tls.ca_cert` | string | system roots | PEM CA certificate for the registry's certificate |
| `schema_registry.connection.timeout_ms` | int | `30000` | Request timeout |
| `schema_registry.connection.max_retries` | int | `3` | Retries of a read after a 429, a 5xx or a connection error. Writes are sent once |
| `schema_registry.connection.retry_backoff_ms` | int | `1000` | First backoff; doubles per attempt |
| `schema_registry.connection.rate_limit_rps` | int | `25` | Maximum requests per second |
| `schema_registry.backup.subjects` | list[string] | `["*"]` | Subjects to capture (glob) |
| `schema_registry.backup.exclude` | list[string] | `[]` | Subjects to leave out (glob) |
| `schema_registry.backup.include_versions` | string | `all` | `all` or `latest` |
| `schema_registry.backup.include_soft_deleted` | bool | `true` | Capture soft-deleted subjects and versions |
| `schema_registry.backup.include_references` | bool | `true` | Capture referenced versions outside the subject filter |
| `schema_registry.backup.fail_on_partial` | bool | `false` | Fail the backup when the snapshot is incomplete (it is always marked incomplete and refused by a restore) |
| `schema_registry.backup.snapshot_interval` | duration | `15m` | How often a continuous backup takes a new snapshot |
| `schema_registry.restore.strategy` | string | `preserve_ids` | `preserve_ids` (empty target, original IDs) or `into_existing` (populated target: skip identical, import free IDs, conflict otherwise) |
| `schema_registry.restore.rewrite_ids` | bool | `false` | `into_existing` only: register conflicting schemas under new IDs and rewrite the IDs in the restored records |
| `schema_registry.restore.restore_soft_deleted` | bool | `true` | Restore soft-deleted versions with their IDs, then soft-delete them again |
| `schema_registry.restore.restore_global_config` | bool | by strategy | Apply the backup's global and context compatibility and mode (default: `preserve_ids` only) |
| `schema_registry.restore.verify` | bool | `true` | Check every restored version and the subject settings afterwards |
| `schema_registry.restore.max_schema_versions` | int | none | The target's schema version limit; exceeding it fails the restore before any change |
| `schema_registry.restore.subject_mapping` | map | `{}` | Rename subjects (applies to references too) |
| `schema_registry.restore.dry_run` | bool | `false` | Plan only. `restore.dry_run` implies it, and it implies `restore.dry_run` |

Unknown keys anywhere under `schema_registry` are errors. Passwords and
tokens are never logged or serialised.

### Apicurio Registry

`apicurio_registry` is the Apicurio counterpart (Apicurio Registry 2.x and
3.x), and `registry_restore` sets how a restore treats an Apicurio target or
a target of the other registry kind. The
[Apicurio Registry guide](apicurio-registry.md) has every option, the
serializer profiles and the tested versions.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `apicurio_registry.url` | string | required | Registry base URL |
| `apicurio_registry.api_version` | string | `v3` | `v3`, or `v2` for Apicurio Registry 2.x |
| `apicurio_registry.auth.type` | string | `none` | `none`, `basic`, `mtls` or `oidc` |
| `apicurio_registry.backup.groups` / `artifacts` | list[string] | `["*"]` | What to capture (glob); `exclude_groups` / `exclude_artifacts` leave out |
| `apicurio_registry.backup.include_export` | bool | `true` | Store the registry's export archive; an ID-preserving restore imports it |
| `apicurio_registry.backup.fail_on_partial` | bool | `false` | Fail the backup when the snapshot is incomplete |
| `registry_restore.source` / `destination` | string | the enabled section | `apicurio` or `confluent`: which snapshot is restored into which registry |
| `registry_restore.id_policy` | string | `preserve` | `preserve` (original IDs; empty target) or `rewrite` (the target allocates IDs and the records are rewritten) |
| `registry_restore.serializers` | map | `{}` | How each topic's keys and values are framed; required when IDs are rewritten |
| `registry_restore.coordinates` | list | `[]` | Move subjects or artifacts to another group or name |
| `registry_restore.restore_global_settings` | bool | `false` | Apply the snapshot's global rules; needs an empty target |
| `registry_restore.dry_run` | bool | `false` | Plan only |

```yaml
apicurio_registry:
  url: https://apicurio.example.com
  api_version: v3
registry_restore:
  id_policy: preserve
```

```yaml
schema_registry:
  url: https://psrc-xxxxx.westeurope.azure.confluent.cloud
  auth:
    type: basic
    username: ${SR_API_KEY}
    password: ${SR_API_SECRET}
  backup:
    subjects: ["*"]
    exclude: ["*-test"]
  restore:
    strategy: preserve_ids
```

---

## Storage Configuration

Configuration for the backup storage backend.

### Common Options

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `backend` | string | Yes | - | Storage backend: `filesystem`, `s3`, `azure`, `gcs` |

### Filesystem Backend

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `path` | string | Yes | - | Directory path for backups |

```yaml
storage:
  backend: filesystem
  path: /var/lib/kafka-backup/data
```

### AWS S3 Backend

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `bucket` | string | Yes | - | S3 bucket name |
| `region` | string | No | - | AWS region |
| `prefix` | string | No | `""` | Key prefix (folder) |
| `endpoint` | string | No | - | Custom endpoint (MinIO, Ceph RGW, etc.). Setting one implies path-style requests |
| `path_style` | bool | No | `false` | Force path-style requests (bucket in the path) even without a custom endpoint |
| `allow_http` | bool | No | `false` | Allow a plain-HTTP endpoint. Since 0.22.0 an `endpoint` starting with `http://` implies it |
| `access_key` | string | No | - | AWS access key (or use env/IAM). `access_key_id` is accepted as an alias |
| `secret_key` | string | No | - | AWS secret key. `secret_access_key` is accepted as an alias |

```yaml
storage:
  backend: s3
  bucket: my-kafka-backups
  region: us-east-1
  prefix: production/
```

#### MinIO Configuration

```yaml
storage:
  backend: s3
  bucket: kafka-backups
  endpoint: http://minio.local:9000   # http:// implies allow_http (0.22.0+) and path-style
  allow_http: true                     # explicit is clearer for on-prem stores (Ceph RGW, MinIO)
  access_key: minioadmin
  secret_key: ${MINIO_SECRET}
```

### Azure Blob Storage Backend

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `account_name` | string | Yes | - | Azure storage account name |
| `container_name` | string | Yes | - | Blob container name |
| `prefix` | string | No | `""` | Blob prefix (folder) |
| `endpoint` | string | No | - | Custom endpoint: sovereign clouds, or the emulator (`http://127.0.0.1:10000/devstoreaccount1`) |
| `sas_token` | string | No | - | Shared access signature, pasted as the portal shows it (leading `?` optional) |
| `account_key` | string | No | - | Storage account key |
| `client_id` | string | No | - | Azure AD client ID: service principal, Workload Identity, or the user-assigned managed identity to use |
| `tenant_id` | string | No | - | Azure AD tenant ID |
| `client_secret` | string | No | - | Service-principal secret |
| `use_workload_identity` | bool | No | auto | AKS Workload Identity (federated token). Auto-enabled when `AZURE_FEDERATED_TOKEN_FILE` is set |
| `use_emulator` | bool | No | `false` | Azure Storage emulator (Azurite): plain HTTP, path-style URLs, well-known emulator key unless `account_key` / `sas_token` is set |
| `allow_http` | bool | No | `false` | Allow plain-HTTP endpoints; implied by `use_emulator` and by an `http://` endpoint |

Credential precedence:

1. `sas_token`
2. `account_key` (with `use_emulator` and neither set: the well-known emulator key)
3. Service principal: `client_secret` with `client_id` and `tenant_id`
4. Workload Identity: `use_workload_identity: true` or `AZURE_FEDERATED_TOKEN_FILE` set.
   YAML `client_id`/`tenant_id` override the webhook-injected `AZURE_CLIENT_ID`/`AZURE_TENANT_ID`;
   the token file always comes from `AZURE_FEDERATED_TOKEN_FILE`.
5. Managed identity through IMDS. `client_id` selects a user-assigned identity; without it the
   system-assigned identity is used.

Nothing else is consulted: no Azure CLI, and no other environment variables for a YAML
config (the `--path azure://` form reads `AZURE_STORAGE_KEY`, `AZURE_STORAGE_SAS_TOKEN` and
`AZURE_CLIENT_ID`/`AZURE_TENANT_ID`/`AZURE_CLIENT_SECRET`). The emulator only accepts a SAS
token or an account key.

Azurite (local testing):

```yaml
storage:
  backend: azure
  account_name: devstoreaccount1
  container_name: kafka-backups     # create it first; the backend does not create containers
  endpoint: http://127.0.0.1:10000/devstoreaccount1
  use_emulator: true                # well-known key unless account_key / sas_token is set
```

```yaml
storage:
  backend: azure
  account_name: mybackupstorage
  container_name: kafka-backups
  prefix: production/
  use_workload_identity: true   # AKS: pod label azure.workload.identity/use=true + SA annotation
```

### Google Cloud Storage Backend

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `bucket` | string | Yes | - | GCS bucket name |
| `prefix` | string | No | `""` | Object prefix (folder) |
| `project_id` | string | No | - | GCP project ID |
| `credentials_file` | string | No | - | Path to service account JSON |

```yaml
storage:
  backend: gcs
  bucket: my-kafka-backups
  prefix: production/
  project_id: my-gcp-project
```

---

## Backup Configuration

Options specific to backup operations (the `backup:` section). Defaults are
the values in `kafka-backup-core`'s `BackupOptions::default()`.

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `compression` | string | No | `zstd` | Segment compression: `none`, `zstd` or `lz4` |
| `compression_level` | int | No | `3` | Compression level (1–22; only meaningful for `zstd`) |
| `start_offset` | string / map | No | `earliest` | Where a partition starts when there is no checkpoint: `earliest`, `latest`, or `specific: {topic: {partition: offset}}` |
| `continuous` | bool | No | `false` | Run continuously (streaming replication) |
| `isolation_level` | string | No | **`read_committed`** | `read_committed` archives what a `read_committed` consumer sees: no records of aborted transactions, no transaction markers, and each partition is read up to its last stable offset. `read_uncommitted` archives everything up to the high watermark, markers included, as before 0.25 — see [Transactional topics](#transactional-topics-isolation-level) |
| `stop_at_current_offsets` | bool | No | `false` | Snapshot mode: capture each partition's end offset at start (the last stable offset under `read_committed`), exit when caught up |
| `poll_interval_ms` | int | No | `100` | Delay between backup passes in continuous mode (milliseconds) |
| `max_concurrent_partitions` | int | No | `8` | Maximum concurrent partition backups (limits parallelism) |
| `rate_limit_records_per_sec` | int | No | unset | Rate limit for the **whole backup** (records/sec), shared by every partition. Unset: unlimited. Since 0.27.0 |
| `rate_limit_bytes_per_sec` | int | No | unset | Rate limit for the **whole backup** (bytes/sec, each record's encoded size), shared by every partition. Unset: unlimited. Since 0.27.0 |
| `segment_max_bytes` | int | No | `134217728` | Rotate a segment once it holds this many uncompressed bytes (128MB) |
| `segment_max_interval_ms` | int | No | `60000` | Rotate a segment after this many milliseconds even if it is not full |
| `segment_max_records` | int | No | unset | Rotate a segment after this many records (no record limit when unset) |
| `empty_fetch_retry_secs` | int | No | `30` | Per-partition no-progress budget in seconds, 0–3600. Zero fails immediately on a stalled Fetch below the captured end. Includes backoff and subsequent requests; resets on offset progress. Expiry fails the run and preserves its durable prefix |
| `fetch_max_bytes` | int | No | unset | Max bytes per Kafka Fetch request; when unset, `min(segment_max_bytes, 16MB)` |
| `checkpoint_interval_secs` | int | No | `5` | **Deprecated (0.22.0) — no effect.** Offsets are checkpointed at the end of every backup cycle; a warning is logged if set |
| `sync_interval_secs` | int | No | `30` | How often the manifest is saved during a run. Offset checkpoints only move after the manifest save that lists the data, so they lag by at most this interval (the end of every cycle, an error and shutdown always save). `offset_storage.sync_interval_secs` overrides how often `offsets.db` is uploaded |
| `shutdown_grace_secs` | int | No | `30` | On SIGTERM / Ctrl-C, how long partitions get to stop fetching, write their buffered records as a final segment and record it in the manifest before they are aborted (an aborted partition loses nothing durable; it re-reads on the next run) |
| `hourly_folders` | bool | No | `false` | Write every UTC hour into its own folder with its own manifest — see [Hourly folders](#hourly-folders) |
| `max_save_age_secs` | int | No | unset | End the backup with an error when no manifest save has succeeded for this many seconds (storage unreachable, or Kafka unreachable so no cycle completes). The command exits non-zero so a supervisor restarts it; `kafka_backup_last_manifest_save_timestamp_seconds` exposes the same time. Unset: no limit |
| `include_offset_headers` | bool | No | **`true`** | Add `x-original-offset` / `x-original-timestamp` headers to every archived record — see [Offset-tracking headers](#offset-tracking-headers) |
| `source_cluster_id` | string | No | unset | Recorded in the `x-source-cluster` header (only with `include_offset_headers`) |
| `include_internal_topics` | bool | No | `false` | Also back up internal topics listed in `internal_topics` |
| `internal_topics` | list[string] | No | `[]` | Internal topics to include (e.g. `__consumer_offsets`) when `include_internal_topics` is set |
| `on_missing_topic` | string | No | `fail` | When a literal (non-glob) `topics.include` entry is absent from the cluster: `fail` errors (default, protects one-shot runs from a zero-record "success"); `warn` logs, records the names in the manifest's `missing_topics`, exposes `kafka_backup_missing_topics`, and continues — the run still fails if nothing is left to back up. Globs that match nothing are always skipped silently |
| `consumer_group_snapshot` | bool | No | `false` | Write `consumer-groups-snapshot.json` after each cycle for `auto_consumer_groups` restores |
| `circuit_breaker` | map | No | see below | Kafka circuit-breaker settings (advisory — never blocks requests) |

### Circuit breaker (backup and restore)

```yaml
backup:   # or restore:
  circuit_breaker:
    enabled: true              # false = no-op (always Closed)
    failure_threshold: 5       # consecutive failures before Open
    reset_timeout_ms: 30000    # Open → HalfOpen wait
    success_threshold: 2       # HalfOpen successes to re-Close
```

The Kafka circuit breaker is **advisory**: the engines record successes and
failures and log state transitions (`[kafka] Circuit opening after N failures`),
but they do **not** block produce/fetch requests when the breaker is Open.
Transient connection and leadership errors are retried by the partition
leader router (up to 5 connection retries / 20 NOT_LEADER retries) before a
partition fails. Use `enabled: false` to keep the breaker permanently Closed
(no `Circuit opening` / `Circuit closing` log lines; `kafka_circuit_state()`
always reports `Closed`), or raise `failure_threshold` / lower
`reset_timeout_ms` to change when it opens.

The health status messages `Component kafka became Degraded` /
`Component kafka recovered` are **independent of the breaker** and are not
affected by these settings: `Degraded` is logged when a partition task fails
after the router's retries are exhausted, and `recovered` when any other
partition's next produce succeeds. See issue #197.

### Offset-tracking headers

`include_offset_headers` is **on by default**. With it, every record is
archived with two extra headers appended after the record's own headers:

| Header | Value | Added when |
|--------|-------|------------|
| `x-original-offset` | source offset, little-endian `i64` | always |
| `x-original-timestamp` | source timestamp (epoch ms), little-endian `i64` | always |
| `x-source-cluster` | `source_cluster_id`, UTF-8 | `source_cluster_id` is set |

The values are **binary**, not text: a UI that shows headers as strings
prints them as blank or as unreadable characters. Offset 5 is the 8 bytes
`05 00 00 00 00 00 00 00`. To read one, decode it as a little-endian integer,
for example `int.from_bytes(value, "little")` in Python; see the
[restore guide](restore_guide.md#strategy-header-based) for Java.
[`kafka-backup read`](#read-command) prints them as numbers.

They are Phase 1 of the [three-phase restore](Three_Phase_Restore_Guide.md)
and make `consumer_group_strategy: header-based` recovery possible. The
trade-off is that an archived — and therefore a restored — record is not
header-for-header identical to its source. The backup logs which headers it
is adding at startup (`include_offset_headers=true (default): ...`).

To get a verbatim copy, either:

```yaml
# at backup time — archive the record's own headers only
backup:
  include_offset_headers: false
```

```yaml
# at restore time — works for archives that already carry the headers
restore:
  strip_offset_headers: true
```

`strip_offset_headers` removes `x-original-offset`, `x-original-timestamp`,
`x-source-cluster` and `x-source-partition` from archived records before
they are produced. Offset mapping is unaffected: the source offset is stored
natively in the segment, not only in the header.

### Transactional topics (isolation level)

`backup.isolation_level` decides what a backup archives from topics written
by transactional producers (Kafka Streams exactly-once, Flink, Connect
exactly-once source connectors, any `transactional.id` producer). It is the
Java consumer's `isolation.level`, applied to the backup's Fetch and
ListOffsets requests.

**`read_committed` (default since 0.25)**

- Records of committed transactions and non-transactional records are
  archived, in offset order.
- Records of aborted transactions are dropped, and transaction markers (the
  COMMIT/ABORT control records the broker writes at the end of every
  transaction) are skipped. Neither is a gap: the offsets they occupy are
  inside the segments' covered ranges, so `validate` does not report holes,
  and each segment records how many it passed over
  (`control_records_skipped`, `aborted_records_dropped`).
- Each partition is read up to its **last stable offset** (LSO), not its high
  watermark. The LSO is the first offset of the oldest transaction still
  open on the partition. Records at or after it — the open transaction's
  records and anything written after them, transactional or not — are
  archived by a later run, once the transaction completes. In snapshot mode
  the captured end of each partition is its LSO; the manifest records it as
  `snapshot_end_offset`, next to `high_watermark_at_capture`.
- A restore therefore writes back exactly what a `read_committed` consumer
  of the source sees, and consumer groups committed at a marker, just after
  one, or inside an aborted transaction resume on the next committed record
  (three-phase restore and `offset-reset` use the per-record offset mapping).

**`read_uncommitted` (opt-out)** archives every record up to the high
watermark, byte for byte as versions before 0.25 did. That includes records
of aborted and still-open transactions **and the transaction markers, which a
restore writes back as ordinary records** (key `00 00 00 00` or
`00 00 00 01`, value `00 00 00 00 00 00`). Use it only for topics without
transactional producers, or to keep an existing backup set uniform:

```yaml
backup:
  isolation_level: read_uncommitted
```

**Existing backups are unaffected.** Nothing already stored is rewritten,
and restoring a backup written before 0.25 behaves as before (its segments
may hold markers and aborted records). A backup set created before 0.25 and
continued by 0.25 reads committed from then on; the run logs a warning that
the set now mixes both, and the manifest's `isolation_level` records the
level of the most recent run (absent in manifests written before 0.25, which
read uncommitted). Set `isolation_level: read_uncommitted` to keep such a set
uniform, or start a new `backup_id`.

#### Hanging transactions

A transaction that is never completed — one the transaction coordinator
lost track of (the "hanging transaction" of KIP-664), or one a producer
keeps open under a very long `transaction.timeout.ms` — holds the LSO back,
and with it a `read_committed` backup of that partition: the backup keeps
succeeding but stops archiving new records there. Snapshot runs log
`N partition(s) have open transactions: this snapshot ends at their last
stable offset ...` at INFO (per-partition detail is at DEBUG), and every run
exposes the distance as `kafka_backup_lso_lag` (high watermark minus LSO,
per partition). The gauge is normally 0, or briefly above it while
transactions are in flight; alert when it stays up:

```yaml
- alert: KafkaBackupHangingTransaction
  expr: min_over_time(kafka_backup_lso_lag[30m]) > 0
  for: 15m
  labels:
    severity: warning
  annotations:
    summary: "{{ $labels.topic }}[{{ $labels.partition }}]: an open transaction has held the backup at the last stable offset for 45m"
    description: "Find it with kafka-transactions.sh --bootstrap-server ... find-hanging --broker-id N and abort it (kafka-transactions.sh abort), or wait for transaction.timeout.ms."
```

Pick the window longer than your producers' `transaction.timeout.ms`. The
gauge is subject to `metrics.max_partition_labels`.

### Performance Tuning

**`max_concurrent_partitions`**: Controls how many partitions are backed up simultaneously. Higher values increase throughput but may cause resource contention (CPU, memory, network, storage I/O). Default is 8.

**`poll_interval_ms`**: In continuous mode, this controls the delay between backup passes. Lower values reduce lag but increase CPU usage. Default is 100ms. Set to 0 for maximum throughput (no delay).

**`rate_limit_records_per_sec` / `rate_limit_bytes_per_sec`**: Cap the load a backup puts on the source cluster. Each limit is one token bucket shared by every partition, so it is the backup's total rate, and it is an average: the next fetch waits until the records and bytes of the previous one fit the rate, so a single fetch can exceed it (bounded by `fetch_max_bytes`). A graceful shutdown does not wait for a rate-limit pause. Before 0.27.0 these keys were ignored with an "unknown config key" warning.

### Backup Modes

| Mode | Configuration | Behavior |
|------|---------------|----------|
| **One-shot** (default) | `continuous: false` | Backup current data and exit |
| **Continuous** | `continuous: true` | Run forever, backing up new data as it arrives |
| **Snapshot** | `stop_at_current_offsets: true` | Capture end offsets at start, backup until caught up, then exit cleanly |

**Snapshot mode** (`stop_at_current_offsets: true`) is ideal for scheduled DR backups:
1. At startup, captures the end offset of ALL partitions (atomic snapshot point): the last stable offset under `read_committed` (the default), the high watermark under `read_uncommitted`
2. Backs up all data up to those fixed offsets
3. Exits cleanly with exit code 0 when complete

This ensures consistent "point-in-time" snapshots for disaster recovery, even with high-throughput topics.

> **Note:** `stop_at_current_offsets` is incompatible with `continuous: true`. Use snapshot mode for scheduled backups (CronJobs), and continuous mode for streaming replication.

### Hourly folders

With `backup.hourly_folders: true` a backup set is a series of folders under
`<backup_id>/`, each with its own `manifest.json`, segments and
`consumer-groups-snapshot.json`, so no manifest holds more than an hour.

| Folder | Written by | Holds |
|--------|-----------|-------|
| `<YYYY-MM-DD-HH>-00-00` | A continuous backup, for every UTC hour it runs through | The records read during that hour |
| `<YYYY-MM-DD-HH-MM-SS>` | A continuous backup that starts and finds no folder for the current hour | A **full pass**: every partition from its earliest offset, then the records read until the hour changes |
| `<YYYY-MM-DD-HH-MM-SS>.full` | `continuous: false` (needs `stop_at_current_offsets: true`) | A one-shot full backup: every partition from its earliest offset up to the offsets taken at start |

`<backup_id>/folders.json` lists every folder with the time it was opened,
whether it started with a full pass and when that pass finished. Each folder
also has a marker `<backup_id>/folders/<folder>.json`; the index is rebuilt
from the markers, so a continuous backup and a one-shot full backup of the
same backup set can run at the same time without losing a folder from it.

A full folder is marked `complete` in its manifest once every partition has
been read up to the offsets taken when the folder was opened. Only a complete
full folder starts a restore chain.

**Restore** with `restore.hourly_folders: true`. For the restore point T
(`time_window_end`, else now) the restore reads the last full folder whose full
pass finished at or before T (the first folder when there is none), every
later folder opened by T, and the next one. Offsets two folders both hold are
restored once. The consumer-group snapshot is the one of the last folder
opened by T.

Things to know:

- A continuous backup that restarts within the first hour of its start folder
  opens a new full folder and reads every partition from its earliest offset
  again.
- `backup.retention` is not applied (a warning says so). Remove old folders
  with a storage lifecycle rule, and keep the last complete full folder and
  everything after it.
- `list`, `describe`, `validate` and `prune` read `<backup_id>/manifest.json`
  and do not read a backup written in hourly folders. Point them at one folder
  with `--backup-id <backup_id>/<folder>`.

### Deleted and re-created topics

The manifest keeps one entry per topic **incarnation**: `topic_id` (the Kafka
topic ID, from brokers that report one), `first_seen` and `deleted_at`. A topic
deleted and created again under the same name is a new incarnation, read from
its first offset into its own entry; segment keys carry the topic ID
(`topics/<topic>/<topic_id>/partition=<n>/…`), so it never overwrites the
segments of the deleted one.

- A changed topic ID marks the old incarnation deleted at once. A topic that
  is only missing from the cluster metadata is marked deleted after three
  consecutive metadata reads over at least 30 seconds without it: a topic that
  still exists can be left out of one response (a topic-level error, a broker
  whose metadata lags, an ACL change), and its resume position must survive
  that.
- A topic named literally in `source.topics.include` that is deleted still
  fails the backup under `on_missing_topic: fail` (the default). Select it with
  a pattern, or set `on_missing_topic: warn`, to keep the backup running.
- **A restore brings back the incarnation that existed at the restore point.**
  A topic the backup found deleted at or before the point is not restored; a
  warning names it and its `deleted_at`. To restore a topic that was deleted,
  set `restore.time_window_end` to a time before that.
- A broker that reports no topic ID (Kafka before 2.8; Redpanda 25.1 and earlier, which stop at Metadata v8)
  cannot tell a quickly re-created topic from the old one; those backups behave
  as before 0.31.0.

### Resume and checkpoints

A backup resumes each partition from what the **manifest** says is stored,
not from a separate checkpoint:

- The manifest's *reach* for a partition is the highest source offset it
  accounts for: inside a listed segment's covered range, a recorded gap, a
  pruned range, or the partition's `covered_through`. A run resumes at
  `reach + 1`, beyond every listed segment, so a listed segment is never
  rewritten.
- Since 0.25 each segment records `covered_start_offset` /
  `covered_end_offset`: the source offsets it accounts for, including
  offsets before its first record or after its last that held no record
  (compacted away, transaction markers, records of aborted transactions).
  `covered_through` on the partition records such a trailing range when no
  segment follows it yet. Older
  manifests without these fields still resume from their segments' first and
  last offsets.
- `offsets.db` (the offset store) only records checkpoints that a saved
  manifest already justifies: a partition's checkpoint is written after the
  manifest listing its data, and `offsets.db` is uploaded after that
  manifest. It is consulted only for partitions the manifest does not know
  (backups written by older versions), and the stored copy is preferred over
  a local database file.
- A crash, an upload failure or an aborted shutdown therefore costs at most
  a re-read of what was not yet recorded in a saved manifest — never a
  silent hole. Every backend replaces `manifest.json` atomically (the
  filesystem backend writes a temporary file and renames it), and a run
  refuses to start over an unparseable manifest rather than overwrite it. On a fetch error the records already fetched are written as a
  final segment before the run fails; on a graceful shutdown every partition
  flushes within `shutdown_grace_secs`.

**Upgrading from 0.23 or earlier.** Older versions could checkpoint offsets
before the segment holding them was uploaded and listed. On the first run
after upgrading, a partition whose `offsets.db` checkpoint is ahead of the
manifest logs a warning (`offset checkpoint N is ahead of the manifest`) and
re-reads from the manifest's reach + 1, once. If Kafka retention has already
deleted those offsets, the range is recorded as an offset gap with reason
`resume_beyond_durable`: it was never durably backed up. Segment objects
that an older version uploaded but never listed are orphans and may be
overwritten.

Re-running a backup with an existing `backup_id` continues from the manifest
even without `offset_storage` (it used to start over from `start_offset` and
overwrite segment objects in place). Use a new `backup_id` for an
independent full copy.

### Backup Retention

Prune aged or oversized segments from this backup set at the end of every
backup cycle. Safe for incremental sets — the manifest is rewritten before
any object is deleted and every removal is recorded as a `pruned` range
(shown by `describe`/`validate`). **Never use bucket lifecycle rules on an
incremental set** (see the storage guide). The on-demand form is
`kafka-backup prune`.

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `retention.max_age` | string | No | - | Prune segments older than this (`30d`, `12h`, `1d12h`; units ms/s/m/h/d/w) |
| `retention.max_total_bytes` | int | No | - | Then prune oldest-first until the set fits under this many compressed bytes |
| `retention.keep_segments` | int | No | `1` | Never prune a partition below this many newest segments |

```yaml
backup:
  retention:
    max_age: 30d
    keep_segments: 1
```

Segments are aged by upload time (`uploaded_at`, recorded since 0.21) or,
for older segments, by their newest record timestamp. The segment holding
the resume position is never pruned.

#### Kafka retention deleting data before it is fetched

The offsets a backup starts from are captured before the fetch happens — for
every partition up front in snapshot mode, and from the manifest on resume.
With many partitions, bounded `max_concurrent_partitions`, or a long gap
between runs, retention can delete those offsets before the partition's turn
comes up. The broker then rejects the fetch with `OFFSET_OUT_OF_RANGE`.

The backup does **not** fail in that case. It re-reads the partition's current
log start offset, resumes from there, and records the skipped range as an
**offset gap** in the manifest:

```json
{
  "partition_id": 7,
  "segments": [ ... ],
  "gaps": [
    { "start_offset": 0, "end_offset": 100000,
      "reason": "offset_out_of_range", "detected_at": 1755522569000 }
  ]
}
```

Records inside a gap were deleted from the source before they could be
fetched and cannot be recovered. A gap with reason `resume_beyond_durable`
covers offsets an older version checkpointed without ever listing them in a
saved manifest, which the source had deleted by the time the backup went back
for them (see [Resume and checkpoints](#resume-and-checkpoints)). `kafka-backup validate` and
`kafka-backup describe` list recorded gaps, and the
`kafka_backup_offset_gaps_total` / `kafka_backup_offsets_skipped_total`
counters let you alert on them. If gaps appear regularly, raise
`max_concurrent_partitions`, shorten the interval between runs, or increase
the topic's retention so a full run fits inside the retention window.

### Compression Options

| Algorithm | Description |
|-----------|-------------|
| `none` | No compression |
| `zstd` | Zstandard (default, best ratio; `compression_level` 1–22, default 3) |
| `lz4` | LZ4 (faster, lower ratio) |

This is the compression of the segment files written to storage. It is
independent of the compression the source topic uses on the broker — every
broker-side codec (including gzip and snappy) is decoded on fetch.

### Examples

**Continuous Backup (Streaming Replication):**
```yaml
backup:
  compression: zstd
  continuous: true
  segment_max_records: 50000
  segment_max_bytes: 52428800     # 50MB
  segment_max_interval_ms: 1800000 # 30 minutes
  max_concurrent_partitions: 8    # Limit concurrent partition tasks
  poll_interval_ms: 100           # Delay between backup passes (lower = less lag)
  fetch_max_bytes: 5242880        # 5MB
```

**Snapshot Backup (DR/Scheduled):**
```yaml
backup:
  compression: zstd
  stop_at_current_offsets: true  # Exit when caught up
  include_offset_headers: true    # Default; x-original-* headers for offset recovery on restore
  source_cluster_id: prod-eu      # Optional; recorded as x-source-cluster
  segment_max_bytes: 134217728    # 128MB
```

**Verbatim Archive (no headers added):**
```yaml
backup:
  compression: zstd
  stop_at_current_offsets: true
  include_offset_headers: false   # Records are archived with their own headers only
```

---

## Offset Storage Configuration

Configuration for the local SQLite database used to track backup progress. For continuous mode, the offset store is created automatically even without this section.

Since 0.25 the resume position comes from the backup manifest (see [Resume and checkpoints](#resume-and-checkpoints)); the offset store holds checkpoints that trail the manifest, is used to resume partitions only for backups written by older versions, and records the job status that `prune` reads.

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `offset_storage.backend` | string | No | `sqlite` | Only `sqlite` is implemented; `memory` is **deprecated (0.22.0)** and ignored with a warning |
| `offset_storage.db_path` | string | No | `$TMPDIR/{backup_id}-offsets.db` | Path to local SQLite database file |
| `offset_storage.s3_key` | string | No | - | **Deprecated (0.22.0) — ignored.** The database is always stored at `{backup_id}/offsets.db` under the storage prefix (`prune`/`status`/operators rely on it); a warning is logged if set |
| `offset_storage.sync_interval_secs` | int | No | `backup.sync_interval_secs` | Override for how often the local DB is synced to remote storage (honoured since 0.22.0) |

The offset store is created when `continuous: true` is set **or** when `offset_storage` is explicitly configured. This allows incremental one-shot and snapshot backups by adding the `offset_storage` section to your config:

```yaml
# Incremental one-shot backup (resume from last run):
backup:
  compression: zstd
  stop_at_current_offsets: true

offset_storage:
  db_path: /data/offsets.db
  sync_interval_secs: 30
```

### Default Behavior

By default, the offset database is created in the system temp directory (`$TMPDIR` or `/tmp`). This works out of the box on most systems, including Kubernetes pods with `readOnlyRootFilesystem: true` (where `/tmp` is typically a tmpfs).

### Kubernetes Deployment

For Kubernetes pods with `readOnlyRootFilesystem: true`, ensure `/tmp` is writable by mounting an `emptyDir` volume:

```yaml
volumes:
  - name: tmp
    emptyDir: {}
containers:
  - name: kafka-backup
    volumeMounts:
      - name: tmp
        mountPath: /tmp
```

For persistent offset tracking across pod restarts (optional — offsets are also synced to remote storage), mount a volume and configure `db_path`:

```yaml
# In your backup config
offset_storage:
  db_path: /data/offsets.db
```

```yaml
# In your K8s pod spec
volumes:
  - name: data
    emptyDir: {}
containers:
  - name: kafka-backup
    volumeMounts:
      - name: data
        mountPath: /data
```

### Example

```yaml
offset_storage:
  backend: sqlite
  db_path: /data/my-backup-offsets.db
  sync_interval_secs: 60
```

---

## Metrics Configuration

Configuration for the Prometheus metrics and health check HTTP server.

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `metrics.enabled` | bool | No | `true` | Enable the metrics HTTP server |
| `metrics.port` | int | No | `8080` | Port for the metrics server |
| `metrics.bind_address` | string | No | `0.0.0.0` | Bind address (use `0.0.0.0` for Kubernetes Service routing) |
| `metrics.path` | string | No | `/metrics` | Path for the Prometheus metrics endpoint |
| `metrics.keep_alive_seconds` | int | No | `0` | Keep serving metrics for N seconds after one-shot backup or restore completion |
| `metrics.max_partition_labels` | int | No | `100` | Maximum unique topic/partition label sets; `0` disables the limit |

When enabled, the server exposes:
- `GET /metrics` — Prometheus/OpenMetrics scrape endpoint
- `GET /health` — Liveness check (returns 200 OK)

For short-lived CronJob backups or restores, set `keep_alive_seconds` to at
least 2x your Prometheus scrape interval so Prometheus has more than one chance
to scrape the final metrics snapshot. For example, use `60` to `90` seconds
with a 30 second scrape interval. In Kubernetes, ensure
`terminationGracePeriodSeconds` and any Job `activeDeadlineSeconds` account for
this extra serving window.

### Example

```yaml
metrics:
  enabled: true
  port: 8080
  bind_address: "0.0.0.0"   # Required for Kubernetes Service routing
  path: "/metrics"
  keep_alive_seconds: 90     # Optional: useful for short-lived CronJobs
  max_partition_labels: 100  # Use 0 only when unbounded cardinality is acceptable
```

> **Kubernetes note:** `bind_address: "0.0.0.0"` is required for Kubernetes
> Service routing. `keep_alive_seconds` extends the pod lifetime after work
> completes; keep it within the pod termination grace period.

### Key Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `kafka_backup_lag_records` | Gauge | Consumer lag per topic/partition |
| `kafka_backup_lag_records_sum` | Gauge | Current lag summed across all partitions |
| `kafka_backup_snapshot_records_target` | Gauge | Records this run will fetch: the captured snapshot range minus offsets already archived by earlier runs (checkpoints) |
| `kafka_backup_snapshot_records_remaining` | Gauge | Records this run has still to fetch; reaches 0 when the run completes |
| `kafka_backup_records_total` | Counter | Total records backed up |
| `kafka_backup_bytes_total` | Counter | Total bytes backed up |
| `kafka_backup_offset_gaps_total` | Counter | Offset ranges skipped because the source no longer had the records (see [retention gaps](#retention-deleting-data-before-it-is-fetched)) |
| `kafka_backup_offsets_skipped_total` | Counter | Source offsets skipped across all recorded gaps |
| `kafka_backup_lso_lag` | Gauge | Per partition: high watermark minus last stable offset — offsets held back by open transactions. Stays above 0 under a [hanging transaction](#hanging-transactions) |
| `kafka_backup_aborted_records_dropped_total` | Counter | Records of aborted transactions not archived (`isolation_level: read_committed`) |
| `kafka_backup_control_records_skipped_total` | Counter | Transaction markers not archived (`isolation_level: read_committed`) |
| `kafka_backup_missing_topics` | Gauge | Literal include topics absent from the cluster at the last discovery pass (`backup.on_missing_topic: warn`); returns to 0 once they exist |
| `kafka_backup_last_manifest_save_timestamp_seconds` | Gauge | Unix time of the last successful manifest save of the running backup (the run start before the first). Alert on `time() -` this, or let `backup.max_save_age_secs` end the run |
| `kafka_backup_segments_pruned_total` | Counter | Segments deliberately deleted by retention (`prune` / `backup.retention`) |
| `kafka_backup_bytes_pruned_total` | Counter | Compressed bytes deleted by retention |
| `kafka_backup_compression_ratio` | Gauge | Compression efficiency |
| `kafka_backup_storage_write_latency_seconds` | Histogram | Storage write latency |
| `kafka_backup_storage_write_bytes_total` | Counter | Storage I/O bytes |
| `kafka_backup_errors_total` | Counter | Errors by type |
| `kafka_backup_oauth_token_requests_total` | Counter | Token requests to the identity provider, by `provider`, `kind` and `outcome` (`success` / `failure`). Present when a cluster uses [OAuth](oauth.md); also on restores |

Restore metrics (`restore` and `three-phase-restore`). The `restore_id` label
is the backup id.

| Metric | Type | Description |
|--------|------|-------------|
| `kafka_restore_records_total` | Counter | Records produced to the target and acknowledged |
| `kafka_restore_bytes_total` | Counter | Key and value bytes of those records (as `bytes_restored` in the report) |
| `kafka_restore_partitions_completed_total` | Counter | Partitions whose restore finished (target partitions when repartitioning) |
| `kafka_restore_errors_total` | Counter | Restore errors by `error_type`: one per failed topic, or one for a restore that failed before any topic did |
| `kafka_restore_duration_seconds` | Histogram | Restore duration, by `status` (`success` / `failure`) |
| `kafka_restore_progress_percent` | Gauge | Records restored as a share of the records in the segments to restore; 100 only once the restore succeeded |
| `kafka_restore_eta_seconds` | Gauge | Estimated seconds left at the current rate |
| `kafka_restore_throughput_records_per_sec` | Gauge | Average records per second since the restore started |

The progress gauges are updated at most every 5 seconds while records flow,
and at the end of the run.

---

## Restore Configuration

Options specific to restore operations.

### Core Options

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `dry_run` | bool | No | `false` | Simulate restore without writing |
| `include_original_offset_header` | bool | No | `false` | Set the `x-original-offset`, `x-original-timestamp` and `x-source-partition` headers ([binary values](#offset-tracking-headers)) on every record as it is produced, in place of the ones in the archive (also implied by `consumer_group_strategy: header-based`) |
| `strip_offset_headers` | bool | No | `false` | Remove the headers kafka-backup added at backup time (`x-original-*`, `x-source-*`) before producing, for a header-for-header identical restore — see [Offset-tracking headers](#offset-tracking-headers) |
| `dry_run_check_segments` | bool | No | `false` | `validate-restore`/dry-run: HEAD every segment in the window instead of only the oldest per partition (the default canary that catches lifecycle-rule expiry) |
| `purge_topics` | bool | No | `false` | **Irreversible.** Advance every target partition's log-start-offset to its end-offset (`DeleteRecords`) before restoring, so the topic appears empty without being deleted (Strimzi-managed topics) |

Note the two header options govern different sides of the pipeline:
`backup.include_offset_headers` decides what goes *into* the archive,
`restore.include_original_offset_header` what is added *on the way out*.
Neither removes headers that are already in the archive — that is what
`strip_offset_headers` is for.

### Time Window Filtering

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `time_window_start` | int | No | - | Start timestamp (ms since epoch) |
| `time_window_end` | int | No | - | End timestamp (ms since epoch) |
| `hourly_folders` | bool | No | `false` | The backup was written with `backup.hourly_folders`: restore from the chain of its folders up to `time_window_end` (now when unset) — see [Hourly folders](#hourly-folders) |

```yaml
restore:
  # Restore records from Jan 15, 2025 00:00 to 23:59 UTC
  time_window_start: 1736899200000
  time_window_end: 1736985600000
```

### Partition Filtering

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `source_partitions` | list[int] | No | - | Specific partitions to restore |

```yaml
restore:
  # Only restore partitions 0, 1, and 2
  source_partitions:
    - 0
    - 1
    - 2
```

### Topic and Partition Mapping

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `topic_mapping` | map[string, string] | No | `{}` | Rename topics during restore |
| `partition_mapping` | map[int, int] | No | `{}` | Remap partitions during restore |
| `repartitioning` | map[string, object] | No | `{}` | Per *target* topic: `{strategy: murmur2 \| automatic, target_partitions: N}` — re-partition records on the fly to a different partition count; mutually exclusive with `partition_mapping`. See [restore_guide.md](restore_guide.md#partition-remapping) |

```yaml
restore:
  # Rename topics
  topic_mapping:
    orders: orders-restored
    payments: payments-restored

  # Remap partitions (source -> target)
  partition_mapping:
    0: 0
    1: 2
    2: 4
```

### Consumer Offset Management

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `consumer_group_strategy` | string | No | `skip` | Offset handling strategy |
| `consumer_groups` | list[string] | No | `[]` | Consumer groups to process |
| `reset_consumer_offsets` | bool | No | `false` | Commit translated offsets for `consumer_groups` on the target after the data restore (Phase 3) |
| `auto_consumer_groups` | bool | No | `false` | Load the groups (and their offsets) from the backup's `consumer-groups-snapshot.json`; implies `reset_consumer_offsets` |
| `offset_report` | string | No | - | Path to write offset report |

`reset_consumer_offsets` / `auto_consumer_groups` are honoured by
`kafka-backup restore` and `kafka-backup three-phase-restore` alike: the data
restore runs first, then the offsets are applied exactly once from the mapping
built during that run. A failed reset (e.g. the group still has active
consumers on the target — `error code 25`) makes the command exit non-zero.
See [Automatic Offset Reset](restore_guide.md#automatic-offset-reset-dangerous).

#### Consumer Group Strategies

| Strategy | Description | Use Case |
|----------|-------------|----------|
| `skip` | Don't modify consumer offsets | Data replay, offsets already correct |
| `header-based` | Use original offset from record headers | Exact offset recovery |
| `timestamp-based` | Calculate offsets from record timestamps | Approximate recovery |
| `cluster-scan` | Scan target cluster for matching offsets | Post-restore mapping |
| `manual` | Generate report only, no action | Operator-driven reset |

```yaml
restore:
  consumer_group_strategy: header-based
  consumer_groups:
    - order-processor
    - payment-handler
  reset_consumer_offsets: true
  offset_report: ./offset-mapping.json
```

### Performance Options

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `max_concurrent_partitions` | int | No | `4` | Concurrent partition restores |
| `produce_batch_size` | int | No | `1000` | Records per produce batch at most |
| `produce_max_batch_bytes` | int | No | `1048576` | Uncompressed bytes per produce batch at most (1 MiB). A batch closes at whichever of `produce_batch_size` / `produce_max_batch_bytes` is reached first, and is further capped so that, compressed, it always fits the target topic's `max.message.bytes` |
| `produce_acks` | int | No | `-1` | Producer acks: `-1` all in-sync replicas (safest), `1` leader only, `0` fire-and-forget. Must be `-1` while `idempotent_producer` is on |
| `idempotent_producer` | bool | No | `true` | Produce with an idempotent producer: one producer id per restore and a sequence number per partition, so a batch resent after a timeout or a lost connection is de-duplicated by the broker. Falls back (warning + `idempotent_producer_fallback` in the report) when the cluster denies or does not support it |
| `produce_timeout_ms` | int | No | `30000` | Broker-side produce timeout in milliseconds |
| `rate_limit_records_per_sec` | int | No | - | Rate limit for the **whole restore** (records/sec), shared by every partition. Before 0.25 each partition was limited to this rate separately |
| `rate_limit_bytes_per_sec` | int | No | - | Rate limit for the whole restore (bytes/sec, the records' uncompressed encoded size), shared by every partition. Before 0.25 it was accepted but had no effect |
| `circuit_breaker` | map | No | see [Circuit breaker](#circuit-breaker-backup-and-restore) | Kafka circuit-breaker settings (advisory) |

Records are read from a segment in chunks of about 16 MB of memory. Before a
chunk's records are produced, each is checked against the target topic's `max.message.bytes` (read once per topic with
DescribeConfigs). A record that does not fit even alone in a compressed
batch fails the partition with the record's source topic, partition and
offset, and the target topic's limit; nothing of that chunk is produced.
Raise `max.message.bytes` on the target topic and resume. Without
DescribeConfigs permission the check is skipped (a warning is logged) and
the broker rejects such a record with `RECORD_TOO_LARGE`.

#### Duplicate-safe produce (`idempotent_producer`)

With `idempotent_producer: true` (the default) the restore obtains one
producer id (`InitProducerId`, no transactional id) and stamps every batch
with it and a per-partition sequence number. Each batch is encoded once and
every retry resends the identical bytes, so the broker writes a batch once
however often it is resent after a timeout, a lost connection or a leader
change. Broker answers:

- `DUPLICATE_SEQUENCE_NUMBER`: the batch was already written; it counts as
  acknowledged and its offsets are derived from the end of the partition's
  previous batch (exact while the restore is the partition's only writer).
- `OUT_OF_ORDER_SEQUENCE_NUMBER`: the partition fails.
- `UNKNOWN_PRODUCER_ID` / `INVALID_PRODUCER_EPOCH` (the broker lost the
  producer state, for example because retention deleted the restored
  segments holding it): the producer bumps its epoch, waits
  `produce_timeout_ms` + 5 s from the batch's first send, and reconciles
  the batch against the partition's high watermark before resending it.

Requirements: `produce_acks: -1` (any other value with
`idempotent_producer: true` is a configuration error) and permission to
write idempotently (Kafka 2.5+; `IdempotentWrite` on the cluster before
Kafka 2.8, `Write` on the topics since; `DeveloperWrite` on Confluent
Cloud). When `InitProducerId` is denied (`CLUSTER_AUTHORIZATION_FAILED`) or
unsupported, the restore logs a warning, sets `idempotent_producer: false`
and `idempotent_producer_fallback` in the report, and produces without a
producer id as before 0.25 (a retried batch may be written twice).

```yaml
restore:
  max_concurrent_partitions: 8
  produce_batch_size: 500
  produce_max_batch_bytes: 1048576
  rate_limit_records_per_sec: 10000   # total across all partitions
  circuit_breaker:
    enabled: true
    failure_threshold: 15
    reset_timeout_ms: 2000
    success_threshold: 1
```

### Resumable Restores

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `checkpoint_state` | string | No | - | Path to the local checkpoint file (written atomically; created when the restore starts) |
| `checkpoint_interval_secs` | int | No | `60` | Seconds between checkpoint saves while the restore runs (also saved after every topic) |
| `checkpoint_storage` | string | No | `local` | `local`, `remote` (backup storage, `{backup_id}/restore-checkpoints/{restore_id}.json`) or `both` (requires `checkpoint_state`) |
| `restore_id` | string | No | derived | Names the remote checkpoint; default derived from the backup id, target bootstrap servers and restore configuration |

The checkpoint records only acknowledged work (completed segments, and per
source partition the last acknowledged source offset and the target's high
watermark after it). A resumed restore skips acknowledged records, verifies
the records written after the last save against the target, and produces
nothing twice; see the restore guide's "Resumable Restores".

```yaml
restore:
  checkpoint_state: ./restore-checkpoint.json
  checkpoint_interval_secs: 30
```

### Topic Configuration

A backup records each topic's explicit, writable, non-sensitive overrides
(`cleanup.policy`, `retention.ms`, `min.insync.replicas`, ... and the
`confluent.*` topic settings such as schema validation; not
`confluent.placement.constraints`, which names the source's racks). The
restore applies them to the topics it creates, and to existing topics under
`existing_topic_config_policy: apply`.

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `restore_topic_configs` | bool | No | `true` | Restore the captured topic overrides |
| `existing_topic_config_policy` | string | No | `validate_only` | Topics that already exist: `validate_only` (log drift), `apply`, or `fail` on drift |
| `topic_config_overrides` | map | No | `{}` | Per target topic, values that replace the captured ones |
| `unsupported_config_policy` | string | No | `skip` | Configuration the target does not take: `skip` restores without it (and clamps values to the `target_profile` limits) and lists it in the report; `fail` stops the restore before changing any configuration |
| `target_profile` | string | No | - | `confluent_cloud`: create topics with replication factor 3 (unless `default_replication_factor` is set) and keep values within Confluent Cloud's limits |
| `target_cluster_type` | string | No | - | With `target_profile: confluent_cloud`: `basic`, `standard`, `enterprise` or `dedicated`, for the limits that depend on it. Unset: the most permissive limit |

The target decides what it takes:

1. A key the target's DescribeConfigs does not list, or lists read-only, is
   skipped: for example `message.format.version` and
   `message.downconversion.enable` on Kafka 4.x, or `confluent.*` outside
   Confluent.
2. With a `target_profile`, a value outside its limits is clamped (or, under
   `fail`, rejected).
3. The rest is applied in one request. A topic the broker rejects is left
   unchanged by Kafka; each of its keys is then checked on its own
   (`validate_only`) and the accepted ones are applied, so one key the target
   refuses (for example `flush.ms` on Confluent Cloud) does not cost the
   others.

Under `fail`, everything is validated first: when any key would be skipped,
the restore stops with the full list and no topic configuration is changed
(topics the restore created exist, with the target's defaults).

The restore report lists `topic_configs_skipped` (`topic`, `name`, `value`,
`reason`: `not_reported_by_target`, `read_only` or `rejected`, and the
broker's `message`) and `topic_configs_adjusted` (`value`, `applied`,
`limit`); each is also logged at WARN and printed by `restore`.

Confluent Cloud limits applied by `target_profile: confluent_cloud`, from
[Configuration Reference for Topics in Confluent Cloud](https://docs.confluent.io/cloud/current/topics/manage.html)
(last published 25 September 2026):

| Key | Limit |
|-----|-------|
| `min.insync.replicas` | 1 to 2 |
| `segment.bytes` | 52428800 (50 MiB) to 1073741824 (1 GiB) |
| `segment.ms` | at least 14400000 (4 hours) |
| `max.message.bytes` | at most 8388608 (8 MiB) on Basic and Standard, 20971520 (20 MiB) on Enterprise and Dedicated |
| `max.compaction.lag.ms` | at least 604800000 (7 days) on Basic, Standard and Enterprise, 21600000 (6 hours) on Dedicated |
| `delete.retention.ms` | at most 60566400000 |

Keys Confluent Cloud does not let you edit (`flush.ms`, `flush.messages`,
`preallocate`, `compression.type`, `message.downconversion.enable`, ...) are
not in the profile: the broker rejects them and they are skipped. A lower
`max.message.bytes` means records larger than it cannot be restored.

```yaml
restore:
  create_topics: true
  target_profile: confluent_cloud
  target_cluster_type: dedicated
  unsupported_config_policy: skip   # or fail
```

### Topic Auto-Creation

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `create_topics` | bool | No | `false` | Auto-create missing topics before restore |
| `default_replication_factor` | int | No | `-1` | Replication factor for created topics (-1 = broker default) |

When `create_topics` is enabled:
- Missing target topics are created automatically before restore begins
- Partition count is derived from the backup manifest
- Replication factor can be specified or left to broker default
- The engine waits for topic metadata to propagate before producing

```yaml
restore:
  # Enable auto-creation of missing topics
  create_topics: true

  # Use replication factor of 3 for created topics
  default_replication_factor: 3

  # Topic mapping with auto-creation
  topic_mapping:
    orders: orders-restored      # Will be created if missing
    payments: payments-restored  # Will be created if missing
```

> **Note:** The number of partitions for auto-created topics is determined from the backup manifest. If the source topic had 6 partitions, the target topic will be created with 6 partitions.

### Schema ID Rewrite

For records in the Confluent wire format (magic byte `0`, then a 4-byte
schema ID) restored into a different Schema Registry, the restore can swap
each source schema ID for the target registry's ID. A
[Schema Registry restore](schema-registry.md) with `rewrite_ids` turns this
on and fills `schema_id_mapping` itself; set it by hand otherwise.

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `rewrite_schema_ids` | bool | No | `false` | Rewrite the schema ID of every framed key and value, on the 1:1 and the repartition path |
| `schema_id_mapping` | map[int]int | No | `{}` | Source schema ID → target schema ID |
| `schema_id_rewrite_topics` | list[string] | No | `[]` (all) | Source topics to rewrite (glob, or regex with a `~` prefix); others are restored unchanged |
| `schema_id_rewrite_strict` | bool | No | `true` | Fail on a key or value that starts with the magic byte but is shorter than 5 bytes or carries an ID not in `schema_id_mapping`, naming the topic, partition and offset. `false` restores such payloads unchanged (with the source ID) and counts the unmapped ones |

Only the 4 ID bytes change; the payload after them is produced byte for
byte. The restore report counts, per topic, `schema_ids_rewritten` and
`schema_ids_unmapped` (framed keys and values left unchanged because their
ID is not in the mapping, with `schema_id_rewrite_strict: false`), and the
CLI prints them. A mapping to an ID that is not positive always fails.

A raw payload that starts with a zero byte (a big-endian integer key, for
example) looks framed. Strict mode, the default and the 0.24 behaviour,
fails on it unless its ID happens to be mapped: use
`schema_id_rewrite_topics` to leave topics with raw keys or values alone,
or set `schema_id_rewrite_strict: false` for them.

```yaml
restore:
  rewrite_schema_ids: true
  schema_id_mapping: {100001: 1, 100002: 2}
  schema_id_rewrite_topics: ["orders-*", "payments"]
```

The rewrite runs on every replay path in the same place, once per segment
before records are batched and encoded (so a retried batch resends the
same bytes):

1. time window and record filter;
2. a library embedder's `RecordTransform` (Kafka Backup Enterprise uses it
   for Schema Registry restores), on the record as archived;
3. the schema ID rewrite, on keys and values;
4. the kafka-backup offset headers (`strip_offset_headers`, then
   `include_original_offset_header` / header-based strategy);
5. on the repartition path, partition routing by the rewritten key.

### Complete Restore Example

```yaml
mode: restore
backup_id: "production-backup-2025-01-15"

target:
  bootstrap_servers:
    - kafka-restore.example.com:9092
  topics:
    include:
      - "orders-*"
      - "payments"
    exclude:
      - "*-test"

storage:
  backend: s3
  bucket: my-kafka-backups
  region: us-east-1

restore:
  # Dry run first
  dry_run: false

  # Time window (Jan 15, 2025 10:00-11:00 UTC)
  time_window_start: 1736935200000
  time_window_end: 1736938800000

  # Partition filtering
  source_partitions:
    - 0
    - 1

  # Topic remapping (with auto-creation)
  create_topics: true
  default_replication_factor: 3
  topic_mapping:
    orders: orders-recovered
    payments: payments-recovered

  # Consumer offset management
  consumer_group_strategy: header-based
  include_original_offset_header: true
  consumer_groups:
    - order-processor
  reset_consumer_offsets: false
  offset_report: ./offset-report.json

  # Performance
  max_concurrent_partitions: 4
  produce_batch_size: 1000

  # Checkpointing
  checkpoint_state: ./restore-checkpoint.json
  checkpoint_interval_secs: 60
```

---

## Environment Variables

Configuration values can reference environment variables using `${VAR_NAME}` syntax:

```yaml
source:
  sasl_password: ${KAFKA_PASSWORD}
```

### Common Environment Variables

| Variable | Description |
|----------|-------------|
| `KAFKA_PASSWORD` | Kafka SASL password |
| `AWS_ACCESS_KEY_ID` | AWS access key |
| `AWS_SECRET_ACCESS_KEY` | AWS secret key |
| `AWS_REGION` | AWS region |
| `AWS_ENDPOINT` | Custom S3 endpoint (alternative to `storage.endpoint`) |
| `AWS_ALLOW_HTTP` | `true` to allow a plain-HTTP S3 endpoint (alternative to `storage.allow_http`) |
| `AZURE_STORAGE_ACCOUNT` | Azure storage account |
| `AZURE_STORAGE_KEY` | Azure storage key |
| `AZURE_STORAGE_SAS_TOKEN` | Azure SAS token |
| `AZURE_CLIENT_ID` / `AZURE_TENANT_ID` / `AZURE_CLIENT_SECRET` | Azure AD service principal (client secret) or Workload Identity ids |
| `AZURE_FEDERATED_TOKEN_FILE` | Projected token path injected by the AKS Workload Identity webhook; its presence enables Workload Identity |
| `GOOGLE_APPLICATION_CREDENTIALS` | Path to GCP credentials |
| `RUST_LOG` | Logging level (debug, info, warn, error) |
| `KAFKA_BACKUP_LOG_FORMAT` | Log format, `text` (default) or `json`; same as `--log-format` |

---

## CLI Arguments

CLI arguments override configuration file values.

### Global Arguments

| Argument | Short | Description |
|----------|-------|-------------|
| `--config` | `-c` | Path to configuration file |
| `--verbose` | `-v` | Enable verbose output |
| `--log-format` | | Log format: `text` (default) or `json` (one JSON object per line). Logs always go to **stderr**; stdout carries only command output |
| `--format` | `-f` | Output format: text, json, yaml |

Logs are written to stderr, so the stdout of `--format json` parses as JSON
at any verbosity (`kafka-backup describe ... --format json -v | jq .`). Text
logs are coloured only when stderr is a terminal. With `--log-format json`
each line is an object with `timestamp`, `level`, `target`, `message` and the
event's fields, for log aggregators.
| `--help` | `-h` | Show help |
| `--version` | `-V` | Show version |

### Backup Command

```bash
kafka-backup backup --config backup.yaml [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--config` | Path to backup configuration file |
| `--schema-only` | Back up the Schema Registry only (the `schema_registry` section); do not connect to Kafka |

### Restore Command

```bash
kafka-backup restore --config restore.yaml [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--config` | Path to restore configuration file |
| `--schema-only` | Restore the Schema Registry only (the `schema_registry` section); skip the Kafka records |

With a `schema_registry` section, `restore` and `three-phase-restore` restore
the registry first and stop before any record is produced if that fails.

### List Command

```bash
kafka-backup list --path /path/to/storage [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--path` | Path to storage location |
| `--format` | Output format |

### Describe Command

```bash
kafka-backup describe --config backup.yaml [OPTIONS]
kafka-backup describe --path /path/to/storage --backup-id BACKUP_ID [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--config` | Backup configuration file — storage (including `prefix`) and, without `--backup-id`, `backup_id` are taken from it. Conflicts with `--path` |
| `--path` | Path to storage location (requires a [backup ID](#backup-id)) |
| `--backup-id` | Backup identifier; with `--config` it replaces the one in the file |
| `--format` | Output format |

### Read Command

Print the messages in a backup. No Kafka cluster is needed.

```bash
kafka-backup read --config backup.yaml --topic orders [OPTIONS]
kafka-backup read --path /path/to/storage --backup-id BACKUP_ID --topic orders [OPTIONS]
kafka-backup read segment-00000000000000000000.bin.zst [MORE FILES] [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `FILES` | Segment files (`.bin`, `.bin.zst`, `.bin.lz4`) to read instead of a backup |
| `--config`, `--path`, `--backup-id` | The backup, as for `describe` |
| `--topic`, `--partition` | Only this topic or partition |
| `--offset` | Only this source offset; can be repeated |
| `--from-offset`, `--to-offset` | A range of source offsets, both ends included |
| `--from`, `--to` | A range of message timestamps, both ends included (RFC 3339 or epoch ms) |
| `--key` | Only messages with exactly this key |
| `--key-contains`, `--value-contains` | Only messages whose key or value contains this text |
| `--limit`, `-n` | Stop after this many messages |
| `--format` | `text` (default) or `json` (one object per line) |

A message must meet all conditions. Partitions are printed one after the
other, each in offset order. Offsets, times, topics and partitions narrow down
which segments are read; keys and values are compared message by message.

```bash
kafka-backup read --config backup.yaml --topic orders --key customer-42
kafka-backup read --config backup.yaml --topic orders --from 2026-12-01T00:00:00Z \
  --format json | jq -r 'select(.value != null) | .value'
```

In `json`, a key or value that is not UTF-8 (Avro, Protobuf) is in `key_hex` or
`value_hex` instead of `key` or `value`, and `null` is a null key or a
tombstone. In `text` it is printed as `0x...` and control characters are
escaped. The binary headers kafka-backup adds (`x-original-offset`,
`x-original-timestamp`, `x-source-partition`) are printed as numbers in both.

### Validate Command

```bash
kafka-backup validate --config backup.yaml [OPTIONS]
kafka-backup validate --path /path/to/storage --backup-id BACKUP_ID [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--config` | Backup configuration file — storage (including `prefix`) and, without `--backup-id`, `backup_id` are taken from it. Conflicts with `--path` |
| `--path` | Path to storage location (requires a [backup ID](#backup-id)) |
| `--backup-id` | Backup identifier; with `--config` it replaces the one in the file |
| `--deep` | Read every segment, verify its SHA-256 against the manifest (segments written since 0.21), decode it and check record count and offsets, and check each partition's contiguity |
| `--verify-sha256` | Read every segment and verify its SHA-256 without decoding (faster than `--deep`), plus the contiguity check |

Any missing segment, size mismatch (every mode), checksum, record-count or
offset mismatch (`--deep`), or contiguity error exits with status 1. The
contiguity check requires every offset between a partition's first and last
accounted offset to lie in a segment's covered range, a recorded gap or a
pruned range, and segments not to overlap; a hole or overlap next to a
segment written before 0.25 (which records only its first and last record,
so a compaction hole looks the same) is a warning, not a failure.

### Prune Command

Delete aged/oversized segments from a backup set, safely (plan-only unless
`--execute`; see [Backup Retention](#backup-retention)):

```bash
kafka-backup prune --config backup.yaml --older-than 30d            # plan
kafka-backup prune --config backup.yaml --older-than 30d --execute  # delete
kafka-backup prune --path s3://bucket/prefix --backup-id daily \
  --before 2026-08-01T00:00:00Z --keep-segments 2 --execute
```

Only a contiguous oldest-first prefix per partition is ever pruned; the
resume position and the newest `--keep-segments` segments are protected; the
manifest is rewritten before objects are deleted and each removal is
recorded as a `pruned` range. Refuses while a backup run looks live unless
`--force`. `--max-total-bytes` keeps pruning oldest-first until the set fits
(compressed bytes). Never use bucket lifecycle rules for this — see the
storage guide.

### Validate-Restore Command

```bash
kafka-backup validate-restore --config restore.yaml [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--config` | Path to restore configuration file |
| `--format` | `text` (default), `json` or `yaml` |
| `--schema-only` | Validate the Schema Registry restore only: what would be registered, skipped, rewritten or in conflict, without Kafka |

With a `schema_registry` section the output includes the registry plan
(`schema_registry` in JSON and YAML), and a registry conflict fails the
validation.

### Show-Offset-Mapping Command

```bash
kafka-backup show-offset-mapping --path /path/to/storage --backup-id BACKUP_ID [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--path` | Path to storage location |
| `--backup-id` | Backup identifier |
| `--format` | Output format (text, json, yaml, csv) |

### Status Command

```bash
kafka-backup status [OPTIONS]
```

| Argument | Description |
|----------|-------------|
| `--path` | Path to storage location (static inspection mode) |
| `--backup-id` | Backup ID to inspect |
| `--config` | Path to config file (live monitoring mode) |
| `--watch` | Enable continuous refresh (requires `--config`) |
| `--interval` | Refresh interval in seconds (default: 2) |
| `--db-path` | Path to the offset database |

### Three-Phase-Restore Command

```bash
kafka-backup three-phase-restore --config restore.yaml
```

| Argument | Description |
|----------|-------------|
| `--config` | Path to restore configuration file |

### Offset-Reset Command

```bash
kafka-backup offset-reset <plan|execute|script> [OPTIONS]
```

**Subcommands:**

| Subcommand | Description |
|------------|-------------|
| `plan` | Generate an offset reset plan (dry-run by default) |
| `execute` | Execute an offset reset plan |
| `script` | Generate a shell script for manual offset reset |

Common arguments for all subcommands:

| Argument | Description |
|----------|-------------|
| `--path` | Path to storage location |
| `--backup-id` | Backup ID with offset mapping |
| `--groups` | Consumer groups (comma-separated) |
| `--bootstrap-servers` | Kafka brokers (comma-separated) |

`execute` also takes `--config` and `--cluster`; see
[Connecting the offset commands from a configuration file](#connecting-the-offset-commands-from-a-configuration-file).

### Offset-Reset-Bulk Command

```bash
kafka-backup offset-reset-bulk --path /path --backup-id ID --groups g1,g2 --bootstrap-servers kafka:9092
```

| Argument | Description |
|----------|-------------|
| `--path` | Path to storage location |
| `--backup-id` | Backup ID with offset mapping |
| `--groups` | Consumer groups (comma-separated) |
| `--bootstrap-servers` | Kafka brokers (comma-separated) |
| `--max-concurrent` | Maximum parallel operations (default: 50) |
| `--max-retries` | Retry attempts (default: 3) |
| `--security-protocol` | Security protocol |
| `--config`, `--cluster` | Take the cluster from a configuration file (see below) |
| `--format` | Output format (text, json) |

#### Connecting the offset commands from a configuration file

`offset-reset execute`, `offset-reset-bulk` and `offset-rollback snapshot |
rollback | verify` take `--config <yaml>` and `--cluster source|target`
(v0.29.0+):

```bash
kafka-backup offset-reset-bulk --path s3://bucket --backup-id ID --groups g1,g2 \
  --config restore.yaml --cluster target
```

| Argument | Description |
|----------|-------------|
| `--config` | A backup or restore configuration file. The cluster's bootstrap servers and its whole `security:` block (TLS files, SASL credentials, GSSAPI, OAuth) come from it. An explicit `--bootstrap-servers` overrides the file's list; `--security-protocol` / `--sasl-*` are ignored with a warning |
| `--cluster` | `source` or `target` (default `target`). Requires `--config` |

This is the only way to use these commands with `sasl_mechanism: OAUTHBEARER`:
the flags cannot describe a token provider, and `--sasl-mechanism OAUTHBEARER`
without `--config` fails with a message that says so.

### Offset-Rollback Command

```bash
kafka-backup offset-rollback <snapshot|list|show|rollback|verify|delete> [OPTIONS]
```

| Subcommand | Description |
|------------|-------------|
| `snapshot` | Create a snapshot of current consumer group offsets |
| `list` | List available snapshots |
| `show` | Show details of a specific snapshot |
| `rollback` | Rollback offsets to a previous snapshot |
| `verify` | Verify current offsets match a snapshot |
| `delete` | Delete a snapshot |

### Validation Command

```bash
kafka-backup validation <run|evidence-list|evidence-get|evidence-verify> [OPTIONS]
```

| Subcommand | Description |
|------------|-------------|
| `run` | Run validation checks and generate evidence reports |
| `evidence-list` | List evidence reports in storage |
| `evidence-get` | Download an evidence report |
| `evidence-verify` | Verify an evidence report's cryptographic signature |

---

## Configuration Precedence

Values are resolved in this order (later overrides earlier):

1. Default values
2. Configuration file
3. Environment variables (in config file)
4. CLI arguments

---

## Validation

The system validates configuration on load:

- Required fields must be present
- `backup_id` must be non-empty
- Bootstrap servers must be specified
- Storage backend must be valid
- Time windows must have start < end
- Partition mappings must be valid
- Consumer group strategy must be recognized

Unknown keys are **not** an error — a misspelled or mis-nested key (for
example `fetch_max_bytez`, or `include_offset_headers` placed under
`restore:` instead of `backup:`) is ignored. The CLI logs a warning for each
one at startup:

```
WARN Ignoring unknown config key `restore.include_offset_headers` — check for typos
```

so check the first lines of output when an option seems to have no effect.

### Example Validation Error

```
Error: Invalid configuration
  - time_window_start (1736985600000) must be before time_window_end (1736899200000)
  - source_partitions contains negative value: -1
```

---

## Sample Configurations

### Minimal Backup

```yaml
mode: backup
backup_id: "quick-backup"

source:
  bootstrap_servers:
    - localhost:9092
  topics:
    include:
      - my-topic

storage:
  backend: filesystem
  path: ./backups
```

### Production Backup to S3

```yaml
mode: backup
backup_id: "prod-backup-20250115"

source:
  bootstrap_servers:
    - kafka1.prod:9092
    - kafka2.prod:9092
    - kafka3.prod:9092
  topics:
    include:
      - "*"
    exclude:
      - "__*"
      - "*-test"
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: SCRAM-SHA-512
    sasl_username: backup-service
    sasl_password: ${KAFKA_PASSWORD}

storage:
  backend: s3
  bucket: company-kafka-backups
  region: us-east-1
  prefix: production/

backup:
  compression: zstd
  continuous: true
  checkpoint_interval_secs: 30
  max_concurrent_partitions: 8

# Optional: configure offset storage path (defaults to $TMPDIR)
# offset_storage:
#   db_path: /data/offsets.db
```

### Disaster Recovery Restore

```yaml
mode: restore
backup_id: "prod-backup-20250115"

target:
  bootstrap_servers:
    - kafka-dr.example.com:9092
  topics:
    include:
      - "*"

storage:
  backend: s3
  bucket: company-kafka-backups
  region: us-east-1
  prefix: production/

restore:
  dry_run: false
  include_original_offset_header: true
  consumer_group_strategy: header-based
  max_concurrent_partitions: 8
  checkpoint_state: ./dr-restore-checkpoint.json
```

### Environment Cloning

```yaml
mode: restore
backup_id: "prod-backup-20250115"

target:
  bootstrap_servers:
    - kafka-staging.example.com:9092
  topics:
    include:
      - orders
      - payments
      - users

storage:
  backend: s3
  bucket: company-kafka-backups
  region: us-east-1

restore:
  topic_mapping:
    orders: orders-staging
    payments: payments-staging
    users: users-staging
  consumer_group_strategy: skip
  max_concurrent_partitions: 4
```
