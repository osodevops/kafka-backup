# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.32.2] - 2026-12-31

### Fixed
- **A restore into a cluster without the topics failed with `DescribeConfigs failed for 2/<topic>: error_code=3 message=`** ([strimzi-backup-operator#88](https://github.com/osodevops/strimzi-backup-operator/issues/88)), or with `Partition 0 not available for topic <topic>`. With `create_topics: false` (the default) the error now lists the topics that are missing and names the option that creates them. What is restored is unchanged.

## [0.32.1] - 2026-12-30

### Added
- **`kafka-backup read` prints the messages in a backup** without a Kafka cluster ([#193](https://github.com/osodevops/kafka-backup/issues/193)): from any storage backend (`--config`, or `--path` with `--backup-id`), or from segment files (`kafka-backup read segment-*.bin.zst`). Messages are selected by topic, partition, offset, time, key or value, and printed as text or as one JSON object per line. Only the segments that can hold a match are read, in chunks of about 16 MB. The offset-tracking headers are shown as numbers. See [Read Command](docs/configuration.md#read-command).

## [0.32.0] - 2026-12-30

### Fixed
- **The memory of a restore grew with the number of records until it ran out** ([#274](https://github.com/osodevops/kafka-backup/issues/274), [#197](https://github.com/osodevops/kafka-backup/issues/197)). Two causes:
  - The offset mapping kept one entry per restored record. It now keeps runs of consecutive offsets, so a partition without gaps in its offsets needs a handful of entries however many records it has. Lookups are as exact as before, for every kind of gap.
  - Every segment was downloaded, decompressed and decoded as a whole. Restores, `validate-restore`, the header preflight and the registry preflight now decode a segment in chunks of about 16 MB, and zstd segments are decompressed as they are read. A restore that stops inside a segment resumes inside it, as before.
- A segment whose data ends before the number of records in its header is now an error. It was read as a shorter segment.
- A registry restore that was started right after another one had finished in the same process could fail with `Another registry restore is using this checkpoint`.

### Changed
- `offset_report` files hold runs (`source_start`, `target_start`, `len`) in `detailed_mappings` instead of one entry per record; the report of a 12 million record restore went from 914 MB to under 1 kB. Reports of earlier versions can still be read. Earlier versions cannot read the new ones. See the [three-phase restore guide](docs/Three_Phase_Restore_Guide.md).
- A failing `record_transform` or a record too large for the target topic stops a partition before anything of its chunk is produced, no longer before anything of its segment.
- **Breaking** (`kafka-backup-core`): `OffsetMapping::detailed_mappings` is a map of `OffsetRuns` (new, with `OffsetRun`) instead of `Vec<OffsetPair>`; `add_detailed`, `add_detailed_batch`, `detailed_mapping_count` and the lookups are unchanged. `OffsetMapping::get_nearest_offset_by_timestamp`, which nothing used, is removed.

### Added
- `kafka-backup-core`: `segment::SegmentStream` reads the records of a segment in chunks, and `SegmentReader::open_streaming` decompresses a zstd segment as it is read.

## [0.31.4] - 2026-12-30

### Added
- **The backup ID can be given on the command line or in the environment** ([#194](https://github.com/osodevops/kafka-backup/issues/194)). Every command that reads a configuration file takes `--backup-id`, which wins over `backup_id` in the file. The `BACKUP_ID` environment variable is used when neither the flag nor the file has one, so one configuration can serve many backups. It also stands in for `--backup-id` next to `--path`. The variable never overrides the file: strimzi-backup-operator sets it in every job, also where the configuration names the backup set to continue. See [Backup ID](docs/configuration.md#backup-id).

### Changed
- `describe`, `validate`, `prune` and `status` accept `--backup-id` together with `--config`; this was a usage error.

## [0.31.3] - 2026-12-30

### Fixed
- **`MessageCountCheck` failed for compacted topics that had lost nothing** ([#288](https://github.com/osodevops/kafka-backup/issues/288)). Kafka goes on removing superseded records after a backup or a restore, so the cluster holds fewer records than the archive. When a topic with `cleanup.policy=compact` is short, the check now compares the latest archived value of every key: it passes if the cluster has all of them (or newer ones), and fails if keys are missing or hold an outdated value, for example because a restore lost its last records. The counts are reported unchanged, with the result of the comparison in a new `compaction` object per partition, in the CLI output and in the PDF evidence. See [Compacted topics](docs/restore_guide.md#compacted-topics).

## [0.31.2] - 2026-12-30

### Fixed
- **Consumer groups could be reset to the wrong offsets after restoring a topic that had itself been restored before it was backed up.** The offset mapping took each record's source offset from its first `x-original-offset` header. Such a topic already carries the header of the earlier restore, so its records were mapped under offsets of an older generation: a group could be moved past records it had not read, or back to ones it had. The mapping (`offset_report`, `reset_consumer_offsets`, `auto_consumer_groups`, `three-phase-restore`) now always uses the offset stored in the archive. Existing backups are not affected; restore them again with this version to get a correct mapping. Found while investigating [#286](https://github.com/osodevops/kafka-backup/issues/286).
- **`include_original_offset_header: true` and `consumer_group_strategy: header-based` wrote the tracking headers twice**, once from the archive and once from the restore ([#286](https://github.com/osodevops/kafka-backup/issues/286)). Every restored record now has exactly one `x-original-offset`, `x-original-timestamp` and `x-source-partition`. A restore that an earlier version was interrupted in can still be resumed.

### Changed
- The documentation and the restore log state that the tracking header values are binary little-endian integers, which most Kafka UIs show as blank text.

## [0.31.1] - 2026-12-30

### Fixed
- **`show-offset-mapping`, `offset-reset plan` and `describe` printed misaligned tables** when a topic name, group or backup ID was longer than the fixed column width ([#285](https://github.com/osodevops/kafka-backup/issues/285)). The tables are now sized to their longest entry, up to Kafka's 249-character topic names, and names are never cut. The `json`, `yaml` and `csv` formats are unchanged; use those for scripts.

### Security
- Require `serde_json` 1.0.157, which fixes RUSTSEC-2026-0650 (stack overflow while parsing a `Value` from untrusted input), RUSTSEC-2026-0649 and RUSTSEC-2026-0659.

## [0.31.0] - 2026-12-03

### Fixed
- **Backup and restore failed against Redpanda releases with older Kafka API versions** with `early eof` on the first request. The client sent fixed request versions (Produce 8, Metadata 9, ListOffsets 5); a broker that does not take a version closes the connection. Redpanda 24.2 and 25.1, for example, advertise Produce `0..7`, Metadata `0..8` and ListOffsets `0..4`, so every backup and every restore failed there, and `connection.produce_api_version: 7` only helped the Produce request. The client now sends ApiVersions after every connect, SASL authentication and reconnect, and uses for each API the highest version both sides have. `connection.produce_api_version` still wins when set and is no longer needed for Redpanda ([#284](https://github.com/osodevops/kafka-backup/pull/284)).
- A topic deleted while a backup cycle runs no longer fails the cycle when it was selected by a pattern (or with `on_missing_topic: warn`), and reading the offsets of a partition that is gone stops after three metadata refreshes instead of twenty.
- With hundreds of topics a continuous backup cycle spent most of its time saving the manifest once per topic. The topic metadata is now published once per process, and again only when a topic's partition count, replication factor or topic ID changes.

### Added
- **Hourly folders** (`backup.hourly_folders`, `restore.hourly_folders`): a continuous backup writes every UTC hour into its own folder with its own manifest; a start opens a full folder read from the earliest offsets; `continuous: false` makes a one-shot full backup into `<time>.full`. A restore reads the chain of folders for its restore point. See [Hourly folders](docs/configuration.md#hourly-folders).
- **Deleted and re-created topics.** The manifest keeps one entry per topic incarnation (`topic_id` from Metadata v12, `first_seen`, `deleted_at`) and segment keys carry the topic ID, so a topic created again under the same name is backed up from its first offset without touching the deleted one's segments. See [Deleted and re-created topics](docs/configuration.md#deleted-and-re-created-topics).
- `backup.max_save_age_secs` ends a backup with an error when no manifest save has succeeded for that long, and `kafka_backup_last_manifest_save_timestamp_seconds` exposes the time of the last one.

### Changed
- **A restore no longer brings back a topic the backup found deleted at or before the restore point** (`restore.time_window_end`, else now). The restore logs a warning that names the topic and when it was found deleted; set `time_window_end` to a time before that to restore it. Backups written before 0.31.0 record no deletions and restore as before.
- New segments are stored under `topics/<topic>/<topic_id>/partition=<n>/` when the broker reports a topic ID. Existing segments keep their keys and backup sets written by earlier versions are continued and restored unchanged; versions before 0.31.0 can restore the new layout, because the manifest names every segment key.
- Every connect sends one more request (ApiVersions). A custom mock broker or proxy in front of Kafka has to answer it.
- **Breaking** (`kafka-backup-core`): new public fields on `BackupManifest` (`folder`, `complete`, `complete_at`), `TopicBackup` (`topic_id`, `first_seen`, `deleted_at`), `SegmentMetadata` (`restore_from_offset`), `BackupOptions` (`hourly_folders`, `max_save_age_secs`), `RestoreOptions` (`hourly_folders`), `TopicMetadata` (`topic_id`), `PartitionPrunePlan` (`topic_id`) and `PrometheusMetrics`. Code that builds these as struct literals must add the fields.

## [0.30.3] - 2026-11-24

### Security
- Upgrade SQLx to 0.9.1 and require `libsqlite3-sys >=0.39.1` (bundled SQLite 3.54.1), fixing RUSTSEC-2026-0459 in checkpoint databases. The direct minimum also protects consumers whose lockfile already contains an older SQLite version. Existing checkpoint schemas and backup archives are unchanged.
- Upgrade ZIP to 9.8.2, removing the six RustSec advisories affecting ZIP 2.6.1. The registry restore continues reading central-directory entries without extraction or AES support.
- Refresh compatible dependencies and require patched Tokio, URL, Zstandard and root-certificate releases. The committed dependency graph has no RustSec vulnerabilities or unsoundness findings.
- Make dependency audits block CI and release publication; verify the linked SQLite runtime includes the WAL security fix.

## [0.30.2] - 2026-11-20

### Fixed
- Include expected, observed, signed delta, percentage and outcome for every selected topic and partition in validation JSON, CLI output and paginated PDF evidence (kafka-backup-operator#117). Report scan bounds, completion and errors; unknown counts remain null rather than implying zero. Preserve aggregate and legacy discrepancy fields, and per-partition threshold semantics.
- Wrap PDF text and continue onto new pages instead of truncating check details or dropping content at the page boundary. Include page numbers and render the integrity footer.

## [0.30.1] - 2026-11-20

### Fixed
- **A restore that creates its topics could fail on Confluent Cloud** with `Broker returned error code 3: ListOffsets error for <topic>:<partition>`. The cluster lists a new topic's partitions a few seconds before every partition leader serves them, and the restore read the partitions' offsets in that gap; the affected topics were not restored and the command exited with an error. The restore now waits, for up to 30 seconds per partition, until each new partition's leader answers. Found while running the Schema Registry acceptance test of [#262](https://github.com/osodevops/kafka-backup/issues/262) against Confluent Cloud, where it failed 3 runs out of 3 before the fix and none after.

### Added
- `tests/schema-registry-test-infra/confluent-cloud.sh`: the Schema Registry acceptance test for Confluent Cloud (scenarios 8 to 11 of [#262](https://github.com/osodevops/kafka-backup/issues/262)), run by hand against three non-production environments. The test clients accept Confluent Cloud API keys.

## [0.30.0] - 2026-11-19

### Added
- **Schema Registry backup and restore with original schema IDs** ([#262](https://github.com/osodevops/kafka-backup/issues/262)). A Confluent Schema Registry, self-managed or Confluent Cloud, is snapshotted next to the topic data and restored before the records, so every restored record still resolves to its schema under its original schema ID. This is the implementation from Kafka Backup Enterprise, now part of the open-source tool with no licence check. See [docs/schema-registry.md](docs/schema-registry.md).
  - A new top-level `schema_registry` section: `url`; `auth` (`none`, `basic` including a Confluent Cloud API key and secret, `mtls`, or `oauth` with a provider from `oauth.providers`); `tls.ca_cert`; `connection` (timeout, retries, backoff, rate limit); `backup`; `restore`.
  - **Backup.** Subjects are selected with include and exclude globs, all versions or only the latest. For each version: the schema and its type (Avro, JSON Schema, Protobuf), its original ID and version number, its references with exact versions, and `metadata` and `ruleSet` verbatim. Soft-deleted subjects and versions, and referenced schemas outside the filter, are captured by default. Schema contexts are supported. Global, per-context and per-subject compatibility and mode are captured. The snapshot is stored under `{backup_id}/schema-registry/` with a manifest that holds a SHA-256 for every object, and a completeness marker.
  - The registry is snapshotted with every one-shot backup (also when the topic data backup failed), and at start, every `schema_registry.backup.snapshot_interval` (default 15m) and at shutdown of a continuous backup. `backup --schema-only` snapshots it without connecting to Kafka.
  - **Restore.** `restore` and `three-phase-restore` restore the registry before the records; any registry failure stops the command before a record is produced. `restore --schema-only` restores the registry on its own.
    - `strategy: preserve_ids` (default) needs an empty target: the registry and each context are put in IMPORT mode, every version is registered with its original ID and version number, compatibility and modes are restored. A rerun against a target that already holds the backup changes nothing.
    - `strategy: into_existing` is for a populated target: the same ID with an identical schema is skipped, a free ID and version is imported under subject-level IMPORT, and an ID or version held by a different schema is a conflict. Conflicts fail the restore before anything is changed. With `rewrite_ids: true` a conflicting schema is registered under a new ID and the IDs in the restored records are rewritten through `restore.rewrite_schema_ids`, limited to the restored topics, on the 1:1 and the repartitioning path.
    - An existing version is never overwritten. Versions are registered in reference order at version level, ties broken by original ID. Soft-deleted versions are restored with their IDs and soft-deleted again (`restore_soft_deleted`). `subject_mapping` renames subjects, in references too. `max_schema_versions` fails a restore that would exceed the target's version limit before any change.
    - **Mode guard.** The target's previous global, context and subject modes are put back after success, after a failure and after cancellation (Ctrl-C or SIGTERM). A mode that someone else changed while the restore ran is left as they set it and listed in the report.
    - After the restore, every restored (subject, version) is checked for its ID, schema, references and deleted state, and subject compatibility and mode are checked against the backup (`verify`). A target that dropped or changed `metadata` or `ruleSet` is reported as a warning.
    - A JSON report is written to `{backup_id}/restore/schema-registry-report.json` (`schema-registry-report.dry-run.json` for a dry run), on failure too.
  - **Dry run.** `validate-restore` shows what would be registered, skipped, rewritten or in conflict, includes it in its JSON and YAML output under `schema_registry`, and fails on a conflict. `validate-restore --schema-only` shows the plan without Kafka. Neither changes the registry or writes a report. `restore.dry_run` or `schema_registry.restore.dry_run` makes the whole `restore` a dry run.
  - **OAuth for the registry.** `auth: { type: oauth, provider, target_sr_cluster, identity_pool_id }` sends a bearer token and Confluent Cloud's `target-sr-cluster` and `Confluent-Identity-Pool-Id` headers. The registry client uses the same token cache as every Kafka cluster bound to the provider, so one token request serves both; a 401 fetches a new token once. This completes the Schema Registry part of [#261](https://github.com/osodevops/kafka-backup/issues/261).
- **Apicurio Registry backup and restore** (Apicurio Registry 2.x with API v2, and 3.x with API v3), and restores between Apicurio and Confluent Schema Registry. Also from Kafka Backup Enterprise, with no licence check. See [docs/apicurio-registry.md](docs/apicurio-registry.md).
  - A new top-level `apicurio_registry` section: `url`, `api_version` (`v3` or `v2`, never guessed), `auth` (`none`, `basic`, `mtls`, `oidc` client credentials), `tls.ca_cert`, `connection`, and `backup` (groups and artifacts by include and exclude globs, all or latest versions, referenced artifacts, the registry's export archive, `fail_on_partial`, `snapshot_interval`).
  - **Backup.** Every version with its content, type, state, original global ID and content ID and a content checksum; references with exact versions; names, descriptions and labels; rules at the global, group and artifact level; and the registry's own export archive. Stored under `{backup_id}/apicurio-registry/` with a manifest of checksums and a completeness marker, taken when the Confluent snapshot is (one-shot, continuous on an interval, `backup --schema-only`). One registry failing does not stop the other from being snapshotted.
  - **Restore**, through a new top-level `registry_restore` section, before the records in `restore` and `three-phase-restore`, or alone with `restore --schema-only`:
    - `id_policy: preserve` (default) imports the export archive into an empty target of the same API generation, so every version keeps its global ID and content ID. Every coordinate, ID, content, reference and state is then verified through the target's API.
    - `id_policy: rewrite` registers versions through the normal API, for a target that already has artifacts, a filtered restore, or between API generations, and rewrites the identifiers inside the restored records. An existing version is reused only after it was checked; nothing is overwritten.
    - `source` / `destination` restore an Apicurio snapshot into Confluent Schema Registry or a Confluent snapshot into Apicurio. `coordinates` maps subjects and artifacts.
    - `serializers` tells the restore how each topic's keys and values are framed: Apicurio global or content ID in a 4- or 8-byte prefix or in a header, Confluent-compatible framing with Apicurio identifiers, Confluent numeric IDs, Confluent GUID headers, or raw. Protobuf message indexes and type references are converted. Nothing is inferred from a magic byte.
    - Records are checked twice, before the registry is changed and again with the IDs the target assigned, so an unknown identifier, an ID that does not fit the target framing or a malformed frame stops the restore before a record is produced. The rewrite works on the 1:1 and the repartitioning path.
    - Progress is journalled beside `restore.checkpoint_state` (or under `.kafka-backup/registry-restore/`); rerunning an interrupted restore reconciles what was written and registers nothing twice. Ctrl-C and SIGTERM stop it cleanly.
  - `validate-restore` prints the plan (registrations, framing conversions, settings changes, limits, conflicts) under `registry_restore` and fails on a conflict.
  - A Confluent-to-Confluent restore keeps using `schema_registry.restore`; `registry_restore` without an Apicurio side is refused with a message that says so. With both registry sections, each registry is restored from its own snapshot, and both restores are planned before either registry is changed.
- `kafka_backup_core::schema_registry`: `SchemaRegistryConfig`, `SchemaRegistryClient`, `SchemaRegistryBackup`, `SchemaRegistryRestore` (with `run_with_cancel`), the `snapshot` integrity checks, and `run::snapshot`, `run::restore` and `run::preview`, which are what the commands call. `kafka_backup_core::apicurio_registry` (client, backup, `snapshot`) and `kafka_backup_core::registry_restore` (the provider-neutral engine, snapshot model and record transform).
- `tests/schema-registry-test-infra`: a compose stack (two Kafka clusters, three registries), an end-to-end test that produces with the official Confluent serializers (Avro including a top-level `bytes` schema, JSON Schema, Protobuf with nested messages; tombstones, null keys, headers; lz4, zstd and gzip topics) and reads the restored records back with the official deserializers pointed only at the target registry, and `matrix.sh`, which runs it and the real-registry suite for Confluent Schema Registry 6.2.0, 7.6.0, 7.9.2, 8.1.1 and 8.3.1. The `Schema Registry E2E` workflow runs the same matrix on pull requests that touch this code.
- `tests/registry-restore-test-infra`: `cli-e2e.sh` backs up and restores a real Apicurio Registry through the CLI and compares the two registries version by version; `run.sh` restores between real registries with records produced and consumed by the released Confluent and Apicurio Java serializers (`tests/registry-serdes-oracle`); `matrix.py` lists the registry pairs. The `Registry restore E2E` workflow runs them for Apicurio 2.6.13.Final, 3.0.15, 3.1.7 and 3.3.3 with Confluent 7.6.0 and 8.3.1, and for all 81 ordered pairs of the nine registry versions on request.

### Changed
- `oauth::install` also attaches the provider's token cache to `schema_registry.auth` when its type is `oauth`, and fails before anything connects when that provider is not defined.
- `restore`, `three-phase-restore` and `validate-restore` read a `schema_registry` section. Configurations without one behave as before.
- **Breaking for Rust code**, hence the minor version: `Config` gains the public fields `schema_registry`, `apicurio_registry` and `registry_restore` (default `None`), which breaks struct literals, and `Error` gains the variant `SchemaRegistry`, which breaks exhaustive matches.

### Security
- Registry passwords, API secrets, client secrets and bearer tokens never appear in logs, `Debug` output or serialised configuration. The log-redaction test now runs a Schema Registry backup and restore with basic and bearer authentication, and an Apicurio backup with basic and OIDC authentication, including the failure paths, at TRACE.
- Only reads are retried (after a 429, a 5xx or a connection error). A write is sent once, because a failed write may still have been applied.
- A restore verifies the snapshot's completeness marker and every checksum before it touches the target, and refuses an incomplete or altered snapshot.

### Known limits
- Not verified against Confluent Cloud yet; tested against self-managed Confluent Schema Registry only. Reports are welcome on [#262](https://github.com/osodevops/kafka-backup/issues/262).
- Confluent Platform 6.2 cannot delete mode overrides, so a restore that needs a temporary IMPORT mode on a subject with an inherited mode is refused before any change. That covers `into_existing`. A `preserve_ids` restore into an empty 6.2 registry works.
- A restore process that is killed outright (SIGKILL) cannot put the modes back; the guide says how to recover.
- The DEK Registry, and running data contract rules (for example CSFLE) on restored records, are not supported. Subject ACLs and role bindings are not part of the snapshot.
- Apicurio: preserving IDs needs the same API generation on both sides and an empty target; nested Protobuf messages with native Apicurio framing are refused before any change; `registry_restore` does not support Confluent Cloud, and refuses a new Confluent registration that has a `ruleSet`.

### Migrating from Kafka Backup Enterprise
- Move `enterprise.schema_registry` to the top-level `schema_registry` section, and `enterprise.snapshot_interval` to `schema_registry.backup.snapshot_interval`. Backups written by Enterprise restore with this release.
- Unknown keys in the section are now errors. Removed keys: `connection.concurrent_requests` (it was not used), `restore.enabled` (use `schema_registry.enabled: false`), the restore strategy values `preserve` and `skip` (use `into_existing`), and the inline OAuth form in `auth` (`token_url`, `client_id`, `client_secret`, `scope`): define the client under `oauth.providers`, with `client_auth: post` to keep sending the credentials in the form body, and name it with `provider`. `mtls` needs both `client_cert` and `client_key`.
- A restore configuration with a `schema_registry` section and no `restore` subsection now restores the registry with the defaults. In Enterprise it did not.
- With `fail_on_partial: false` (the default) a failed registry snapshot no longer fails the `backup` command by itself: it is logged as an error and the snapshot is marked incomplete. Set `fail_on_partial: true` to fail the backup. `backup --schema-only` always fails.
- No licence is needed, and nothing exits with status 2.
- Move `enterprise.apicurio_registry` and `enterprise.registry_restore` to the top level. Removed keys: `apicurio_registry.restore` (use `registry_restore.id_policy` and `registry_restore.dry_run`), `apicurio_registry.storage_backend` and `connection.concurrent_requests` (they were not used). `registry_restore` with a Confluent source and a Confluent destination is no longer accepted: use `schema_registry.restore`.
- Not included: the DEK Registry and CSFLE, Confluent RBAC and authorization recovery, erasure, and the MSK migration.

## [0.29.0] - 2026-11-19

### Added
- **OAuth 2.0 / OIDC authentication for Kafka (SASL/OAUTHBEARER)** ([#261](https://github.com/osodevops/kafka-backup/issues/261)). Kafka Backup can connect to clusters that validate OAuth tokens, such as Confluent Cloud with identity pools or self-managed Kafka backed by Microsoft Entra ID, Okta or Keycloak, with no API key or long-lived password. This is the implementation from Kafka Backup Enterprise, now part of the open-source tool with no licence check. See [docs/oauth.md](docs/oauth.md).
  - Token providers are named under a new top-level `oauth.providers` section: `oidc_client_credentials` (`token_endpoint_url` or an OIDC `issuer` to discover it from, `client_secret_basic` or `client_secret_post`, `scope`, `audience`, extra form parameters, a private CA), `azure_managed_identity` (IMDS; system- or user-assigned), `azure_workload_identity` (AKS; the projected token file is re-read on every refresh) and `file` (a token kept fresh by another process; expiry from a second file or the JWT `exp` claim).
  - A cluster binds to a provider with `security.oauth: { provider, extensions }`. `source` and `target` bind independently, so backup and restore can run as different identities. `extensions` carries Confluent Cloud's `logicalCluster` and `identityPoolId` (a comma-separated list is allowed; leave it out for automatic pool mapping), checked against RFC 7628 before they are sent.
  - One token cache per provider, shared by every broker connection: a single request in flight, refresh at 80 % of the lifetime or 5 minutes before expiry (`oauth.cache`), the current token kept in use while the identity provider is unavailable, with exponential backoff and a last attempt before expiry. Every SASL handshake gets a token with at least 60 s left, so KIP-368 re-authentication happens in place without a reconnect. A broker `invalid_token` rejection drops the cached token.
  - Every command that connects to Kafka applies it: `backup`, `restore`, `three-phase-restore`, `validate-restore`, `snapshot-groups` and `validation run` (which takes `oauth` in its own configuration file).
  - Metric `kafka_backup_oauth_token_requests_total{provider,kind,outcome}` on the metrics endpoint of `backup`, `restore` and `three-phase-restore`.
  - A token the cluster refuses is reported with the provider's name and the likely causes: wrong issuer (for example an Entra v1 token), wrong audience, or no matching identity pool.
- `--config <yaml>` and `--cluster source|target` on `offset-reset execute`, `offset-reset-bulk` and `offset-rollback snapshot | rollback | verify`. The cluster's bootstrap servers and its whole `security:` block (TLS files, SASL credentials, GSSAPI, OAuth) come from a backup or restore configuration file; an explicit `--bootstrap-servers` still overrides the file's list. This is how these commands reach an OAUTHBEARER cluster.
- `kafka_backup_core::oauth`: `install` / `install_cluster`, the `OauthTokenProvider` trait, `TokenCache`, `OauthBearerPlugin`, `ProviderRegistry`, and `RegistryOauth`, which adds a bearer token and Confluent Cloud's `target-sr-cluster` / `Confluent-Identity-Pool-Id` headers to a Schema Registry request from the same cache. No command uses `RegistryOauth` yet: Schema Registry backup is [#262](https://github.com/osodevops/kafka-backup/issues/262).
- `tests/sasl-oauth-test-infra/docker-compose-oauth-idp.yml`: an identity provider that signs real JWTs and a Kafka 4.x broker that validates them against its JWKS, issuer and audience and forces re-authentication every 60 s, for the `#[ignore]` suite `oauth_real_broker`.

### Changed
- `security.oauth` is now the provider binding. It was rejected as an unknown key, with a hint naming Kafka Backup Enterprise. Unknown keys inside `security.oauth` and anywhere under `oauth` are errors.
- `sasl_mechanism: OAUTHBEARER` without a binding fails before anything connects with "`<cluster>.security.sasl_mechanism is OAUTHBEARER but <cluster>.security.oauth is not set`". It used to fail with "SASL OAUTHBEARER requires Kafka Backup Enterprise". `--sasl-mechanism OAUTHBEARER` on the offset commands, without `--config`, says to use `--config`.
- `validation run` expands `${ENV_VAR}` references in its configuration file, as every other command does, and installs the GSSAPI plugin for a target that uses Kerberos. An unset variable becomes an empty string, with a warning.
- **Breaking for Rust code that builds these with a struct literal**, hence the minor version: `Config` and `ValidationConfig` gain the public field `oauth` (default `None`), and `SecurityConfig` gains `oauth` (default `None`; use `..Default::default()`). The text of the constants `OAUTHBEARER_REQUIRES_PLUGIN` and `OAUTH_SETTINGS_HINT` changed.

### Security
- Client secrets and tokens never appear in logs, `Debug` output or serialised configuration (they are shown as `***`), and error text from the identity provider is scrubbed of secrets and JWT-shaped strings. A test runs every provider at TRACE, including the failure paths, and checks every captured line.
- Identity-provider calls use `https://` only, unless the host is localhost or `allow_insecure_http` is set. Redirects are not followed. Requests time out after 15 s (5 s to connect) and are retried three times on 429, 5xx and connection errors, honouring `Retry-After`.
- OAUTHBEARER over `SASL_PLAINTEXT` logs a warning, because bearer tokens then cross the network unencrypted.

### Migrating from Kafka Backup Enterprise
- Move `enterprise.oauth.providers` and `enterprise.oauth.cache` to the top-level `oauth` section, and each `enterprise.oauth.kafka.<cluster>` entry to `<cluster>.security.oauth`. Provider settings are unchanged.
- The metric `kafka_backup_enterprise_oauth_token_requests_total` is now `kafka_backup_oauth_token_requests_total`.
- No licence is needed, and OAuth no longer exits with status 2.
- Not included: MSK IAM (also OAUTHBEARER, but with SigV4-signed tokens) and Schema Registry authentication (#262).

## [0.28.1] - 2026-11-17

### Fixed
- Count visible records in `MessageCountCheck` with a bounded read-committed scan rather than subtracting offsets, which include compaction holes and transaction markers (kafka-backup-operator#114). Fail incomplete scans instead of reporting an exact count.
- Count overlapping legacy segments once and apply record-level PITR and record filters in dry-run and validation expectations, using the same selection rules as replay. Disjoint full segments retain the metadata fast path.

## [0.28.0] - 2026-11-10

### Fixed
- Retry empty Fetch responses below the captured backup end instead of silently completing with unread records ([#256](https://github.com/osodevops/kafka-backup/issues/256), based on [#250](https://github.com/osodevops/kafka-backup/pull/250)). The default 30-second no-progress budget includes backoff and subsequent RPCs, resets on offset progress including retention recovery, and preserves buffered records and durable checkpoints on expiry. Zero now fails immediately on the first stalled response.
- Keep records, checkpoint coverage and transaction skip counters inside the captured exclusive end even when new data arrives during a retry.
- Close connections when an RPC is cancelled or fails, preventing reuse of partially consumed Kafka frames. Cancellation while waiting for the connection mutex leaves the active request intact.

### Added
- `backup.empty_fetch_retry_secs` (0–3600) and `source.connection.fetch_max_wait_ms` (0–30000, default 500). These public Rust struct fields require downstream literal updates, hence the minor version bump. Kafka with KIP-1018 uses broker `remote.fetch.max.wait.ms` for remote reads independently of the client Fetch wait.

## [0.27.3] - 2026-11-07

### Fixed
- Restore performance metrics now count key plus value bytes after acknowledgement on the standard and repartitioned paths, including checkpoint-tail reconciliation ([#251](https://github.com/osodevops/kafka-backup/issues/251)). Filters and transforms are accounted for using the restored payload; failed batches do not add bytes.
- Restore's final log summary uses its restore counters, with exact payload bytes, bytes/s, MiB/s, segments read and errors. It no longer shows unmeasured backup-only compression and write latencies. Small restores show their byte count even below 1 MiB. Dry runs do not print a performance summary for work they only planned. Backup summaries and Prometheus metric names and semantics are unchanged.

## [0.27.2] - 2026-11-07

### Fixed
- Release Apple Silicon binaries on the supported `macos-15` runner. GitHub
  retired `macos-14`, which blocked the 0.27.1 release before publishing any
  engine image. This release includes its zero-valued backup error counters;
  no backup/restore behavior changed after 0.27.1.

## [0.27.1] - 2026-11-07

### Fixed
- Backup Prometheus error counters are initialized to zero for the configured
  `backup_id` and every known `error_type` before the first HTTP scrape and
  before the engine connects to Kafka. Healthy backups now publish
  `kafka_backup_errors_total` without waiting for an error. Reinitializing a
  shared registry preserves existing counts and labels remain unchanged
  ([strimzi-backup-operator#79](https://github.com/osodevops/strimzi-backup-operator/issues/79)).

## [0.27.0] - 2026-11-04

### Added
- Backup rate limits: `backup.rate_limit_records_per_sec` and `backup.rate_limit_bytes_per_sec`. Like the restore limits they are one token bucket each, shared by every partition, so they cap the backup's total rate; bytes are counted as each record's encoded size, as for restores. The limit is an average: the next fetch waits until the previous one fits the rate. A graceful shutdown interrupts the wait. These keys used to be ignored with an "unknown config key" warning, and the operator's `KafkaBackup.spec.rateLimiting` had nothing to map to ([kafka-backup-operator#81](https://github.com/osodevops/kafka-backup-operator/issues/81)).

### Changed
- `BackupOptions` gains the public fields `rate_limit_records_per_sec` and `rate_limit_bytes_per_sec` (default `None`). Code that builds `BackupOptions` with a struct literal must set them or use `..Default::default()`.

## [0.26.2] - 2026-11-04

### Security
- Validation evidence reports no longer contain storage credentials. The CLI recorded the
  report's `backup.storage_backend` as `format!("{:?}", config.storage)`, which printed the
  storage config with its secrets: the S3 access and secret keys, the Azure account key,
  SAS token or client secret. They ended up in plaintext in the stored JSON and PDF of every
  `kafka-backup validation run`, inside the signed payload. The field now holds a
  credential-free location such as `azure://account/container/prefix` or
  `s3://bucket/prefix (endpoint https://...)`. Reports written by earlier versions still
  contain the credentials that were in the validation config: treat any such credential
  whose reports were stored or shared as exposed and rotate it. Re-writing an old report
  is not possible without breaking its signature.
- `StorageBackendConfig`'s `Debug` output redacts credentials (`<redacted>`), including a
  userinfo or query string in `endpoint`, so `{:?}` of a storage config is safe in logs and
  reports in every consumer of the crate.

### Added
- `StorageBackendConfig::describe()`: a credential-free description of the storage location.

## [0.26.1] - 2026-11-03

### Fixed
- Requests are now flushed after they are written. Over TLS, a write could report
  success with the last bytes of a request still in the TLS buffer when the socket
  was momentarily full. The broker then waited for the rest of the request and the
  client for the response, so large restore batches hung until the 60-second
  response timeout and retries could hang the same way
  ([#242](https://github.com/osodevops/kafka-backup/issues/242)).
- The restore offset report is streamed to its file instead of being built in memory first. It holds one entry per restored record, so a restore of 60 million records needed over 7 GB on top of the mapping itself, and an operator with less was killed right after the data had loaded, before consumer group offsets were applied. The report is now compact JSON rather than pretty-printed ([#244](https://github.com/osodevops/kafka-backup/issues/244)).
- The restore offset report is replaced atomically: it is streamed into a temporary file in the same directory, which is synced and then renamed over the report path, and the directory is created if it is missing. A failed or interrupted write no longer leaves a truncated report for a later offset reset to read, and the previous report stays in place.

## [0.26.0] - 2026-11-03

### Added
- `connection.produce_api_version` sets the Produce API version the client sends (`7` or `8`, unset keeps 8). Redpanda advertises Produce `0..7` and drops the connection on version 8, so restoring to Redpanda needs `produce_api_version: 7`; without it every topic fails with `early eof` ([#240](https://github.com/osodevops/kafka-backup/issues/240)). Versions below 7 are rejected at validation: every batch this client produces is zstd-compressed, which brokers accept from version 7 (`UNSUPPORTED_COMPRESSION_TYPE` otherwise). The client does not negotiate API versions yet; this is the override until it does.
- A Produce request whose connection the broker drops while the client sends version 8 now reports that in the error and names `connection.produce_api_version: 7`, instead of a bare `early eof`. The error variant and kind are unchanged, so connection-loss retries behave as before.

### Changed
- **Breaking** (`kafka-backup-core`): `ConnectionConfig` gains the public field `produce_api_version: Option<i16>`. Code that builds it as a struct literal must add the field (`None` keeps the previous behaviour); `..Default::default()` users are unaffected.

## [0.25.2] - 2026-10-14

### Security

- Require rustls 0.23.46 and update the locked h2 and quinn-proto dependencies for their published security advisories. Includes the batched offset leader retry fix from 0.25.1.

## [0.25.1] - 2026-10-14

### Fixed
- Batched earliest/latest and latest-only offset queries now refresh metadata
  and retry with bounded backoff when a partition leader is not available or
  has moved. This prevents a restore checkpoint baseline from failing directly
  after target topic creation. Authorisation and other permanent errors still
  fail immediately; successful partial responses are never checkpointed.

## [0.25.0] - 2026-10-13

Backups of transactional topics now read committed by default (a behaviour
change: aborted records and transaction markers are no longer archived or
restored). Backup checkpoints can no longer run ahead of the data actually
stored, and three-phase restores resume consumer groups on the next restored
record across offset gaps instead of overshooting. Restores are idempotent by
default (retries and lost responses no longer duplicate batches) and keep
durable, resumable checkpoints. Topic configs restore into Kafka 4.x and
Confluent Cloud, skipping what the target rejects. SASL gains the
OAUTHBEARER mechanism core and KIP-368 re-authentication fixes; the OAuth
token providers ship in Kafka Backup Enterprise. Also: Azure SAS,
managed-identity and emulator fixes, restore metrics and progress events,
logs on stderr (`--log-format json`), and Kafka's `SCRAM-SHA-256` /
`SCRAM-SHA-512` spellings.

### Upgrade notes
- **`backup.isolation_level` defaults to `read_committed`.** Set
  `read_uncommitted` to keep the previous behaviour byte for byte. A backup
  set continued after the upgrade reads committed from then on (a warning
  says the set mixes both); alert on `kafka_backup_lso_lag` for hanging
  transactions.
- **One-time re-read after upgrading.** A partition whose `offsets.db`
  checkpoint is ahead of the manifest re-reads from the manifest's reach + 1
  on the first run (with a warning); if retention already deleted those
  offsets, a `resume_beyond_durable` gap is recorded.
- **Backups resume from the manifest without `offset_storage`.** Re-running
  a backup with an existing `backup_id` continues incrementally instead of
  starting over.
- **Restore rate limits are restore-wide.** `rate_limit_records_per_sec`
  was applied per partition; it is now one budget shared by every partition
  and repartitioning writer, so multiply a tuned value by
  `max_concurrent_partitions` to keep the same throughput.
  `rate_limit_bytes_per_sec`, which was ignored, now applies the same way.
- **`restore.produce_acks` must be `-1` with the idempotent producer**, which
  is now the default. Set `restore.idempotent_producer: false` to use `0` or
  `1`.
- **Logs go to stderr.** stdout carries only command output; use
  `--log-format json` for structured logs.
- Unknown keys under `source.security` / `target.security` are now errors.
- From 0.23.x: `rewrite_schema_ids` now fails on a truncated or unmapped
  schema ID frame (as 0.24 did); set `schema_id_rewrite_strict: false` or
  narrow `schema_id_rewrite_topics` for topics with raw keys or values.
  Interrupted 0.23 and 0.24 restores resume from their checkpoints.
- **Library API (semver minor):** new public fields on manifest, config and
  report structs break struct-literal construction, `FetchResponse` and
  `SaslMechanism` are now `#[non_exhaustive]`, and fetch / offset calls take
  an `IsolationLevel`. See Changed and API below.

### Fixed
- Reading a partition's offsets (ListOffsets) retries while the leader is
  not ready (NOT_LEADER_OR_FOLLOWER, LEADER_NOT_AVAILABLE, or no leader yet
  in metadata), with the same bounded backoff as produce. A restore reads the
  high watermarks of topics it has just created, and failed the topic when a
  leader had not been elected yet.
- **Restore checkpoints written by 0.23.x resume again.** The checkpoint is
  keyed by a hash of the restore options. 0.24.0 changed how it is computed
  (sorted JSON objects, so a map with two or more entries such as
  `topic_mapping`, `partition_mapping`, `repartitioning`,
  `schema_id_mapping` or `topic_config_overrides` no longer changes the hash
  from run to run), which made an interrupted 0.23 restore start over after
  an upgrade. A checkpoint now resumes when it carries the 0.24 hash or,
  without a record transform, the 0.23 one; it is saved with the 0.24 hash
  from then on. Every option added in this release is left out of both at
  its default. Maps in serialized restore options are sorted by key.
- **Transactional topics were restored with their aborted records and their
  transaction markers.** Backups read uncommitted: every record of an
  aborted transaction was archived, and so was every COMMIT/ABORT marker,
  which a restore then produced as an ordinary record (key `00 00 00 00` or
  `00 00 00 01`, value `00 00 00 00 00 00`). A topic with 216 committed
  records, 72 aborted records and 72 markers came back as 360 records, and
  consumer groups committed at or after a marker resumed on an aborted
  record. Backups now read committed by default (see Changed): the restored
  topic is what a `read_committed` consumer of the source sees, and groups
  resume on the next committed record.
- **Backup checkpoints could run ahead of the data actually backed up.**
  The partition loop checkpointed each fetch as soon as its records reached
  the in-memory segment buffer, before the segment was uploaded or listed in
  a saved manifest. A crash, an upload failure, a fetch error, or a graceful
  shutdown (which neither waited for partitions nor saved the manifest
  before syncing `offsets.db`) could leave the checkpoint past records the
  backup never stored, and the next run skipped them silently. Now:
  - a partition's checkpoint is only set after the manifest save that lists
    its data, and `offsets.db` is only uploaded after that manifest;
  - a run resumes from the manifest (its reach + 1), beyond every listed
    segment, so no listed segment object is ever rewritten (a resume could
    previously rewrite `segment-{start}` with different boundaries while the
    manifest kept the old entry);
  - on a fetch error the records already fetched are written as a final
    segment before the error is returned;
  - on SIGTERM / Ctrl-C every partition stops fetching, writes its buffer
    and records it within the new `backup.shutdown_grace_secs` (default 30),
    and the manifest is saved before the checkpoints and job status;
  - writing a segment key the manifest already lists fails loudly.
- The filesystem storage backend writes objects atomically (a temporary
  file in the same directory, fsynced, then renamed into place). It used to
  truncate the target first, so a crash mid-write could leave an empty
  `manifest.json`, which the next run overwrote with only its own segments.
  Leftover temporary files are ignored by listings.
- A backup run whose stored `manifest.json` is unparseable now fails with a
  clear error instead of overwriting it (which orphaned every listed
  segment).
- The stored `offsets.db` is preferred over a non-empty local database file
  (which could be a stale leftover ahead of storage). A stale SQLite WAL is
  never replayed onto the loaded copy.
- Restore no longer produces a source offset twice when a manifest written
  by an older version lists overlapping segments.
- `validate --deep` verifies each segment's SHA-256 against the manifest,
  and record-count, offset, checksum and size mismatches now fail the run
  (exit status 1) instead of only being listed.
- Three-phase restore no longer resumes consumer groups past records they
  have not consumed when the restored source offsets have gaps. A committed
  offset with no exact match in the offset mapping was translated as
  "nearest lower restored record + the difference", which overshoots after any
  gap: compaction holes, records dropped by a record filter, transaction
  markers, aborted records. Groups committed inside or after a gap skipped
  records, and a group at the high watermark after a dropped tail was
  committed past the target's log end.
  `OffsetMapping::lookup_target_offset` now returns the target offset of the
  first restored record at or after the committed offset, or one past the
  last restored record. This is exact for every kind of gap. With duplicate
  source offsets (a resumed restore) the earliest copy is used.
- The restore engine no longer writes offset-mapping entries for records a
  record filter dropped. The lookup no longer needs them, and an entry for a
  dropped tail record put the end-of-log answer one past the log end.

- KIP-368 re-authentication tasks no longer pile up across reconnects.
  Each connection carries a generation. A re-auth task exits when its
  connection has been replaced, never re-authenticates or drops a newer
  one, and is aborted when its connection is dropped. There is at most one
  task per live connection. Before this fix, each reconnect left the
  previous task running against the new connection.
- A re-auth the broker rejects is pinned by a test to retire the
  connection, so the next request reconnects with a full SASL handshake.
  Example: "Cannot change principals during re-authentication".

- Azure: SAS tokens pasted as the portal prints them now work. Values such as
  `sig=...%2B...%3D` were passed on still percent-encoded and object_store
  encoded them again, so every request failed with 403. The token is now
  parsed with `object_store::azure::split_sas`, which decodes each value once.
  A malformed token is a configuration error.
- Azure: the YAML `client_id` is now passed to the managed-identity (IMDS)
  credential, so a user-assigned identity can be selected. Before, IMDS
  always used the system-assigned identity.
- Azure: the documented credential precedence now matches the code. The last
  step is IMDS managed identity; there is no Azure CLI or "environment"
  fallback.
- Filesystem backend: `put` writes to a temp file in the same directory,
  fsyncs it, renames it over the key and fsyncs the directory (best effort
  where directories cannot be fsynced). A crash or concurrent writer can no
  longer leave a truncated manifest, offset database or segment. Leftover
  temp files are never listed as keys.
- **`sasl_mechanism: SCRAM-SHA-512` (and `SCRAM-SHA-256`) was rejected.**
  The docs, the example configs and Kafka itself (`sasl.mechanism`) spell
  the SCRAM mechanisms `SCRAM-SHA-256` / `SCRAM-SHA-512`, but the YAML parser
  only accepted `SCRAM-SHA256` / `SCRAM-SHA512`, so a config copied from the
  docs failed with `unknown variant`. Both spellings are now accepted, in
  YAML and in `--sasl-mechanism` (which already accepted both, and now lists
  Kafka's names in its help and errors). Serialised configs keep the old
  spelling, so they still load in earlier releases.
- **Restore metrics were never recorded (#173).** `RestoreEngine` did not
  receive the Prometheus registry, so every `kafka_restore_*` series stayed
  empty during `restore` and `three-phase-restore`, and the progress channel
  (`RestoreEngine::progress_receiver`, used by the operator) never sent
  anything. Both the 1:1 and the repartition path now count produced records
  and bytes, completed partitions, errors (by type), the duration (by
  status) and progress (percentage, ETA, throughput), and send a
  `RestoreProgress` event once the totals are known, after the first batch,
  at most every 5 seconds while records flow, and at the end.
  `three-phase-restore` now serves `/metrics` like `restore` does.
- **CLI logs went to stdout (#188),** so `--format json` output was preceded
  by log lines and did not parse. All logs now go to stderr; stdout carries
  only command output. Text logs are coloured only when stderr is a
  terminal.
- **`restore.rewrite_schema_ids` did nothing for repartitioned topics** in
  0.23. The 1:1 path rewrote Confluent schema IDs, but the repartition
  (fan-out) path produced the source registry's IDs unchanged, so consumers
  of a repartitioned topic resolved the wrong schemas on the target. 0.24.0
  added a second, always-strict rewrite in front of partition selection;
  there is now one rewrite on both paths, with a topic scope, per-topic
  counts and `schema_id_rewrite_strict` (on by default, so 0.24's
  fail-on-unmapped behaviour is kept). A mapping to a schema ID that is not
  positive always fails.
- **One unsupported topic config failed the whole restore, after the topics
  were created.** Restoring a backup from Kafka 3.x or Confluent into Kafka
  4.x or Confluent Cloud sent every captured override in one
  IncrementalAlterConfigs request, and a key the target rejects
  (`message.format.version` on Kafka 4.x, `flush.ms` on Confluent Cloud)
  failed the request and stopped the restore. Now keys the target does not
  list (or lists read-only) are skipped, the rest is applied, and for a
  topic the broker rejects each key is checked on its own (`validate_only`)
  and the accepted ones applied. Skipped keys and the broker's messages are
  logged and listed in the restore report (`topic_configs_skipped`).
  `restore.unsupported_config_policy: fail` stops the restore instead,
  before any configuration is changed.
- `restore.rate_limit_bytes_per_sec` was validated but never applied. It
  now limits the restore's produce rate (see Changed).
- A produce batch whose records span more than ~24.8 days of timestamps is
  sent as several sub-batches; a retry after a lost connection resent the
  sub-batches the broker had already acknowledged, duplicating them. Each
  sub-batch is now encoded once and retried on its own with identical
  bytes.
- **Restore checkpoints could claim work that was never acknowledged, and
  a resume could duplicate or skip records.**
  - The checkpoint file was written with a plain `write` (a crash could
    leave it truncated) and only after each topic; `checkpoint_interval_secs`
    had no effect and `records_restored` / `bytes_restored` were never
    updated. It is now written atomically (temp file, fsync, rename,
    directory fsync), at `checkpoint_interval_secs`, after every topic and
    when the run stops, and its totals count acknowledged records.
  - The repartitioning path marked a segment complete as soon as its
    records were queued for the writers; a crash then skipped records that
    were never produced. A segment is now complete only once every one of
    its records was acknowledged.
  - `restore_topic` returned on the first failing partition while the
    others kept producing in the background (and kept updating the
    checkpoint after the error). A failing partition now stops its
    siblings after their in-flight batch and all are awaited, so the
    checkpoint holds exactly the acknowledged work; partition tasks are
    also aborted if the run itself is cancelled. On the repartition path a
    failing reader or writer stops the other writers the same way, also
    when a batch was waiting for the rate limit. (0.24.1 aborted the
    sibling tasks wherever they were, and checkpointed a repartitioned
    topic's segments only once the whole topic succeeded; segments are now
    completed one by one as their records are acknowledged.)
  - Resuming inside a partially restored segment re-produced the whole
    segment. Each source partition now records the source offset of its
    last acknowledged record and the target's high watermark after it; a
    resume skips acknowledged records, and verifies the records written
    after the last save (the high-watermark difference) record by record
    against the target before skipping them, so it writes no duplicates
    and misses nothing. A target changed by another writer (records that
    do not match, more extra records than the backup has left, or a high
    watermark below the recorded one) fails the resume with a clear error.
    A resume after a crash first waits out the interrupted run's in-flight
    window (`checkpoint_interval_secs` + `produce_timeout_ms` + 5 s after
    its last save). `purge_topics` is no longer applied again on resume.
  - #160: the checkpoint file is written as soon as the restore starts.

### Changed
- **New default: `backup.isolation_level: read_committed`.** Fetch and
  ListOffsets use isolation level 1, and fetched batches are filtered the
  way the Java consumer filters them, from the batch headers: records of
  aborted transactions are dropped and transaction markers are skipped.
  Each partition is read up to its last stable offset (LSO) instead of its
  high watermark, in snapshot mode too (the captured end is the LSO), so the
  records of a transaction still open — and anything written after them —
  are archived by a later run once it completes. Dropped offsets are inside
  the segments' covered ranges: they are not offset gaps and `validate` does
  not report them as holes.
  - **Opt-out:** `backup.isolation_level: read_uncommitted` keeps the
    previous behaviour byte for byte (aborted records and markers archived
    and restored, reads up to the high watermark).
  - **Existing backups are unaffected:** nothing stored is rewritten and
    restoring an older backup behaves as before. A backup set written before
    0.25 and continued by 0.25 reads committed from then on; the run logs a
    warning that the set mixes both. Set `read_uncommitted` to keep it
    uniform, or start a new `backup_id`.
  - **Hanging transactions:** an open transaction that never completes holds
    a partition's backup at its LSO. Alert on `kafka_backup_lso_lag` staying
    above 0 (example rule in docs/configuration.md, "Hanging transactions").
- **API (semver minor):** the isolation level is passed explicitly:
  `KafkaClient::fetch` / `get_offsets`, `PartitionLeaderRouter::fetch` /
  `get_offsets` / `batch_get_all_offsets` and
  `kafka::consumer_groups::offsets_for_times` take an `IsolationLevel`
  (timestamp lookups and restore-side reads of the target use
  `ReadUncommitted`). `FetchResponse` is `#[non_exhaustive]` and gains
  `last_stable_offset`, `control_records_skipped`,
  `aborted_records_dropped` and `skipped`. `BackupOptions` gains
  `isolation_level`; `BackupManifest` gains `isolation_level`;
  `SegmentMetadata` gains `control_records_skipped` /
  `aborted_records_dropped`; `PartitionBackup` gains
  `tail_control_records_skipped` / `tail_aborted_records_dropped` /
  `snapshot_end_offset` / `high_watermark_at_capture`. Struct literals must
  set them (`0` / `None`).
- **One-time re-read after upgrading.** On the first run, a partition whose
  `offsets.db` checkpoint (written by an older version) is ahead of the
  manifest logs a warning and re-reads from the manifest's reach + 1. If
  Kafka retention already deleted those offsets, an offset gap with the new
  reason `resume_beyond_durable` is recorded.
- The resume position comes from the manifest whether or not
  `offset_storage` is configured: re-running a backup with an existing
  `backup_id` continues incrementally instead of starting over and
  overwriting segment objects. `offsets.db` is consulted only for partitions
  the manifest does not know.
- Checkpoints trail the manifest by at most `backup.sync_interval_secs`
  (every cycle end, error and shutdown saves immediately).
- A retention gap is recorded only after the records fetched before it are
  stored. Pruned ranges span the pruned segments' covered ranges.
- `validate` treats a size mismatch as corruption at every depth (when the
  manifest records a size).
- Linear interpolation, the fallback when there are no per-record entries,
  now clamps to the restored range. Before the first restored record it gives
  the first target offset; past the last, it gives one past the last.
- `restore::filter::map_dropped_offsets` is deprecated (unused by the engine).
- **API (semver minor):** `PartitionResetPlan` gains the public field
  `approximate`. Struct literals must set it (`approximate: false`).

- Unknown keys under `source.security` and `target.security` are now an
  error, not a warning. Example: `security.oauth`, which is rejected with
  the hint "OAuth settings belong under enterprise.oauth (Kafka Backup
  Enterprise)". A misspelt or misplaced security setting would otherwise
  connect with different credentials than intended. Library callers can
  use `Config::check_security_sections` on raw YAML.
- **API (semver minor):** `SaslMechanism` is now `#[non_exhaustive]`.
  Matches on it outside this crate need a wildcard arm.
- **`restore.rate_limit_records_per_sec` is now a restore-wide limit.** It
  was applied per partition (each partition slept `batch / rate` before
  every batch, so eight concurrent partitions ran at eight times the
  configured rate). It is now one token bucket shared by every partition
  and every repartitioning writer, as is `rate_limit_bytes_per_sec`.
  Configurations tuned around the old behaviour should multiply the value
  by `max_concurrent_partitions` to keep the same throughput.
- A `RecordTransform` that changes a record's offset fails the restore:
  resume, the offset mapping and the checkpoint identify records by source
  offset. On both restore paths the order is: time and record filters, the
  transform, `rewrite_schema_ids`, then the kafka-backup offset headers
  (strip, inject), and on the repartition path partition routing. All of it
  runs once per segment before batches are encoded, so a retried batch
  resends identical bytes and a resume verifies its unsaved tail against
  what was produced.
- **`restore.produce_acks` other than `-1` now needs
  `restore.idempotent_producer: false`.** An idempotent producer requires
  acks=all; a configuration with `produce_acks: 0` or `1` and the new
  default `idempotent_producer: true` fails validation with a message
  saying which setting to change.

### Added
- `backup.isolation_level` (`read_committed` default, `read_uncommitted`)
  and `IsolationLevel` (`kafka_backup_core::IsolationLevel`).
- Manifest (all optional; older manifests read as before and older binaries
  ignore them): `isolation_level` of the most recent run; per segment
  `control_records_skipped` / `aborted_records_dropped` (omitted when 0);
  per partition the counts for a trailing range after the last segment
  (`tail_*`), and for snapshot runs `snapshot_end_offset` (the LSO used as
  the end) and `high_watermark_at_capture`. `describe` shows the isolation
  level, the counts and partitions a snapshot ended below the high watermark.
  `BackupManifest::total_control_records_skipped` /
  `total_aborted_records_dropped`.
- Metrics: `kafka_backup_aborted_records_dropped_total`,
  `kafka_backup_control_records_skipped_total` and
  `kafka_backup_lso_lag{topic,partition}` (high watermark minus LSO, from
  each fetch and, for partitions with nothing to fetch, from a batched
  ListOffsets per cycle; subject to `metrics.max_partition_labels`).
- `kafka::transactions`: transaction coordinator lookup, `InitProducerId`
  (v3, with the current producer id and epoch for an epoch bump),
  `AddPartitionsToTxn`, `EndTxn`, and record batches stamped with a producer
  id, epoch and base sequence (`encode_producer_batch`, sent unchanged by
  `produce_encoded_batch`). Used by the integration tests' transactional
  producer; the plumbing for an idempotent restore producer.
  `PartitionLeaderRouter::batch_get_latest_offsets`.
- Manifest: `SegmentMetadata.covered_start_offset` / `covered_end_offset`
  and `PartitionBackup.covered_through` record the offsets a segment (or a
  trailing range with no record — compacted away, transaction markers)
  accounts for. Absent fields fall back to the segment's first/last offset;
  older binaries ignore them. `PartitionBackup::reach()` /
  `explicit_reach()`, `SegmentMetadata::covered_start()` / `covered_end()`.
- `OffsetGapReason::ResumeBeyondDurable`.
- `backup.shutdown_grace_secs`.
- `validate --verify-sha256` (hash without decoding), and a contiguity
  check with `--deep` / `--verify-sha256`: every offset must be in a
  segment's covered range, a recorded gap or a pruned range (holes next to
  pre-0.25 segments only warn).
- `failpoints` feature on `kafka-backup-core` (the `fail` crate) and a chaos
  test that crashes backups at random failpoints and checks the stored data
  has no loss and no duplicates (`KAFKA_BACKUP_CHAOS_SEEDS`, default 10).
- `SegmentWriter::begin_coverage` / `extend_coverage` / `uncovered_tail` /
  `skip_coverage_to`; `FaultyStorage` put faults, latency and hooks (tests).
- `OffsetMapping::resolve_target_offset` returns the target offset together
  with an `OffsetLookupPrecision` (`Exact` or `Interpolated`).
  `OffsetMapping::lookup_precision` reports which one a partition supports.
- `PartitionResetPlan.approximate` marks an offset that was interpolated
  because the mapping has no per-record entries for that partition. It appears
  as `"approximate": true` in JSON (omitted when `false`), `~` in the
  `offset-reset plan` text output and an `# APPROXIMATE` comment in the shell
  script, and a warning is logged.

- `sasl_mechanism: OAUTHBEARER` (`SaslMechanism::OAuthBearer`) now parses,
  including `--sasl-mechanism OAUTHBEARER` on the offset commands. This
  build ships no OAuth token provider. Without one installed, the command
  fails with "SASL OAUTHBEARER requires Kafka Backup Enterprise (licence
  feature `oauth`) or a custom SaslMechanismPlugin", where before the
  config failed to parse.

- Azure emulator support for local testing with Azurite, through the
  `use_emulator` and `allow_http` keys. `allow_http` is also implied by an
  `http://` endpoint, as for S3. `use_emulator` uses path-style URLs (it
  appends the account to a bare `endpoint`). It also uses the well-known
  emulator key unless `account_key` or `sas_token` is set.
- `EMULATOR_ACCOUNT` / `EMULATOR_ACCOUNT_KEY` are exported from
  `kafka_backup_core::storage`.
- **API (semver minor):** `StorageBackendConfig::Azure` and `AzureConfig`
  gain the `use_emulator` and `allow_http` fields. Code that builds them
  field by field must set both (`false` keeps the previous behaviour).
- **`restore.produce_max_batch_bytes`** (default 1 MiB): produce batches are
  capped by uncompressed encoded size as well as by `produce_batch_size`
  records, and further capped so that a compressed batch always fits the
  target topic's `max.message.bytes`. Restores of large records into
  Confluent Cloud (2 MiB default limit, 8 MiB maximum) no longer fail with
  `RECORD_TOO_LARGE` because a 1000-record batch outgrew the limit.
- **`max.message.bytes` pre-check.** The target topic's
  `max.message.bytes` is read once per topic (DescribeConfigs). Before a
  segment's records are produced, any record that does not fit even alone
  in a compressed batch fails the partition with a
  `KafkaError::RecordTooLarge` naming the source topic, partition and
  offset, the record's size and the target topic's limit. Without
  DescribeConfigs permission the check is skipped with a warning.
- **Idempotent restore produce (`restore.idempotent_producer`, default
  `true`).** A restore obtains one producer id (`InitProducerId` v3, no
  transactional id) and stamps every batch with it and a per-partition
  sequence number (advancing by the batch's record count, wrapping past
  `i32::MAX` to 0 as Kafka does; one batch in flight per partition). Each
  batch, and each timestamp sub-batch, is encoded exactly once, and every
  resend — `KafkaClient::send_request`'s reconnect-and-retry, the partition
  router's NOT_LEADER / connection retries, and a new retry of
  `REQUEST_TIMED_OUT`, `NOT_ENOUGH_REPLICAS(_AFTER_APPEND)` and
  `LEADER_NOT_AVAILABLE` — sends the identical bytes, so the broker writes
  the batch once. Previously a produce whose response was lost (connection
  reset, timeout) was resent as a new batch and duplicated.
  - `DUPLICATE_SEQUENCE_NUMBER` counts as acknowledged; the batch's
    offsets (and its offset-mapping entries) are derived from the end of
    the partition's previous batch, which is exact while the restore is the
    partition's only writer.
  - `OUT_OF_ORDER_SEQUENCE_NUMBER` fails the partition.
  - `UNKNOWN_PRODUCER_ID` / `INVALID_PRODUCER_EPOCH` re-initialise the
    producer with an epoch bump (KIP-360; a local bump if the request
    fails), restart every partition's sequence at 0, and reconcile the
    in-doubt batch against the partition's high watermark once
    `produce_timeout_ms` + 5 s have passed since it was first sent:
    unchanged = resend, advanced by exactly the batch = acknowledged,
    anything else = another writer, fatal.
  - When `InitProducerId` is denied (`CLUSTER_AUTHORIZATION_FAILED`) or not
    supported (ApiVersions shows no InitProducerId v3, i.e. Kafka before
    2.5), the restore logs a warning, produces without a producer id (the
    old behaviour), and reports it: `RestoreReport` gains
    `idempotent_producer` and `idempotent_producer_fallback` (the reason).
- **`restore.checkpoint_storage`** (`local` default, `remote`, `both`):
  keep the restore checkpoint in backup storage at
  `{backup_id}/restore-checkpoints/{restore_id}.json` so a restarted pod
  without the local file resumes. **`restore.restore_id`** names it
  (default: derived from the backup id, the target bootstrap servers and
  the restore configuration).

- `--log-format text|json` (global; also `KAFKA_BACKUP_LOG_FORMAT`): `json`
  writes one JSON object per log line to stderr (#188).
- Restore metrics `kafka_restore_bytes_total`,
  `kafka_restore_partitions_completed_total` and
  `kafka_restore_errors_total{error_type}` (#173).

- `restore.schema_id_rewrite_topics` (source topics the schema ID rewrite
  applies to; all by default) and `restore.schema_id_rewrite_strict`
  (default `true`: fail on a key or value that starts with the magic byte
  but is truncated or carries an ID not in `schema_id_mapping`; `false`
  restores such payloads with the source ID and counts them, for topics
  whose raw keys or values can start with `0x00`). The restore report counts
  `schema_ids_rewritten` / `schema_ids_unmapped` per topic; `restore` prints
  them.

- `restore.unsupported_config_policy` (`skip` default, `fail`),
  `restore.target_profile: confluent_cloud` (replication factor 3 for created
  topics; clamps `min.insync.replicas`, `segment.bytes`, `segment.ms`,
  `max.message.bytes`, `max.compaction.lag.ms` and `delete.retention.ms` to
  Confluent Cloud's documented ranges) and `restore.target_cluster_type`.
  The restore report lists `topic_configs_skipped` and
  `topic_configs_adjusted`; `restore` prints them.
- Backups capture `confluent.*` topic settings (schema validation, subject
  name strategies, tiering; not `confluent.placement.constraints`). A
  restore applies them only where the target lists them.

### API
- `RecordTransformHandle::name()`.
- `RestoreEngine::new_with_metrics(config, Option<Arc<PrometheusMetrics>>)`
  and `RestoreEngine::prometheus_metrics()`, as on `BackupEngine`;
  `ThreePhaseRestore::with_prometheus_metrics`.
- `PrometheusMetrics::{inc_restore_bytes, inc_restore_partitions_completed,
  record_restore_error}` and `RestoreErrorLabels`.
- `TopicRestoreReport::{schema_ids_rewritten, schema_ids_unmapped}` and
  `RestoreOptions::{schema_id_rewrite_topics, schema_id_rewrite_strict}`
  (new public fields: struct literals need them or `..Default::default()`).
- `kafka::incremental_alter_configs_per_resource` (and the router method of
  the same name) returns a `ConfigChangeResult` per resource, optionally
  `validate_only`; `incremental_alter_configs` keeps its behaviour.
- New `RestoreReport` fields `topic_configs_skipped` /
  `topic_configs_adjusted` (`SkippedTopicConfig`, `TopicConfigSkipReason`,
  `AdjustedTopicConfig`) and `RestoreOptions` fields
  `unsupported_config_policy`, `target_profile`, `target_cluster_type`
  (`UnsupportedConfigPolicy`, `TargetProfile`, `TargetClusterType`).
- New public fields on `SegmentMetadata`, `PartitionBackup` and
  `BackupOptions` break struct-literal construction (minor version bump).
- `RestoreOptions` gains `produce_max_batch_bytes`; `KafkaError` gains
  `RecordTooLarge` (it is `#[non_exhaustive]`). `restore::repartition::
  restore_topic_repartitioned` is now crate-private (it takes the engine's
  internal produce plumbing).
- `RestoreOptions` gains `idempotent_producer`; `RestoreReport` gains
  `idempotent_producer` and `idempotent_producer_fallback` (serde
  defaults, so older reports still parse). New:
  `PartitionLeaderRouter::produce_encoded` (send one encoded batch,
  retrying with the same bytes), `kafka::transactions::
  supports_idempotent_epoch_bump`, `ProducerBatch::NON_IDEMPOTENT`.
- `RestoreCheckpoint` gains `restore_id`, `partitions` (per source
  partition `PartitionRestoreProgress`: `last_source_offset_acked`,
  `target_hw_after_ack`, counters) and `stopped_cleanly`, all with serde
  defaults so older checkpoint files still load; new
  `RestoreCheckpoint::partition_key` and `record_ack`. `RestoreOptions`
  gains `checkpoint_storage` (`RestoreCheckpointStorage`) and `restore_id`;
  `checkpoint_interval_secs: 0` is now rejected.

## [0.24.1] - 2026-10-13

### Fixed
- A failing record transform stops subsequent topic replay and cancels sibling
  partition workers before returning the error. Repartitioned writers stop
  when a reader fails, including after rate limiting.
- Repartitioned segments are checkpointed only after all producers succeed;
  enqueueing records no longer marks unacknowledged data as restored.

## [0.24.0] - 2026-10-13

### Added
- Embedders can attach a fallible `RecordTransform` to restore options. Every
  replay path calls it after time and record filters and before partition
  routing; its fingerprint is checked when resuming a checkpoint.
- The public `restore::read_segment` API lets embedders preflight archived
  record formats with the same decoder used for replay.

### Fixed
- Fetch and produce preserve duplicate Kafka headers in order, including null
  and empty values. The batch codec still validates checksums and handles
  compression; ordered headers are retained around its map-based record API.
- Legacy configured schema ID rewriting fails on truncated or unmapped frames
  and also runs before partition selection during repartitioned restores.

## [0.23.8] - 2026-10-09

### Fixed
- Storage errors no longer read as "missing"
  ([#218](https://github.com/osodevops/kafka-backup/issues/218)). Only a
  real not-found falls through; a 403, network failure or 5xx after retries
  is returned with its cause. Two of these lost data:
  - **Backup manifest:** each save merges with the stored `manifest.json`.
    A failed read (e.g. S3 403) was treated as "no manifest yet", so the
    save replaced the manifest with only the current run's topics and
    segments, orphaning every earlier segment while the backup reported
    success. The save now fails and leaves the stored manifest alone.
  - **Consumer-group snapshot:** the guard that keeps an existing
    `consumer-groups-snapshot.json` from being replaced by an empty one
    read a failed existence check as "no snapshot", and overwrote it. The
    (non-fatal) snapshot step now fails instead.
  - `status` printed "Manifest: Not found" for an unreadable or unparseable
    manifest; it now reports the error.
  - `offset-reset` / `offset-reset-bulk` fell back from an unreadable
    `restore-report.json` to `offset-mapping.json` (or the manifest's
    source offsets) without saying why; they now fail.
  - `prune` treated an unreadable `offsets.db` as absent, planning without
    resume positions or the liveness check; it now fails.
  - `offset-rollback list` skipped snapshots whose metadata couldn't be
    read; it now fails.
  - Retention reports a failed manifest read (non-fatal) instead of skipping
    silently.
  - The Phase 1 preflight reports an unreadable consumer-groups snapshot as
    `unreadable` ("check the storage credentials") instead of `missing`
    ("re-run the backup").
- The S3 backend reports a missing key as `StorageError::NotFound` (it was
  `Backend("S3 GET failed: … not found")`), like the filesystem, memory,
  Azure and GCS backends.

### Added
- `Error::is_not_found()` and `storage::get_if_exists()`.

## [0.23.7] - 2026-10-09

### Fixed
- `file://` storage URLs (`--path file://…`, `StorageBackendConfig::from_url`)
  are percent-decoded and must name a local directory
  ([#221](https://github.com/osodevops/kafka-backup/issues/221)):
  - `file:///tmp/my%20backups` is now `/tmp/my backups`. It was read
    literally, so `list` / `describe` reported no backups and writes went to
    a directory named `my%20backups`.
  - A host is rejected with a hint instead of being dropped:
    `file://tmp/backups` used to mean `/backups`, and
    `file://nfs-server/share` read the local `/share`. `localhost` is still
    accepted.
  - `file:///C:/backups` is `C:\backups` on Windows (it was `/C:/backups`).
  - `file://`, `file:///` and `file://localhost` are rejected rather than
    meaning the filesystem root (e.g. `file://$DIR` with `DIR` unset). A
    query string, fragment or `%00` is rejected rather than ignored.

## [0.23.6] - 2026-10-09

### Fixed
- `validation evidence-list` and `validation evidence-get` accept bare local
  paths (`--path /data/evidence`, `--path ./evidence`). They parsed `--path`
  as a URL and failed with "Invalid storage URL: relative URL without a
  base". They now resolve `--path` like every other command, so the #174
  checks apply too: `memory://`, a missing bucket and typos such as
  `s3:/bucket` fail immediately instead of listing an empty store or
  spending seconds on AWS instance metadata. `--help` lists the accepted
  forms. ([#219](https://github.com/osodevops/kafka-backup/issues/219))
- A unit test now checks that every `--path` argument documents the accepted
  forms, and clippy rejects `StorageBackendConfig::from_url` in the CLI
  outside `storage_path`, so a new command can't skip the shared resolver.

## [0.23.5] - 2026-10-09

### Fixed
- `offset-rollback show` (text format) no longer panics on long topic
  names. Each offset row was padded with `usize` arithmetic, so a topic name
  longer than about 50 characters (fewer with large offsets), e.g. a Kafka
  Streams changelog topic, crashed with "attempt to subtract with overflow"
  (debug) or "capacity overflow" (release). Rows too long for the box now
  run past its right border. The other rows of the box line up again, and
  groups, topics and partitions are listed in sorted order.
  ([#223](https://github.com/osodevops/kafka-backup/issues/223))

## [0.23.4] - 2026-10-09

### Fixed
- `offset-rollback rollback --verify` and `offset-reset plan --dry-run` can
  now be turned off. Both default to true but were declared as plain flags,
  so they were always true and `--verify false` / `--verify true` failed with
  "unexpected argument". They now take an optional value: omitting the flag
  or passing it bare still means `true`; `--verify false` / `--verify=false`
  (and the same for `--dry-run`) turn it off. Any other value is rejected.
  ([#220](https://github.com/osodevops/kafka-backup/issues/220))
- `offset-rollback rollback` now exits non-zero ("Verification failed -
  offsets do not match snapshot") when its post-rollback verification finds
  offsets that don't match the snapshot, e.g. a consumer still running
  committed over the rollback. It used to print MISMATCH and exit 0, so
  scripts couldn't tell; `offset-rollback verify` already failed this way.
  The report is still printed first (`--format json` included).
- `offset-reset plan` text output always says no changes were made (a
  `--dry-run false` plan used to print nothing after the table) and points
  at `offset-reset execute` instead of a `--execute` flag `plan` doesn't
  have.

## [0.23.3] - 2026-10-07

### Fixed
- OffsetFetch / OffsetCommit go to the consumer group's coordinator. On a
  multi-broker cluster, NOT_COORDINATOR from a non-coordinating broker read
  as "no committed offsets", so `snapshot-groups` saved only the groups the
  first bootstrap broker coordinated, and offset-rollback, offset-reset and
  the consumer-group validation check lost groups the same way.
  `snapshot-groups` now fails, keeping the previous snapshot, if any group
  can't be read. ([#224](https://github.com/osodevops/kafka-backup/issues/224))

## [0.23.2] - 2026-10-06

### Fixed
- `offset-rollback` (`snapshot` / `list` / `show` / `rollback` / `verify` /
  `delete`), `show-offset-mapping`, `offset-reset` (`plan` / `execute` /
  `script`), `offset-reset-bulk` and `status --path` now honour storage URLs
  (`s3://`, `file://`, `azure://`, `gcs://`) in `--path`. They used to treat
  the URL as a relative local directory: `offset-rollback snapshot --path
  s3://bucket/prefix` reported success but wrote to `./s3:/bucket/prefix`
  (lost when the container exited), and `list` / `status` then reported "No
  offset snapshots found" / "Manifest: Not found" with exit 0. Bare local
  paths are unchanged. ([#174](https://github.com/osodevops/kafka-backup/issues/174))
- `--path` values that look like storage URLs but can't be honoured now fail
  before any Kafka I/O instead of falling back to a local directory: unknown
  schemes ("Unknown storage scheme"), `memory://`, an `s3://` / `gcs://` URL
  with no bucket, an empty path, and a known scheme with a mangled separator
  such as `s3:/bucket` (with a "did you mean s3://bucket" hint).
  ([#174](https://github.com/osodevops/kafka-backup/issues/174))
- The CLI test suite (`kafka-backup-cli`, a binary-only crate skipped by
  `cargo test --lib`) now runs in CI, plus a MinIO round trip for
  `--path s3://`.

### Changed
- The "Created S3/Azure/GCS backend" log line is now `debug` (it was `info`,
  which the CLI writes to stdout and would have corrupted `--format json`
  output from the commands above). The S3 line includes the endpoint
  object_store will actually use (`AWS_ENDPOINT_URL_S3` > `AWS_ENDPOINT_URL` /
  `endpoint`, else "AWS default"); run with `-v` to see it.
- `--help` for every `--path` resolved this way lists the accepted forms,
  including `?endpoint=` for MinIO / Ceph RGW. "No offset snapshots found"
  now says where it looked, and the rollback hint quotes `--path`.

## [0.23.1] - 2026-10-06

### Fixed
- Phase 3 offset reset with explicit `consumer_groups` now honours
  `topic_mapping` / `partition_mapping`. The groups' committed offsets name
  the source topic, but the restore keys its offset mapping by the target
  topic it produced to, so every lookup missed ("No target offset mapping …
  skipping") and nothing was reset; each commit is now translated and
  applied on the restored topic. Commits already on a rename target (target
  offset space) and repartitioned topics are left alone. The
  `auto_consumer_groups` path was not affected.
  ([#214](https://github.com/osodevops/kafka-backup/issues/214))

### Added
- `restore::RestoreTopicMapping` and
  `OffsetResetExecutor::with_restore_mapping` to translate committed source
  offsets for library callers that build their own executor.

## [0.23.0] - 2026-09-29

### Added
- `backup.circuit_breaker` / `restore.circuit_breaker` YAML settings
  (`enabled`, `failure_threshold`, `reset_timeout_ms`, `success_threshold`)
  so operators can tune or disable the Kafka circuit breaker for large
  restores. Defaults match the previous hardcoded Kafka thresholds
  (failure=5, reset=30s, success=2). The breaker remains **advisory**:
  engines record successes/failures and log state transitions but do not
  block requests when Open — transient failures are retried by
  `PartitionLeaderRouter`. ([#197](https://github.com/osodevops/kafka-backup/issues/197))
- `CircuitBreaker::disabled` / `CircuitBreaker::from_settings` and
  `RestoreEngine::kafka_circuit_state()` for observability and tests.
- `OffsetMapping::add_detailed_batch` for batched per-record offset mapping.

### Fixed
- Restore no longer takes the shared `offset_mapping` mutex once per record;
  range updates and detailed pairs are applied per segment / produce batch,
  cutting lock contention under `max_concurrent_partitions` > 1.
  ([#197](https://github.com/osodevops/kafka-backup/issues/197))
- `PartitionLeaderRouter` connection-error retries now evict only the pool
  of the broker the failed request was sent to (captured at dispatch, so a
  concurrent leader change cannot make the retry drop the new leader's
  healthy pool) instead of clearing every broker's pool; NOT_LEADER retries
  (produce, fetch, get_offsets) refresh metadata without dropping any pool,
  since the broker that answered is healthy and usually still leads other
  partitions of the same run. A blip on one leader therefore no longer forces
  unrelated partitions to rebuild TCP/TLS/SASL connections. Concurrent pool
  rebuilds keep an already-installed full pool instead of racing `insert`.
  ([#197](https://github.com/osodevops/kafka-backup/issues/197))
- `OffsetMapping` detailed mappings now stay sorted by source offset even
  when a record filter maps a segment's dropped records after its survivors,
  so `lookup_target_offset` always takes the exact binary-search path.

### Changed
- **Breaking (library API):** `BackupOptions` and `RestoreOptions` gain
  `circuit_breaker: CircuitBreakerSettings`; `CircuitBreakerConfig` gains
  `enabled: bool` (default `true`). Consumers that build these structs by
  literal must add the fields — `..Default::default()` where available.
- Dependencies: `p256` 0.14 (RustCrypto 0.14 generation — evidence signing
  and verification unchanged) and the routine minor/patch refresh of
  `futures`, `serde`, `rustls`, `object_store`, `hyper`, `regex`, `uuid`,
  `tempfile` and friends ([#128](https://github.com/osodevops/kafka-backup/pull/128),
  [#200](https://github.com/osodevops/kafka-backup/pull/200)).

## [0.22.0] - 2026-09-07

### Added
- `backup.on_missing_topic: fail | warn` — what to do when a literal (non-glob)
  `topics.include` entry does not exist in the cluster. `fail` (default) keeps
  the current behaviour; `warn` logs, records the absent names in the manifest's
  new `missing_topics` field, exposes the `kafka_backup_missing_topics` gauge
  (re-evaluated every cycle) and continues — a run with nothing left to back up
  still fails. `describe` and `validate` show the recorded topics (informational,
  never an integrity failure). Globs that match nothing are unaffected.
  ([#167](https://github.com/osodevops/kafka-backup/issues/167))
- `describe` and `validate` accept `--config backup.yaml` (parity with `status`
  and `prune`): storage — including `prefix` — and `backup_id` come from the
  backup configuration. `--path` + `--backup-id` still work; the two forms are
  mutually exclusive. ([#168](https://github.com/osodevops/kafka-backup/issues/168))
- S3 config accepts `access_key_id` / `secret_access_key` as aliases of
  `access_key` / `secret_key` — the configuration reference documented the
  former, so configs written from it were silently dropping credentials.
  ([#166](https://github.com/osodevops/kafka-backup/issues/166))

### Fixed
- S3 `path_style` was discarded by the backend factory; path-style requests are
  now used when set explicitly or implied by a custom `endpoint` (plain-AWS
  default unchanged). ([#166](https://github.com/osodevops/kafka-backup/issues/166))
- A YAML `storage.endpoint` starting with `http://` now implies `allow_http`
  (logged at info), matching the `--path` URL behaviour, so on-prem HTTP stores
  (Ceph RGW, MinIO) work without `AWS_ALLOW_HTTP`.
  ([#166](https://github.com/osodevops/kafka-backup/issues/166))
- Azure Workload Identity: YAML `client_id` / `tenant_id` now take precedence
  over the webhook-injected `AZURE_CLIENT_ID` / `AZURE_TENANT_ID` (they were
  ignored on that path).
- `offset_storage.sync_interval_secs` is honoured: it overrides
  `backup.sync_interval_secs` for the offset-database sync; when unset the
  backup value applies. ([#161](https://github.com/osodevops/kafka-backup/issues/161))
- Documentation: the S3 and Azure sections of the configuration reference now
  list the real option names (`allow_http`, `use_workload_identity`, `client_id`,
  `tenant_id`, `client_secret`, `endpoint`), the Azure credential precedence and
  environment variables (including `AZURE_FEDERATED_TOKEN_FILE`), the `--path`
  URL query parameters, and an AKS Workload Identity example as a Job.
  ([#166](https://github.com/osodevops/kafka-backup/issues/166))

### Deprecated
- `offset_storage.s3_key` — ignored; the offset database is always stored at
  `{backup_id}/offsets.db` under the storage prefix (`prune`, `status` and the
  operators rely on it). A warning is logged when set.
  ([#161](https://github.com/osodevops/kafka-backup/issues/161))
- `offset_storage.backend: memory` — not implemented; `sqlite` is used and a
  warning is logged. ([#161](https://github.com/osodevops/kafka-backup/issues/161))
- `backup.checkpoint_interval_secs` — never had an effect; offsets are
  checkpointed at the end of every backup cycle. A warning is logged when set to
  a non-default value. ([#161](https://github.com/osodevops/kafka-backup/issues/161))

### Changed
- **Breaking (library API):** `BackupOptions` gains `on_missing_topic`,
  `BackupManifest` gains `missing_topics`, `OffsetStorageConfig::sync_interval_secs`
  is now `Option<u64>`, and `storage::S3Config` gains `path_style`. Consumers
  that build these structs by literal (the generic kafka-backup-operator does)
  must add the fields — `..Default::default()` where available.

## [0.21.0] - 2026-08-31

### Added
- `restore::filter::RecordFilter` — a programmatic per-record hook on the
  restore engine (`evaluate(topic, record) -> Keep | Drop | Tombstone`),
  applied after time-window filtering on every restore path (standard,
  repartitioning fan-out, and Phase 2 of the three-phase restore). Set via
  the new `RestoreOptions::record_filter` handle from code — it is never
  configurable from YAML. `Tombstone` produces the record with a null value
  (retiring earlier copies of the key on compacted targets); `Drop` removes
  it and the engine maps each dropped source offset to the next surviving
  record's target offset, so consumer-group offset recovery stays exact.
  The restore report gains `records_dropped_by_filter`,
  `records_tombstoned_by_filter` (per partition, per topic and overall) and
  the filter's name; `restore` and `three-phase-restore` print the counts
  when non-zero. ([#170](https://github.com/osodevops/kafka-backup/issues/170))

- `kafka-backup prune` and `backup.retention` — safe retention for backup
  sets ([#169](https://github.com/osodevops/kafka-backup/issues/169)).
  `prune` plans (default) or executes (`--execute`) the deletion of aged
  (`--older-than 30d` / `--before <ts>`) or oversized (`--max-total-bytes`)
  segments: only a contiguous oldest-first prefix per partition, never the
  resume position or the newest `--keep-segments`, manifest rewritten
  *before* objects are deleted, and every removal recorded as a
  `pruned` range (`PartitionBackup.pruned`) that `describe`, `validate` and
  `validate-restore` report without failing. `backup.retention`
  (`max_age`, `max_total_bytes`, `keep_segments`) runs the same prune at the
  end of each backup cycle. `prune` refuses while a backup run looks live
  (offset checkpoint younger than 2 minutes) unless `--force`. New metrics
  `kafka_backup_segments_pruned_total` and `kafka_backup_bytes_pruned_total`.
  **Do not use bucket lifecycle rules on incremental backup sets** — they
  delete segments the manifest still references; the storage guide now
  explains the failure mode.
- `SegmentMetadata` gains `sha256` (digest of the stored segment bytes,
  verified by `validate --deep`) and `uploaded_at` (retention prefers upload
  time over record time); both empty/zero for segments written by earlier
  releases.
- `validate-restore` now HEADs the oldest segment of every selected
  partition (a canary that catches lifecycle-rule expiry at one request per
  partition; `restore.dry_run_check_segments: true` sweeps every segment)
  and fails the dry-run when a referenced segment is missing from storage.

### Fixed
- Resumable restores work from a fresh run: with `restore.checkpoint_state`
  set, the engine now seeds the checkpoint file (previously it was only ever
  read, so no checkpoint was ever created and `config_hash` was dead code)
  and restarts from the beginning with a warning when the restore
  configuration changed since the checkpoint was written.

### Changed
- **Breaking (library API):** `RestoreOptions` gains the public fields
  `record_filter`, `record_filter_fingerprint` (both `#[serde(skip)]`) and
  `dry_run_check_segments`; `BackupOptions` gains `retention`;
  `PartitionBackup` gains `pruned`; `SegmentMetadata` gains `sha256` and
  `uploaded_at` (struct-literal construction must set them — the Kubernetes
  operators construct these types by struct literal and need a rebuild).
  `RestoreReport`, `TopicRestoreReport` and `PartitionRestoreReport` gain
  filter-count fields. All new fields carry serde defaults; existing
  manifest and report JSON stays readable, and manifests written by 0.21
  load in older releases minus the new fields.

## [0.20.0] - 2026-08-30

### Added
- **Topic configuration restore**
  ([#136](https://github.com/osodevops/kafka-backup/issues/136)). Backups
  capture an allow-listed set of mutable topic-level config overrides and the
  source replication factor in the manifest (`backup.capture_topic_configs`,
  default `true`; `backup.require_topic_configs` fails the backup when they
  cannot be read). Restores re-apply them to created or existing topics under
  `restore.restore_topic_configs` / `existing_topic_config_policy` /
  `topic_config_overrides`, and report drift.
- **Phase 1 header preflight**
  ([#137](https://github.com/osodevops/kafka-backup/issues/137)). Before a
  restore that asks for consumer-offset recovery (`reset_consumer_offsets` /
  `auto_consumer_groups`) touches the target cluster, every selected
  partition's segments are scanned for the `x-original-offset` /
  `x-original-timestamp` tracking headers and classified (`full`, `partial`,
  `missing`, `empty`, `data_missing`, `corrupt`, `indeterminate`); zero
  records scanned never passes. `restore.header_preflight: auto | full | skip`
  controls it; `validate-restore` / dry-run and `three-phase-restore` report
  it. A tracking header whose value is null (see 0.18.0) does not count as
  coverage.
- `restore.rewrite_schema_ids` / `schema_id_mapping`: rewrite Confluent
  wire-format schema IDs in keys and values while producing.
- **Evidence contract v2**
  ([#138](https://github.com/osodevops/kafka-backup/issues/138)). Report
  schema `1.1` no longer embeds its own digest; the SHA-256 and ECDSA P-256
  signature live in a detached DSSE-style envelope
  (`kafka-backup/evidence-envelope/v2`) computed over the exact stored report
  bytes. Legacy v1 `.sig` artifacts still verify. Creation and verification
  are centralised in `evidence::emit` / `evidence::envelope`.

### Changed
- **Breaking (library API):** new public fields on `BackupOptions`
  (`capture_topic_configs`, `require_topic_configs`), `RestoreOptions`
  (`restore_topic_configs`, `existing_topic_config_policy`,
  `topic_config_overrides`, `rewrite_schema_ids`, `schema_id_mapping`,
  `header_preflight`, `header_preflight_external`), `TopicBackup`
  (`source_replication_factor`, `configurations`), `DryRunReport` and
  `ThreePhaseReport` (`header_preflight`); `Error::Preflight`;
  `three_phase::Phase1ValidationReport` is replaced by
  `preflight::HeaderPreflightReport`; `EvidenceReport::to_canonical_json` is
  renamed `to_deterministic_json` and `sha256_digest` removed;
  `evidence::pdf::generate_pdf` takes the report digest.
- `auto_consumer_groups` with a missing or invalid snapshot, and
  `reset_consumer_offsets` with nothing to act on, now fail **before** any
  target mutation; `header_preflight: skip` restores the previous behaviour.
- Dependencies: `object_store` 0.14, `printpdf` 0.12, `testcontainers` 0.27.

## [0.19.2] - 2026-08-30

### Fixed
- Restore can read **compressed legacy JSON segments** again. `read_segment`
  passed only the bare extension (`zst`) to `detect_from_extension`, which
  matches on `.zst` / `.lz4`, so every compressed pre-binary-format segment was
  treated as uncompressed and failed with a JSON parse error. Uncompressed
  legacy segments were unaffected. Covered by a unit test per codec.

## [0.19.1] - 2026-08-29

### Fixed
- `kafka_backup_snapshot_records_target` and
  `kafka_backup_snapshot_records_remaining` now describe the work of the
  current run. Snapshot mode (`stop_at_current_offsets`) sized both gauges
  from the whole captured offset range (`latest - earliest` summed over
  partitions) and only subtracted a partition's checkpointed prefix once that
  partition's task started, so an incremental run over a large archive began
  with "remaining" at the size of the entire archive even when only a few
  records were new
  ([strimzi-backup-operator#57](https://github.com/osodevops/strimzi-backup-operator/issues/57)).
  The snapshot plan now resolves every partition's resume position (the
  checkpoint's successor, else the configured `start_offset`) in one bulk read
  of the offset store at capture time: `target` is the number of records this
  run will fetch, `remaining` counts down from it to zero, and a run with
  nothing new reports `0` / `0`. The `snapshot_capture_complete` log line
  reports the planned records, the captured range and how many partitions
  resume from a checkpoint. Dashboards using
  `1 - remaining / clamp_min(target, 1)` keep working and now show per-run
  progress.

## [0.19.0] - 2026-08-29

### Added
- `restore.strip_offset_headers` (default `false`): remove the headers
  kafka-backup adds at backup time (`x-original-offset`,
  `x-original-timestamp`, `x-source-cluster`, and `x-source-partition` from
  chained restores) before producing, so a restore of an archive taken with
  the default `include_offset_headers: true` is header-for-header identical
  to the source ([#154](https://github.com/osodevops/kafka-backup/issues/154)).
  Offset mapping is unaffected — the source offset is stored natively in the
  segment. Combined with `header-based` / `include_original_offset_header`,
  the archived headers are stripped first and one fresh set injected.
- `kafka_backup_core::offset_headers`: the header names kafka-backup adds,
  in one place, plus `is_offset_header()`.
- The backup engine logs at startup which headers it will add to every
  archived record (`include_offset_headers=true (default): ...`) and how to
  turn that off.

### Changed
- **Breaking (library API):** `RestoreOptions` gains the public field
  `strip_offset_headers` (struct-literal construction must set it).
- `backup.include_offset_headers` keeps its default of **`true`** — the
  three-phase restore and the operator CRD rely on it — but the default is
  now documented, and `docs/configuration.md` gained an "Offset-tracking
  headers" section explaining exactly which side adds which header and
  the two ways to get a verbatim copy.

### Fixed
- `docs/configuration.md` backup options table: it listed 9 of 18 options,
  a `segment_max_age_secs` option that does not exist (it is
  `segment_max_interval_ms`), `gzip` / `snappy` segment compression that is
  not offered (`none` / `zstd` / `lz4`), and wrong defaults for
  `checkpoint_interval_secs` (5, not 60), `segment_max_bytes` (128MB, not
  100MB), `segment_max_records` (unset, not 100000) and `fetch_max_bytes`
  (unset → `min(segment_max_bytes, 16MB)`, not 1MB). Restore tables gained
  `produce_acks`, `produce_timeout_ms`, `rate_limit_bytes_per_sec`,
  `purge_topics` and `repartitioning`, and the Validation section now says
  that unknown keys are warned about, not rejected.

## [0.18.0] - 2026-08-29

### Fixed
- **Null header values are no longer flattened to empty values on backup**
  ([#155](https://github.com/osodevops/kafka-backup/issues/155)). Kafka
  distinguishes a header whose value is null (`-1` length on the wire) from
  one whose value is empty, and consumers branch on the difference.
  `kafka/fetch.rs::convert_record` collapsed null into `[]` while turning a
  fetched record into a `BackupRecord`, so every archive written by 0.x
  stored such headers as empty (`value_len == 0`) and restored them as
  empty — even though the binary segment format has always been able to
  encode null (`value_len == -1`). Null now survives the whole path:
  fetch → segment → restore → produce.
- `x-original-offset` / `x-original-timestamp` header decoding on restore
  treats a null header value as "not present" (falls back to the record's
  own offset / timestamp) instead of trying to parse it.

### Changed
- **Breaking (library API):** `manifest::RecordHeader::value` is now
  `Option<Vec<u8>>` — `None` is a null header value, `Some(vec![])` an empty
  one. `RecordHeader` also derives `PartialEq` / `Eq`. Archives are
  unaffected: binary segments already encode null as `-1`, and legacy JSON
  segments (base64 string values) still deserialize; a null header value
  serializes to JSON `null`.
- **Archives written by earlier releases stay lossy for this case:** a
  header that was null at the source is stored as empty, and nothing in the
  archive records the difference, so no restore-side option can recover it.
  Re-run the backup with 0.18.0 or later where the null / empty distinction
  matters.

## [0.17.4] - 2026-08-20

### Changed
- `kafka-protocol` is now the crates.io **0.18.0** release and the temporary
  `[patch.crates-io]` git pin from 0.17.3 has been removed. 0.18.0 contains
  both fixes the pin carried — the record `timestampDelta` varlong decode fix
  (kafka-protocol-rs#159, our [#150](https://github.com/osodevops/kafka-backup/issues/150))
  and the snappy-decompression fix (kafka-protocol-rs#149) — plus the KIP-534
  `delete_horizon` batch attribute (kafka-protocol-rs#157), which this
  codebase already supported. Requested upstream in
  [kafka-protocol-rs#162](https://github.com/kafka-protocol-rs/kafka-protocol-rs/issues/162).
- **Publishing `kafka-backup-core` to crates.io resumes with this release**
  (it was skipped for 0.17.3 while the source patch was active). Library
  consumers no longer need a `[patch.crates-io]` entry in their workspace.

## [0.17.3] - 2026-08-18

### Fixed
- Backups no longer fail — and restores no longer refuse — on record batches
  whose records' timestamps span more than ~24.8 days (`i32::MAX` ms), e.g.
  1970-01-01 placeholder timestamps mixed with current ones. `kafka-protocol`
  0.17.0 decodes each record's `timestampDelta` as a 32-bit varint (the wire
  format is a varlong), so from the first such record on every field was
  misread and the fetch failed with errors like `Failed to decode records:
  Unexpected negative record value length (-54 bytes)` or `invalid utf-8
  sequence`, permanently failing the partition; its encoder also refused to
  produce such batches. `kafka-protocol` is now pinned via `[patch.crates-io]`
  to upstream `main` (`946ceb77`), which carries the fix
  (kafka-protocol-rs#159) and a snappy-decompression corruption fix
  (kafka-protocol-rs#149). Fixes
  [#150](https://github.com/osodevops/kafka-backup/issues/150).

### Changed
- All artifacts built from this repository (CLI binaries, Docker image,
  Homebrew formula) carry the pinned kafka-protocol. The published
  `kafka-backup-core` crate cannot be built against the crates.io
  kafka-protocol 0.17.0 it declares, so **publishing kafka-backup-core to
  crates.io is skipped while the patch is active** (the release workflow
  detects the patch and skips the job; it resumes automatically once a fixed
  kafka-protocol is on crates.io and the patch is removed). Library consumers
  should depend on this repository by git and/or add the same
  `[patch.crates-io]` entry to their workspace.
- Restore still splits produced batches so no batch spans more than
  `i32::MAX` ms; this is no longer required by the pinned encoder but keeps
  restores working when built against the unpatched crate.

## [0.17.2] - 2026-08-18

### Fixed
- `kafka-backup restore` now applies consumer group offsets on the target when
  the configuration asks for it (`reset_consumer_offsets: true`, or
  `auto_consumer_groups: true` with the backup's consumer-groups snapshot).
  Previously only `three-phase-restore` (and the Kubernetes operator) ran
  Phase 3; plain `restore` built the offset mapping, logged
  "imported N consumer group offsets" and "Restore completed successfully",
  and discarded it — no groups were created on the target. Fixes
  [#148](https://github.com/osodevops/kafka-backup/issues/148).
- A failed offset reset after an otherwise successful restore now makes
  `restore` exit non-zero, and the reset summary is printed. Offset commit
  failures name the Kafka error and what to do about it — in particular
  `error code 25 (UNKNOWN_MEMBER_ID: the group has active members on the
  target; stop those consumers, then re-run the reset)`.

### Added
- `ThreePhaseRestore::run_offset_reset_phase(&RestoreReport)` and
  `OffsetResetPhaseOutcome` — Phase 3 as a reusable step for a completed
  Phase 2 restore; `run_all_phases`, the `restore` command and the operator
  all go through it, so offsets are applied exactly once per run.
  `ThreePhaseRestore::wants_offset_reset(&RestoreOptions)`.
- `restore::offset_reset::describe_offset_commit_error(code)`.

### Changed
- The restore engine (Phase 2) still never commits consumer offsets; it now
  logs "Offset mapping ready for N consumer group(s); offsets are applied in
  Phase 3" when a reset is configured, so library callers running the engine
  directly are pointed at `run_offset_reset_phase`. Documented in
  `docs/restore_guide.md` and `docs/configuration.md`.

## [0.17.1] - 2026-08-18

### Fixed
- Connection-loss detection no longer depends on the wording of the OS error
  message. `KafkaClient::send_request` (reconnect + retry once) and the
  partition router's produce / delete-records retry loops classified a failed
  socket read or write by substring-matching `io::Error`'s Display text, which
  is localized and platform-specific: Windows' `WSAECONNABORTED`
  ("An established connection was aborted by the software in your host
  machine. (os error 10053)"), `WSAECONNRESET` (10054) and `WSAETIMEDOUT`
  (10060) never matched — nor did Unix `ETIMEDOUT` ("Operation timed out" /
  "Connection timed out") or `ENOTCONN` — so a dropped connection failed the
  whole backup or restore, sometimes hours in. I/O failures on the broker
  connection are now surfaced as `KafkaError::ConnectionIo`, which preserves
  the `std::io::ErrorKind` and raw OS error code, and a single shared
  classifier (`kafka::is_connection_error`) decides by kind / code —
  `ConnectionAborted`, `ConnectionReset`, `ConnectionRefused`, `BrokenPipe`,
  `NotConnected`, `TimedOut`, `UnexpectedEof`, `NetworkDown`,
  `NetworkUnreachable`, `HostUnreachable`, plus the Winsock codes `std` leaves
  uncategorized (`WSAENETRESET`, `WSAESHUTDOWN`) and, on Windows,
  `ERROR_NETNAME_DELETED` / `ERROR_SEM_TIMEOUT`. A message-based fallback is
  kept for errors still built as `KafkaError::Protocol(String)`. Fixes
  [#146](https://github.com/osodevops/kafka-backup/issues/146).
- Connection I/O errors are now attributed as `broker_connection` in
  `kafka_backup_errors_total` instead of `unknown`.
- `PartitionLeaderRouter::fetch` (the backup path) now retries connection
  errors up to 5 times with linear back-off, dropping cached broker
  connections in between — the same policy `produce` and `delete_records`
  already had. `KafkaClient::send_request` still reconnects and retries once
  immediately; the router loop covers a proxy or broker resetting connections
  for longer than that single retry, which previously failed the partition and
  the whole run.

### Added
- `KafkaError::ConnectionIo { operation, kind, raw_os_error, message }`
  (`KafkaError` is `#[non_exhaustive]`, so this is additive) and the public
  `kafka::is_connection_error` / `kafka::is_connection_io_kind` helpers.
  `kafka::is_connection_error_public` remains as an alias.

### Changed
- Socket I/O failures on a broker connection now render as
  `Connection error during <operation> (<ErrorKind>): <os message>` instead of
  `Protocol error: Failed to <operation>: <os message>`. Update any log-based
  alerting that matched the old prefix.

## [0.17.0] - 2026-08-18

### Fixed
- Recover from `OFFSET_OUT_OF_RANGE` (broker error code 1) during backup
  instead of failing the partition. In snapshot mode the `earliest` offset is
  captured for every partition up front, and on resume the start offset comes
  from the checkpoint; if retention deletes that offset before the partition is
  fetched, the fetch loop now re-reads the broker's log start offset and
  resumes from there. Previously the whole run failed — and a resumed backup
  whose checkpoint had aged out of retention failed identically on every retry
  and never self-healed. Fixes
  [#144](https://github.com/osodevops/kafka-backup/issues/144).

### Added
- The range skipped by an `OFFSET_OUT_OF_RANGE` recovery is recorded durably as
  an offset gap in the manifest (`topics[].partitions[].gaps[]`, with
  `start_offset`, `end_offset`, `reason`, `detected_at`) rather than only being
  logged: those records are gone from the source, and a backup that silently
  contains a hole is worse than one that fails loudly. `validate` and
  `describe` list recorded gaps; `describe --format json` includes them
  verbatim.
- Prometheus counters `kafka_backup_offset_gaps_total` (gap events) and
  `kafka_backup_offsets_skipped_total` (source offsets skipped), labelled by
  `backup_id`, so operators can alert on data loss.
- `BackupManifest::total_gaps()` / `gaps()`, `PartitionBackup::add_gap()`,
  and the `OffsetGap` / `OffsetGapReason` types in `kafka-backup-core`.

### Changed
- `kafka-backup-core`: `PartitionBackup` gained the public `gaps` field
  (breaking for struct-literal construction). Manifests written by earlier
  versions load unchanged — the field defaults to empty and is omitted from
  the JSON when empty.
- An `OFFSET_OUT_OF_RANGE` that cannot be recovered by skipping forward (the
  broker's log start offset has not moved past the fetch offset, so the offset
  is beyond the log end — truncation or a recreated topic) still fails the
  partition, now with an error that reports the broker's log range and the
  likely cause instead of a bare `code 1`.

## [0.16.0] - 2026-08-11

### Added
- `backup.fetch_max_bytes` — maximum bytes requested per Kafka Fetch request,
  decoupled from the segment size (previously always
  `min(segment_max_bytes, 16MB)`).
- `backup.segment_max_records` — rotate segments once they hold this many
  records, in addition to the existing size/interval thresholds.
- Warn on unknown config keys at load time instead of silently ignoring them.
  Requested in
  [strimzi-backup-operator#53](https://github.com/osodevops/strimzi-backup-operator/issues/53).

### Changed
- `kafka-backup-core`: `BackupOptions` and `SegmentWriterConfig` gained new
  public fields (breaking for struct-literal construction; use
  `..Default::default()`).

## [0.15.13] - 2026-08-11

### Fixed
- Advance fetches past record batches whose tail records were removed by log
  compaction instead of re-requesting the same batch forever (stalled backup,
  duplicate segments written to storage), and continue past fully-compacted
  batches instead of ending the partition backup early. Fixes
  [strimzi-backup-operator#54](https://github.com/osodevops/strimzi-backup-operator/issues/54).

## [0.15.12] - 2026-07-21

### Fixed
- Label segment storage write metrics (`kafka_backup_storage_write_bytes_total`,
  `kafka_backup_storage_write_latency_seconds`) with the storage backend that
  was actually written to (`s3`, `azure`, `gcs`, `filesystem`, `memory`)
  instead of a hardcoded `filesystem`. Addresses
  [strimzi-backup-operator#50](https://github.com/osodevops/strimzi-backup-operator/issues/50).
- Register counters without an explicit `_total` suffix so exposed series match
  the documented names (e.g. `kafka_backup_records_total`) instead of carrying
  a doubled suffix (`kafka_backup_records_total_total`); `prometheus-client`
  appends `_total` to counters at encode time. Dashboards or alerts built on
  the doubled names must move to the documented single-`_total` names.

## [0.15.11] - 2026-07-19

### Added
- Add low-cardinality `kafka_backup_snapshot_records_target` and
  `kafka_backup_snapshot_records_remaining` gauges for snapshot progress.
- Add a low-cardinality `kafka_backup_lag_records_sum` gauge for continuous
  backup lag, including partitions hidden by the detailed-series limit.
- Treat `metrics.max_partition_labels: 0` as an explicit unlimited mode.

### Fixed
- Count unique topic/partition label sets toward `max_partition_labels` instead
  of counting every update, which exhausted the default budget while fewer than
  100 partition series were visible. Addresses
  [strimzi-backup-operator#45](https://github.com/osodevops/strimzi-backup-operator/issues/45).

## [0.15.9] - 2026-07-07

### Added
- Add `metrics.keep_alive_seconds` for one-shot backup and restore jobs, keeping
  the Prometheus metrics server alive after operation completion so short-lived
  Kubernetes CronJobs can be scraped before the pod exits.

### Fixed
- Preserve immediate shutdown on SIGINT/SIGTERM during the post-completion
  metrics keep-alive window, so Kubernetes termination signals are not delayed.

## [0.15.7] - 2026-05-19

### Fixed
- Retry topic creation against the active controller when Kafka returns
  `NOT_CONTROLLER`, fixing restore topic creation through bootstrap endpoints
  that are not the controller.

## [0.15.0] - 2026-04-21

### Added
- **SASL/GSSAPI (Kerberos) authentication** via the `gssapi` Cargo feature.
  Default builds remain Kerberos-free; opt in with
  `cargo build --features gssapi -p kafka-backup-cli`. State machine
  and credential hints adapted from @kthimjo's PR #95 — thank you.
  - New `SaslMechanism::Gssapi` enum variant.
  - New optional `SecurityConfig` fields: `sasl_kerberos_service_name`,
    `sasl_keytab_path`, `sasl_krb5_config_path`.
  - `GssapiPlugin` implements RFC 4752 Phase 1 multi-round `gss_init_sec_context`,
    Phase 1→2 turnaround, Phase 2 `layer = 0x01` (no security layer, no size)
    wrap/unwrap, and KIP-368 re-authentication via fresh-context rebuild.
  - `GssapiPluginFactory` — constructed from the operator-provided keytab +
    krb5.conf + service name, validated eagerly at config time. The factory
    binds the SPN hostname at `.build()` time (see **Factory extension point**
    below), so each per-broker `KafkaClient` authenticates against the correct
    per-broker SPN (`kafka/brokerN.fqdn@REALM`) on multi-broker clusters.
  - Process-wide `KRB5_ENV_LOCK: tokio::sync::Mutex<()>` serialises
    `KRB5_CLIENT_KTNAME` / `KRB5_CONFIG` / `KRB5CCNAME` mutation during
    credential acquisition — eliminates the multi-client env-var race
    inherent to `libgssapi 0.9`.
  - When a keytab is configured, `GssapiPlugin` isolates its credential
    cache via `KRB5CCNAME=MEMORY:<ptr>`. This prevents stale tickets in
    the OS default ccache (common on macOS `API:<uuid>` caches) from
    being preferred over a fresh TGT from the keytab — a failure mode
    that surfaces as a cryptic broker-side
    `Authentication failed due to invalid credentials`.
- **Factory extension point** — `SecurityConfig.sasl_mechanism_plugin_factory:
  Option<SaslMechanismPluginFactoryHandle>` replaces the prior
  `sasl_mechanism_plugin: Option<SaslMechanismPluginHandle>` (both introduced
  on this branch; neither has shipped). `KafkaClient::authenticate` calls
  `factory.build(broker_host, broker_port)` once per connection, receiving the
  endpoint from `bootstrap_servers[0]` — which `PartitionLeaderRouter` has
  already rewritten to the advertised per-broker `host:port` before spawning
  pooled clients. This fixes one correctness bug and removes a latent one:
  1. **Multi-broker GSSAPI SPN (fixed).** Non-bootstrap brokers now
     authenticate against their own SPN
     (`kafka/brokerN.fqdn@REALM`) rather than the bootstrap host's — the
     standard librdkafka / JVM-client behaviour.
  2. **Per-connection GSSAPI state (removed as a latent risk).** Each
     pooled `KafkaClient` now owns its own `GssapiPlugin` and its own
     `ClientCtx`. A shared plugin across the pool would have been a
     concurrency hazard even if it has not produced a visible failure in
     the current test matrix.
  - `SharedPluginFactory` — convenience wrapper for stateless mechanisms
    (PLAIN, OAUTHBEARER with a shared token provider); returns the same Arc
    from every `build` call.
  - New `SaslPluginError::FactoryFailed { mechanism, source }` variant for
    clean error surfaces at build time.
- **`SaslMechanismPlugin::supports_reauth()` capability flag** — default
  `true` (PLAIN, SCRAM, OAUTHBEARER continue to schedule KIP-368 live
  re-auth); `GssapiPlugin` overrides to `false`. Apache Kafka does not
  support live re-authentication for GSSAPI — Kerberos GSS-API contexts
  are bound to the wire connection, and the broker rejects in-place
  `SaslAuthenticate` after the initial handshake. Matches librdkafka:
  treat the broker-advertised `session_lifetime_ms` as a
  drain-and-reconnect timer rather than firing a reauth the broker will
  reject. With the plugin opting out, `KafkaClient::authenticate` skips
  `spawn_reauth_task` entirely; the session expires naturally and the
  next RPC reconnects through the normal auth path.
- CLI plumbing: new flags `--sasl-mechanism`, `--sasl-keytab`,
  `--sasl-krb5-config`, `--sasl-kerberos-service-name` on `offset-reset`,
  `offset-reset-bulk`, and `offset-rollback` commands. YAML configs auto-wire
  a `GssapiPluginFactory` when `sasl_mechanism: GSSAPI` is set. A runtime
  error surfaces if the CLI was built without `--features gssapi`.
- Deduplicated CLI security-args parsing via `commands/security_args.rs`
  (`#[derive(clap::Args)] SecurityCliArgs`) — removes three copies of the prior
  `parse_security_config` helper.
- Docker test fixture at `tests/sasl-gssapi-test-infra/` — self-hosted MIT KDC
  (`Dockerfile.kdc`), Apache Kafka 7.7.0 configured for
  `SASL_PLAINTEXT://kafka.test.local:9098` with `GSSAPI` enabled, realm
  `TEST.LOCAL`, keytab auto-generation with healthcheck gate.
- Three `#[ignore]` E2E tests: keytab happy-path, missing-keytab clear error,
  KIP-368 reauth fires within broker's 60 s window
  (`crates/kafka-backup-core/tests/integration_suite/sasl_gssapi_tests.rs`).
- Full backup → restore roundtrip E2E test over GSSAPI
  (`sasl_gssapi_backup_restore_roundtrip`): produces records, drives
  `BackupEngine` + `RestoreEngine` with topic remap, consumes from the
  restored topic and asserts record count + payload. Runs at the default
  `connections_per_broker: 4` now that each pooled connection owns its own
  `GssapiPlugin` via the factory.
- Factory-dispatch regression test
  (`sasl_plugin_mock_tests::factory_receives_per_broker_endpoint`): a
  `CapturingFactory` asserts `build(host, port)` is called exactly once per
  `KafkaClient` with the endpoint from `bootstrap_servers[0]`. No Docker —
  uses the in-process `MockKafkaBroker` fixture.
- Pool-isolation regression test
  (`sasl_plugin_mock_tests::pool_produces_distinct_plugin_per_kafkaclient`):
  N=3 separate `MockKafkaBroker` instances, N `KafkaClient`s sharing one
  `SaslMechanismPluginFactory`; asserts the factory is invoked once per
  client with the correct endpoint and returns a pointer-distinct plugin
  Arc each time. Turns item 2 above ("removed as a latent risk") into a
  tested guarantee.
- Scheduler-opt-out regression test
  (`sasl_plugin_mock_tests::reauth_scheduler_not_spawned_when_plugin_opts_out`):
  a plugin returning `supports_reauth() = false` connects against a mock
  that advertises `session_lifetime_ms: 60_000`; virtual time is advanced
  past the 80 % reauth deadline; the test asserts `reauth_payload` is
  never called and the mock sees exactly one `SaslAuthenticate` frame.
- Example YAML configs for operators: `config/gssapi-backup.yaml` and
  `config/gssapi-restore.yaml`, driving the release binary end-to-end
  against the fixture.
- Release-binary CLI smoke script at
  `tests/sasl-gssapi-test-infra/run-cli-smoke.sh` — builds
  `--release --features gssapi` and exercises `kafka-backup backup`
  and `kafka-backup restore` against the fixture, asserting exit codes,
  manifest existence, and restored record count.

### Build requirements
- `gssapi` feature links against MIT krb5 at build time. Install:
  - macOS: `brew install krb5` + export
    `PKG_CONFIG_PATH="$(brew --prefix krb5)/lib/pkgconfig:…"` (Apple's bundled
    Heimdal does not expose the symbols `libgssapi 0.9` requires).
  - Debian/Ubuntu: `apt-get install libkrb5-dev`.
  - Fedora/RHEL: `dnf install krb5-devel`.

### Notes on GSSAPI re-authentication
- Apache Kafka does not support live KIP-368 re-authentication for the
  GSSAPI mechanism — Kerberos GSS-API contexts are bound to the wire
  connection and the broker rejects in-place `SaslAuthenticate` after
  the initial handshake. `GssapiPlugin::supports_reauth()` returns
  `false`, so the client no longer schedules a reauth task for GSSAPI
  connections; the broker-advertised `session_lifetime_ms` is treated
  as a drain-and-reconnect window, matching librdkafka and the JVM
  client behaviour. The connection lives out its session and the next
  RPC transparently reconnects through the normal auth path.

### Limitations
- The mock-broker test proves the factory contract (`build` is called with the
  correct endpoint per `KafkaClient`). A multi-broker Docker GSSAPI fixture
  that exercises distinct per-broker SPNs end-to-end is a planned follow-up.
- Release binaries and the default Docker image do not include GSSAPI. Build
  your own image with `--build-arg FEATURES=gssapi` once the downstream image
  ships that arg.

## [0.14.0] - 2026-04-21

### Added
- **Pluggable SASL mechanism extension point** (`SaslMechanismPlugin` trait)
  — lets downstream crates implement OAUTHBEARER, MSK IAM, or custom
  SASL mechanisms without forking `kafka-backup-core`.
  - Handshake + single- or multi-round `SaslAuthenticate` dispatch.
  - KIP-368 re-authentication scheduler: spawns a task post-handshake
    when the broker advertises `session_lifetime_ms > 0`; fires
    `reauth_payload` at 80 % of the advertised lifetime with a 30 s
    minimum floor and ±5 s jitter.
  - Default `interpret_server_error` handles both RFC 7628 JSON and
    Apache Kafka 3.5+ free-form `error_message` bytes.
  - New field `SecurityConfig.sasl_mechanism_plugin: Option<Arc<dyn SaslMechanismPlugin>>`
    (marked `#[serde(skip)]` — programmatic wiring only, no YAML surface).
- 14 unit tests + 4 integration tests exercising single-round,
  multi-round, server-error, and scheduler paths against an
  in-process Kafka-wire mock (no Docker required).
- `#[ignore]` E2E test against Confluent cp-kafka 7.7.0 configured for
  SASL_PLAINTEXT + OAUTHBEARER with the bundled unsecured-JWS validator.
  Fixture: `tests/sasl-oauth-test-infra/`.
- Example: `examples/custom_sasl_plugin.rs` — minimal static-token
  OAUTHBEARER plugin (reference implementation).

### Changed
- SASL dispatch in `KafkaClient` unified: the four duplicated
  `sasl_{plain,scram}_auth{,_raw}` methods collapse into a single
  dispatch function called by both initial-connect and reconnect.
  Behaviour for existing `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512`
  configurations is unchanged.

## [0.13.5] - 2026-04-16

### Fixed
- **Incremental one-shot backups now work** — offset tracking was previously gated on `continuous: true`,
  making one-shot and snapshot backups always start from `earliest`. Now, adding `offset_storage` to the
  config enables resume-from-last-offset in any backup mode.

### Added
- Unit tests for `merge_manifests()` function (previously untested)
- Integration test for incremental one-shot backup resume behavior

## [0.5.0] - 2026-01-17

### Added
- **Prometheus/OpenMetrics metrics support** ([#9](https://github.com/osodevops/kafka-backup/issues/9))
  - Consumer lag tracking per topic/partition (`kafka_backup_lag_records`)
  - Records and bytes throughput counters (`kafka_backup_records_total`, `kafka_backup_bytes_total`)
  - Compression ratio gauge (`kafka_backup_compression_ratio`)
  - Storage write latency histogram (`kafka_backup_storage_write_latency_seconds`)
  - Storage I/O bytes counter (`kafka_backup_storage_write_bytes_total`)
  - Error counting by type (`kafka_backup_errors_total`)
- HTTP metrics server with `/metrics` endpoint (default port 8080)
- `/health` endpoint for liveness checks
- New `metrics` configuration section in config file
- `MetricsServerConfig::new()` constructor for programmatic configuration

### Changed
- **Breaking:** Added `metrics: Option<MetricsConfig>` field to `Config` struct
  - Existing code constructing `Config` with struct literals must add `metrics: None`
  - YAML configs are unaffected (field is optional with serde default)
- Marked `MetricsConfig` as `#[non_exhaustive]` to prevent future breaking changes

### Documentation
- Added Metrics & Monitoring section to README
- Full metrics reference available at [kafka-backup-docs](https://osodevops.github.io/kafka-backup-docs/docs/reference/metrics)
- Monitoring stack (Prometheus + Grafana) available in [kafka-backup-demos](https://github.com/osodevops/kafka-backup-demos/tree/main/monitoring-stack)

## [0.4.0] - 2026-01-09

### Added
- TLS/SSL support for custom CA certificates (`ssl_ca_location`)
- Mutual TLS (mTLS) authentication with client certificates (`ssl_certificate_location`, `ssl_key_location`)
- TLS test infrastructure with Docker Compose for integration testing
- Comprehensive TLS documentation in configuration guide

### Fixed
- **Breaking:** Fixed TLS certificate configuration being ignored ([#3](https://github.com/osodevops/kafka-backup/issues/3))
  - Previously, `ssl_ca_location`, `ssl_certificate_location`, and `ssl_key_location` were parsed but never used
  - Connections to Kafka with self-signed or internal CA certificates now work correctly
  - Added new error variants to `KafkaError`: `TlsConfig`, `CertificateLoad`, `PrivateKeyLoad`

### Changed
- **Breaking:** Added new variants to `KafkaError` enum. Code that exhaustively matches on this enum without a wildcard will need updating.

## [0.1.4] - 2025-12-03

### Added
- crates.io publishing for `kafka-backup-core` library
- Semantic version checking workflow for breaking change detection
- Dependabot configuration for operator repository
- Crate-specific README for kafka-backup-core

### Changed
- Updated kafka-backup-core package metadata for crates.io compatibility

## [0.1.3] - 2025-12-01

### Added
- Try It Yourself section linking to demos repository
- Suggest Features link to Contributing section
- GitHub issue templates for bugs and feature requests
- Contributing section in README

### Changed
- Improved issue templates structure

## [0.1.2] - 2025-11-30

### Added
- Scoop package manager support for Windows installation
- Docker Hub automated publishing on releases
- Comprehensive installation guide in README

### Changed
- Simplified Homebrew install to one-liner (`brew install osodevops/tap/kafka-backup`)
- Renamed Homebrew formula to `kafka-backup`
- Updated README installation instructions
- Fixed Docker image naming to use semantic versions

## [0.1.0] - 2025-11-30

### Added
- Initial release of kafka-backup
- `BackupEngine` for backing up Kafka topics to cloud storage
- `RestoreEngine` with point-in-time recovery (PITR) support
- Multi-cloud storage support:
  - Amazon S3
  - Azure Blob Storage
  - Google Cloud Storage
  - Local filesystem
  - In-memory (for testing)
- Consumer group offset recovery with multiple strategies:
  - `skip` - restore data only
  - `header-based` - extract offset from message headers
  - `timestamp-based` - query target by timestamp
  - `cluster-scan` - scan target `__consumer_offsets`
  - `manual` - operator-driven reset
- Three-phase restore orchestration for exact offset recovery
- Offset snapshot and rollback functionality
- Compression support: zstd, lz4, gzip, snappy
- Prometheus metrics integration
- Circuit breaker pattern for fault tolerance
- SQLite-based offset tracking with cloud sync
- CLI with commands: backup, restore, list, describe, validate, offset-reset
- cargo-dist release workflow with cross-platform binaries
- Homebrew tap for macOS/Linux installation

[Unreleased]: https://github.com/osodevops/kafka-backup/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/osodevops/kafka-backup/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/osodevops/kafka-backup/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/osodevops/kafka-backup/compare/v0.1.4...v0.3.0
[0.1.4]: https://github.com/osodevops/kafka-backup/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/osodevops/kafka-backup/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/osodevops/kafka-backup/compare/v0.1.0...v0.1.2
[0.1.0]: https://github.com/osodevops/kafka-backup/releases/tag/v0.1.0
