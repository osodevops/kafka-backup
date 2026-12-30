# CLAUDE.md - Development Guide for OSO Kafka Backup & Restore

This document provides context for AI-assisted development on this project.

## Project Overview

**OSO Kafka Backup & Restore** is a high-performance, production-grade tool written in Rust for backing up and restoring Apache Kafka topics to cloud storage or local filesystem. It supports point-in-time recovery (PITR) with millisecond precision and handles consumer group offset recovery across different clusters.

### Key Problems Solved
- Durable backup of Kafka topics to S3, Azure Blob, GCS, or local filesystem
- Disaster recovery with exact data fidelity
- Point-in-time restore (PITR) with millisecond precision
- Consumer group offset recovery across different clusters (offset space discontinuity problem)
- Deployment-agnostic: works on bare metal, VM, Docker, Kubernetes

## Repository Structure

```
kafka-backup/
├── Cargo.toml                    # Workspace root
├── crates/
│   ├── kafka-backup-core/        # Core library (no K8s dependencies)
│   │   └── src/
│   │       ├── lib.rs            # Module exports
│   │       ├── backup/           # Backup engine
│   │       ├── restore/          # Restore engine + offset handling
│   │       ├── kafka/            # Kafka protocol client
│   │       ├── storage/          # Multi-backend storage abstraction
│   │       ├── segment/          # Record batching & serialization
│   │       ├── offset_store/     # SQLite-based offset tracking
│   │       ├── config.rs         # Configuration structures
│   │       ├── manifest.rs       # Backup manifest & reports
│   │       ├── compression.rs    # Compression algorithms
│   │       ├── error.rs          # Error types
│   │       ├── circuit_breaker.rs
│   │       ├── health.rs
│   │       ├── oauth/            # SASL/OAUTHBEARER: token providers, cache, plugin
│   │       ├── schema_registry/  # Confluent Schema Registry backup + restore (original schema IDs)
│   │       ├── apicurio_registry/ # Apicurio Registry (API v2/v3) client + backup
│   │       ├── registry_restore/ # Provider-neutral restore: Apicurio targets, Confluent<->Apicurio, record ID/framing rewrite
│   │       └── metrics/          # Prometheus metrics
│   └── kafka-backup-cli/         # Binary CLI wrapper
│       └── src/
│           ├── main.rs           # CLI entry point
│           └── commands/         # Command implementations
├── config/                       # Config templates
└── docs/                         # Comprehensive documentation
```

## Build & Test Commands

```bash
# Build the project
cargo build

# Build release binary
cargo build --release

# Run tests
cargo test

# Run tests with output
cargo test -- --nocapture

# Check compilation without building
cargo check

# Format code
cargo fmt

# Run clippy lints
cargo clippy

# Run the CLI
cargo run -p kafka-backup-cli -- --help
cargo run -p kafka-backup-cli -- backup --config config/backup.yaml
cargo run -p kafka-backup-cli -- restore --config config/restore.yaml
```

## CI Pre-commit Checklist

**You MUST run these checks before every commit. CI will reject PRs that fail any of them.**

```bash
# 1. Format code (CI runs: cargo fmt --all -- --check)
cargo fmt --all

# 2. Clippy with CI-identical flags (CI runs with -D warnings)
cargo clippy --all-targets --all-features -- -D warnings

# 3. Run tests
cargo test
```

### Version Bumping Rules

Any PR that changes files under `crates/`, `Cargo.toml`, `Cargo.lock`, or `Dockerfile` **must** bump `[workspace.package].version` in the root `Cargo.toml`. CI enforces this via `scripts/ci/check-release-version.py`.

**Semver for 0.x crates (current):**
- **Patch bump** (0.12.1 → 0.12.2): bug fixes, internal changes, no public API changes
- **Minor bump** (0.12.x → 0.13.0): any breaking change to `kafka-backup-core` public API

**What counts as a breaking change** (detected by `cargo-semver-checks`):
- Adding a public field to a public struct (breaks struct literal construction)
- Removing or renaming public fields, methods, or types
- Changing the type of a public field or method signature
- Adding required parameters to public functions

**After bumping the version:**
```bash
# Update Cargo.lock to match
cargo check
# Then stage both Cargo.toml and Cargo.lock
```

### Semver-safe patterns

To add data to public structs without a breaking change:
- Use `#[non_exhaustive]` on the struct (but adding it is itself a one-time break)
- Add methods instead of public fields
- Use builder patterns for construction

## Architecture Overview

```
┌──────────────────────────────────────────────┐
│  CLI Layer (kafka-backup-cli)                │
│  - backup, restore, list, describe, validate │
│  - offset-reset, three-phase orchestration   │
└────────────────┬─────────────────────────────┘
                 │
┌────────────────▼─────────────────────────────┐
│  Core Engine (kafka-backup-core library)     │
├──────────────────────────────────────────────┤
│  ├─ Backup Engine                            │
│  │  ├─ Segment Writer (mini-batching)        │
│  │  ├─ Compression (zstd/lz4)                │
│  │  └─ Manifest Management                   │
│  ├─ Restore Engine                           │
│  │  ├─ Segment Reader & Decompression        │
│  │  ├─ PITR Filtering (time-window)          │
│  │  └─ Partition Remapping                   │
│  ├─ Offset Management                        │
│  │  ├─ SQLite-based Offset Store             │
│  │  ├─ Consumer Group Reset Executor         │
│  │  └─ Three-Phase Restore Orchestrator      │
│  ├─ Kafka Client                             │
│  │  ├─ kafka-protocol crate (raw protocol)   │
│  │  ├─ Metadata, Fetch, Produce APIs         │
│  └─ Health & Metrics                         │
└────────────────┬─────────────────────────────┘
                 │
┌────────────────▼─────────────────────────────┐
│  Pluggable Storage Layer (object_store)      │
│  S3 | Azure Blob | GCS | Filesystem | Memory │
└──────────────────────────────────────────────┘
```

## Key Dependencies

| Crate | Version | Purpose |
|-------|---------|---------|
| `kafka-protocol` | 0.14 | Raw Kafka protocol (Metadata, Fetch, Produce APIs) |
| `tokio` | 1.x | Async runtime |
| `object_store` | 0.11 | S3, Azure, GCS, filesystem abstraction |
| `sqlx` | 0.8 | SQLite offset storage |
| `zstd` | 0.13 | Compression |
| `lz4_flex` | 0.11 | Fast compression |
| `clap` | 4.x | CLI argument parsing |
| `tracing` | 0.3 | Structured logging |
| `serde` / `serde_json` / `serde_yaml` | 1.x | Serialization |
| `thiserror` / `anyhow` | 2.x / 1.x | Error handling |
| `prometheus` | 0.13 | Metrics |
| `chrono` | 0.4 | Timestamps |

## Core Patterns

### Error Handling
```rust
// Custom error enum in error.rs
#[derive(Error, Debug)]
pub enum Error {
    #[error("Kafka error: {0}")]
    Kafka(String),
    #[error("Storage error: {0}")]
    Storage(String),
    #[error("Configuration error: {0}")]
    Config(String),
}

pub type Result<T> = std::result::Result<T, Error>;
```

### Async Pattern
```rust
// All I/O is async using Tokio
pub async fn backup(&self) -> Result<()> {
    let tasks: Vec<_> = partitions
        .iter()
        .map(|p| self.replicate_partition(p.clone()))
        .collect();

    futures::future::join_all(tasks).await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    Ok(())
}
```

### Storage Trait
```rust
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn put(&self, key: &str, data: Bytes) -> Result<()>;
    async fn get(&self, key: &str) -> Result<Bytes>;
    async fn list(&self, prefix: &str) -> Result<Vec<String>>;
    async fn exists(&self, key: &str) -> Result<bool>;
    async fn delete(&self, key: &str) -> Result<()>;
}
```

## Key Types

```rust
// Manifest structures (manifest.rs)
pub struct BackupManifest {
    pub backup_id: String,
    pub created_at: i64,
    pub topics: Vec<TopicBackup>,
}

pub struct SegmentMetadata {
    pub key: String,
    pub start_offset: i64,
    pub end_offset: i64,
    pub start_timestamp: i64,
    pub end_timestamp: i64,
    pub record_count: i64,
}

// Config structures (config.rs)
pub struct BackupConfig { /* ... */ }
pub struct RestoreConfig { /* ... */ }
pub struct SourceConfig { /* ... */ }
pub struct StorageBackendConfig { /* ... */ }
```

## CLI Commands

```bash
# Backup
kafka-backup backup --config backup.yaml

# Restore
kafka-backup restore --config restore.yaml

# List backups
kafka-backup list --path s3://bucket/prefix

# Describe backup
kafka-backup describe --path s3://bucket --backup-id backup-001 --format json
kafka-backup describe --config backup.yaml --format json   # storage + backup_id from the config

# Read the messages in a backup, or in segment files (no Kafka connection)
kafka-backup read --config backup.yaml --topic orders --key customer-42 --format json
kafka-backup read segment-00000000000000000000.bin.zst

# Validate backup integrity
kafka-backup validate --path s3://bucket --backup-id backup-001 --deep
kafka-backup validate --config backup.yaml --deep

# Offset management
kafka-backup offset-reset plan --path s3://bucket --backup-id backup-001 --groups my-group
kafka-backup offset-reset execute --path s3://bucket --backup-id backup-001 --groups my-group
kafka-backup offset-reset execute --path s3://bucket --backup-id backup-001 --groups my-group \
  --config restore.yaml --cluster target   # cluster + security (incl. OAuth) from a config file

# Three-phase restore (backup + restore + offset reset)
kafka-backup three-phase-restore --config restore.yaml

# Schema Registry only (the `schema_registry` section; no Kafka connection)
kafka-backup backup --schema-only --config backup.yaml
kafka-backup restore --schema-only --config restore.yaml
kafka-backup validate-restore --schema-only --config restore.yaml   # the plan, nothing changed
```

## Storage Data Layout

```
s3://kafka-backups/
└── {prefix}/
    └── {backup_id}/
        ├── manifest.json                    # merged on every save
        ├── offsets.db                       # SQLite offset store; only with continuous: true or offset_storage:
        ├── consumer-groups-snapshot.json    # only with backup.consumer_group_snapshot: true
        ├── schema-registry/                 # only with a schema_registry section: _status.json, _manifest.json (checksums), subjects/
        ├── apicurio-registry/               # only with an apicurio_registry section: _manifest.json, _export.zip, groups/
        ├── restore/schema-registry-report.json   # written by every registry restore (…report.dry-run.json for a dry run)
        └── topics/
            └── {topic}/
                └── partition={id}/
                    ├── segment-00000000000000000000.bin.zst   # named by first offset; .lz4 / no ext for other codecs
                    └── segment-00000000000000125000.bin.zst
```

New segments sit under `topics/{topic}/{topic_id}/partition={id}/` when the broker
reports a topic ID (0.31.0). With `backup.hourly_folders` the same layout repeats
under `{backup_id}/{folder}/`, next to `{backup_id}/folders.json` and the markers
`{backup_id}/folders/{folder}.json` (`backup/folders.rs`).

Header names kafka-backup adds live in `crates/kafka-backup-core/src/offset_headers.rs`.

## Configuration Format

```yaml
mode: backup | restore
backup_id: "my-backup"

source:  # For backup
  bootstrap_servers: ["kafka:9092"]
  topics:
    include: ["orders-*"]
    exclude: ["__*"]
  security_protocol: SASL_SSL
  sasl_mechanism: SCRAM-SHA-512
  sasl_username: user
  sasl_password: ${KAFKA_PASSWORD}
  # OAuth instead (0.29.0): sasl_mechanism: OAUTHBEARER plus
  #   security: { oauth: { provider: <name>, extensions: { logicalCluster: lkc-... } } }

target:  # For restore
  bootstrap_servers: ["kafka-dr:9092"]
  # Same auth options as source

oauth:  # token providers for OAUTHBEARER clusters (docs/oauth.md)
  providers:
    <name>:
      type: oidc_client_credentials | azure_managed_identity | azure_workload_identity | file

schema_registry:  # Confluent Schema Registry: snapshot on backup, restore before the records (0.30.0; docs/schema-registry.md)
  url: https://schema-registry:8081   # backup config: the source registry; restore config: the target
  auth: { type: none | basic | mtls | oauth }   # oauth: { provider: <name>, target_sr_cluster, identity_pool_id }
  backup: { subjects: ["*"], exclude: [], fail_on_partial: false, snapshot_interval: 15m }
  restore: { strategy: preserve_ids | into_existing, rewrite_ids: false, dry_run: false }

apicurio_registry:  # Apicurio Registry 2.x / 3.x (0.30.0; docs/apicurio-registry.md)
  url: https://apicurio:8080
  api_version: v3 | v2
registry_restore:   # Apicurio targets and Confluent<->Apicurio; NOT Confluent->Confluent (that is schema_registry.restore)
  id_policy: preserve | rewrite   # rewrite needs `serializers` (per-topic framing profiles)

storage:
  backend: s3 | azure | gcs | filesystem | memory
  bucket: my-bucket
  region: us-east-1
  prefix: backups/

backup:
  compression: zstd | lz4 | none
  segment_max_bytes: 134217728  # 128MB
  on_missing_topic: fail           # or warn: skip absent literal topics, record them (0.22.0)
  max_concurrent_partitions: 8
  include_offset_headers: true  # default; adds x-original-offset / x-original-timestamp to every archived record
  isolation_level: read_committed  # default (0.25); read_uncommitted = opt-out (archives aborted records + markers, up to the HW)

restore:
  time_window_start: 1736899200000  # epoch millis (PITR)
  time_window_end: 1736985600000
  topic_mapping:
    orders: orders-recovered
  consumer_group_strategy: skip | header-based | timestamp-based | cluster-scan | manual
  strip_offset_headers: false  # true = drop the x-original-*/x-source-* headers the backup added (v0.19.0+)
  dry_run: false
```

## Performance Targets

- **Throughput:** 100+ MB/s per partition
- **Latency:** <100ms p99 for checkpoints
- **Compression ratio:** 3-5x typical Kafka data
- **Memory:** <500MB for 4 concurrent partitions

## Consumer Offset Strategies

The project solves the **offset space discontinuity problem** (source cluster offsets != target cluster offsets):

1. **skip** - Restore data only, don't touch consumer offsets
2. **header-based** - Extract original offset from `x-original-offset` header
3. **timestamp-based** - Query target for offset by timestamp
4. **cluster-scan** - Scan target `__consumer_offsets` for recommendations
5. **manual** - Report mapping only, operator-driven reset

## Three-Phase Restore

For exact consumer offset recovery:
1. **Phase 1 (Backup):** Store original offset in message headers (`include_offset_headers`, default `true`; `restore.strip_offset_headers` is the opt-out on the way back)
2. **Phase 2 (Restore):** Produce records, track source→target offset mapping
3. **Phase 3 (Reset):** Apply offset resets using generated mapping

## Important Design Decisions

- **kafka-protocol crate** used for raw protocol control (not rdkafka/librdkafka)
- **object_store crate** for unified cloud storage abstraction
- **SQLite** for checkpoint persistence (synced to cloud storage)
- **Mini-batching** (128MB segments) to reduce I/O operations
- **At-least-once semantics** - safe to re-process overlap on resume
- **Circuit breaker** pattern for transient failure handling

## Documentation Reference

| Doc | Purpose |
|-----|---------|
| `docs/mvp-prd.md` | Core MVP requirements |
| `docs/performance-prd.md` | Performance targets |
| `docs/restore_prd_v1.md` | Restore feature spec |
| `docs/configuration.md` | Complete config reference |
| `docs/storage_guide.md` | Storage backend setup |
| `docs/oauth.md` | OAuth (SASL/OAUTHBEARER) providers, token cache, Confluent Cloud + Entra ID |
| `docs/schema-registry.md` | Schema Registry backup/restore: strategies, mode guard, report, tested versions |
| `docs/apicurio-registry.md` | Apicurio backup/restore, `registry_restore`, serializer profiles, tested versions |
| `docs/restore_guide.md` | Restore examples |
| `docs/Three_Phase_Restore_Guide.md` | Offset recovery system |
| `docs/Offset_Remapping_Deep_Dive.md` | Offset mapping technical details |
| `docs/quickstart.md` | Getting started |

## Development Notes

### Adding a New CLI Command
1. Create `commands/{command}.rs` in kafka-backup-cli
2. Add command struct with clap derive macros
3. Implement `run()` async method
4. Register in `main.rs` command enum

### Adding a New Storage Backend
1. Implement `StorageBackend` trait in `storage/`
2. Add variant to `StorageBackendConfig` enum
3. Update `create_backend()` factory function
4. Add configuration parsing in `config.rs`

### OAuth wiring
Every command that connects to Kafka calls `commands::oauth::apply(&mut config)`
(or `apply_cluster`) right after parsing, before `populate_sasl_plugin` and
before any engine or client is built. A new connecting command must do the
same; `tests/oauth_cli_test.rs` lists the commands (`CONNECTING_COMMANDS`).
Never log or `Debug`-print a token or `Secret` value
(`tests/oauth_redaction_test.rs` checks every log line at TRACE).

### Schema Registry wiring
`backup`, `restore`, `three-phase-restore` and `validate-restore` go through
`commands::schema_registry` (CLI) and `kafka_backup_core::schema_registry::run`
(core). The registry is restored **before** any Kafka client is built for the
records; a registry failure must stop the command before a record is produced
(`tests/schema_registry_cli.rs` counts Kafka connections). `oauth::apply` runs
first: it attaches the shared token cache to `schema_registry.auth`.
Only reads are retried; a write is sent once. Never weaken the mode guard:
every mode the restore changes is put back on success, failure and
cancellation, and a mode someone else changed is left alone.

Two restore engines, routed by `commands::registry_restore::route`:
`schema_registry::restore` for Confluent-to-Confluent, and
`registry_restore::engine` for an Apicurio target and for restores between
the two registries (it installs a `RecordTransform` on `restore` and keeps a
local journal beside `restore.checkpoint_state`). Both plan before either
changes a registry. Real-registry tests for the second engine:
`tests/registry-restore-test-infra/run.sh` (Java serializer oracle, needs
Maven) and `cli-e2e.sh`, run by `.github/workflows/registry-restore-e2e.yml`.

Tests: `--test schema_registry_tests` (mocked, in CI's unit job),
`tests/schema_registry_cli.rs`, and the `#[ignore]` real-registry suite
`--test schema_registry_real` plus `tests/schema-registry-test-infra/e2e/run.sh`
(official Confluent clients), both run per registry version by
`.github/workflows/schema-registry-e2e.yml` and locally by
`tests/schema-registry-test-infra/matrix.sh`. Do not name a test in the core
integration suite with `tls` or `sasl_` in its path: CI skips those.

### Adding Compression Algorithm
1. Add to `CompressionAlgorithm` enum in `compression.rs`
2. Implement compress/decompress functions
3. Update segment writer/reader

## Testing

```bash
# Unit tests
cargo test

# Integration tests (requires Docker for testcontainers)
cargo test --features integration

# Specific test
cargo test test_backup_engine

# With logging
RUST_LOG=debug cargo test -- --nocapture
```

## Common Tasks

### Debug a failing backup
```bash
RUST_LOG=kafka_backup_core=debug cargo run -p kafka-backup-cli -- backup --config config.yaml
```

### Inspect a backup manifest
```bash
cargo run -p kafka-backup-cli -- describe --path /path/to/backups --backup-id my-backup --format json
```

### Validate backup integrity
```bash
cargo run -p kafka-backup-cli -- validate --path s3://bucket --backup-id my-backup --deep
```
