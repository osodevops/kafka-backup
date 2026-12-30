# Kafka Backup Restore Guide

A comprehensive guide to restoring Kafka topics from backups with full control over timing, filtering, offset management, and recovery options.

---

## Table of Contents

1. [Overview](#overview)
2. [Restore Modes](#restore-modes)
3. [Configuration Reference](#configuration-reference)
4. [Point-in-Time Restore](#point-in-time-restore)
5. [Topic and Partition Filtering](#topic-and-partition-filtering)
6. [Topic Auto-Creation](#topic-auto-creation)
7. [Consumer Offset Management](#consumer-offset-management)
8. [Resumable Restores](#resumable-restores)
9. [Dry-Run Validation](#dry-run-validation)
10. [CLI Commands](#cli-commands)
11. [Use Cases](#use-cases)
12. [Best Practices](#best-practices)
13. [Troubleshooting](#troubleshooting)

---

## Overview

The Kafka Backup Restore Engine enables recovery of backed-up topics with:

- **Point-in-Time Restore (PITR)**: Recover data from any timestamp with millisecond precision
- **Flexible Filtering**: Restore specific topics, partitions, or time windows
- **Offset Management**: Multiple strategies for handling consumer group offsets
- **Resumable Operations**: Checkpoint-based restore for handling large datasets or interruptions
- **Safety Features**: Dry-run validation, offset protection, and topic remapping

### Key Differentiators

| Feature | Description |
|---------|-------------|
| PITR | Millisecond-precision timestamp filtering |
| Partition Remapping | Restore to different partition layouts |
| Offset Strategies | 5 different consumer offset handling strategies |
| Dry-Run Mode | Validate before writing to target |
| Checkpointing | Resume after failures without re-processing |
| Pattern Matching | Glob and regex topic filtering |

### Record Fidelity

A restored record carries the source record's key, value, timestamp and
headers verbatim:

| Field | Preserved | Notes |
|-------|-----------|-------|
| Key | ✅ | A null key stays null; an empty key stays empty |
| Value | ✅ | A null value (tombstone) stays null; an empty value stays empty |
| Timestamp | ✅ | Re-produced as the record's create timestamp |
| Headers | ✅ | Order preserved. A **null** header value stays null and an **empty** one stays empty — they are different values to a consumer ([#155](https://github.com/osodevops/kafka-backup/issues/155), fixed in 0.18.0) |
| Offset | ➖ | Offsets are assigned by the target cluster; see [Consumer Offset Management](#consumer-offset-management) for mapping them back |

Things that can make a restored record differ from its source:

- **Injected headers.** `backup.include_offset_headers` (default `true`) adds
  `x-original-offset` and `x-original-timestamp` to every *archived* record;
  set it to `false` on the backup for a header-for-header identical archive,
  or set `restore.strip_offset_headers: true` to drop them from an archive
  that already has them. On the restore side,
  `include_original_offset_header: true` or
  `consumer_group_strategy: header-based` add `x-original-offset`,
  `x-original-timestamp` and `x-source-partition` to every produced record.
  See [Offset-tracking headers](configuration.md#offset-tracking-headers).
- **Duplicate header keys** (two headers with the same key on one record) are
  currently collapsed to the last one at backup time
  ([#156](https://github.com/osodevops/kafka-backup/issues/156)).
- **Archives written before 0.18.0** store a null header value as an empty
  one; nothing in those archives records the difference, so re-run the
  backup with 0.18.0 or later where it matters.

---

## Restore Modes

### Full Restore

Restore all data from a backup:

```yaml
mode: restore
backup_id: "backup-2025-01-15"

target:
  bootstrap_servers:
    - localhost:9092
  topics:
    include:
      - "*"  # All topics

storage:
  backend: filesystem
  path: /var/lib/kafka-backup/data
```

### Time-Windowed Restore (PITR)

Restore records within a specific time range:

```yaml
restore:
  time_window_start: 1705312800000  # 2024-01-15 10:00:00 UTC
  time_window_end: 1705316400000    # 2024-01-15 11:00:00 UTC
```

### Filtered Restore

Restore specific topics and/or partitions:

```yaml
target:
  topics:
    include:
      - orders
      - "payments-*"
    exclude:
      - "*-test"

restore:
  source_partitions:
    - 0
    - 1
```

### Remapped Restore

Restore to different topic/partition layout:

```yaml
restore:
  topic_mapping:
    orders: orders-recovered
    payments: payments-clone

  partition_mapping:
    0: 0
    1: 2
    2: 4
```

### Dry-Run Mode

Validate without writing:

```yaml
restore:
  dry_run: true
```

---

## Configuration Reference

### Complete Restore Configuration

```yaml
mode: restore
backup_id: "backup-2025-01-15"

# Target Kafka cluster
target:
  bootstrap_servers:
    - kafka-1:9092
    - kafka-2:9092

  security:
    security_protocol: SASL_SSL
    sasl_mechanism: PLAIN
    sasl_username: restore-user
    sasl_password: ${KAFKA_PASSWORD}
    ssl_ca_location: /etc/ssl/ca.pem

  topics:
    include:
      - orders
      - payments
      - "events-*"
      - "~transactions-\\d+"  # Regex pattern
    exclude:
      - "*-internal"
      - "__*"

# Storage backend
storage:
  backend: s3
  bucket: kafka-backups
  region: us-east-1
  prefix: prod-cluster

# Restore options
restore:
  # Time filtering (PITR)
  time_window_start: 1705312800000
  time_window_end: 1705316400000

  # Partition filtering
  source_partitions:
    - 0
    - 1
    - 2

  # Remapping
  topic_mapping:
    orders: orders-recovered
  partition_mapping:
    0: 0
    1: 2

  # Offset handling
  consumer_group_strategy: header-based
  include_original_offset_header: true
  strip_offset_headers: false      # true = drop the x-original-*/x-source-* headers the backup added

  # Safety
  dry_run: false

  # Performance
  max_concurrent_partitions: 4
  produce_batch_size: 1000
  rate_limit_records_per_sec: 50000

  # Checkpointing
  checkpoint_state: /var/lib/kafka-backup/restore-checkpoint.json
  checkpoint_interval_secs: 60

  # Offset reset (dangerous)
  reset_consumer_offsets: false
  consumer_groups: []

  # Reporting
  offset_report: /var/lib/kafka-backup/offset-mapping.json
```

### Configuration Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `time_window_start` | i64 | None | Start timestamp (epoch ms) for PITR |
| `time_window_end` | i64 | None | End timestamp (epoch ms) for PITR |
| `source_partitions` | [i32] | None | Specific partitions to restore |
| `partition_mapping` | {i32: i32} | {} | Source to target partition mapping |
| `topic_mapping` | {str: str} | {} | Source to target topic mapping |
| `consumer_group_strategy` | enum | skip | Offset handling strategy |
| `dry_run` | bool | false | Validate without writing |
| `include_original_offset_header` | bool | false | Set `x-original-offset` / `x-original-timestamp` / `x-source-partition` on produced records, in place of archived ones |
| `strip_offset_headers` | bool | false | Remove the headers the backup added (`backup.include_offset_headers`, default on) so restored records match the source header-for-header |
| `max_concurrent_partitions` | usize | 4 | Parallel partition restores |
| `produce_batch_size` | usize | 1000 | Records per produce batch at most |
| `produce_max_batch_bytes` | usize | 1048576 | Uncompressed bytes per produce batch at most; also capped below the target topic's `max.message.bytes` |
| `rate_limit_records_per_sec` | u64 | None | Rate limit for the whole restore (records/sec), shared by all partitions |
| `rate_limit_bytes_per_sec` | u64 | None | Rate limit for the whole restore (bytes/sec), shared by all partitions |
| `idempotent_producer` | bool | true | Idempotent produce: retries are de-duplicated by the broker (requires `produce_acks: -1`; falls back with a warning when not permitted) |
| `checkpoint_state` | path | None | Checkpoint file for resume |
| `checkpoint_interval_secs` | u64 | 60 | Checkpoint save interval |
| `reset_consumer_offsets` | bool | false | Auto-reset consumer offsets |
| `consumer_groups` | [str] | [] | Groups to reset |
| `offset_report` | path | None | Offset mapping output file |

---

## Point-in-Time Restore

### Understanding PITR

Point-in-Time Restore allows you to recover data from a specific moment, useful for:

- **Corruption Recovery**: Restore data before a bug introduced bad records
- **Compliance**: Restore data state as of a specific date
- **Testing**: Restore a snapshot for load testing

### Timestamp Semantics

- Timestamps are in **epoch milliseconds** (Unix timestamp * 1000)
- Filtering is **inclusive**: `timestamp >= start AND timestamp <= end`
- Both `start` and `end` are optional (unbounded if omitted)

### Converting Timestamps

```bash
# Get current epoch milliseconds
date +%s%3N

# Convert ISO 8601 to epoch milliseconds
date -d "2024-01-15T10:00:00Z" +%s%3N
# Output: 1705312800000

# Convert epoch to human-readable
date -d @1705312800 --utc
# Output: Mon Jan 15 10:00:00 UTC 2024
```

### PITR Configuration Examples

#### Restore Last Hour

```yaml
restore:
  # Calculate: current_time - 3600000 (1 hour in ms)
  time_window_start: 1705309200000
  time_window_end: 1705312800000
```

#### Restore Specific Day

```yaml
restore:
  time_window_start: 1705276800000  # 2024-01-15 00:00:00 UTC
  time_window_end: 1705363199999    # 2024-01-15 23:59:59.999 UTC
```

#### Restore Before Corruption

```yaml
restore:
  # Corruption detected at 15:30:00, restore up to 15:00:00
  time_window_end: 1705330800000  # 2024-01-15 15:00:00 UTC
  # No start time = from beginning of backup
```

### PITR Segment Filtering

The restore engine optimizes PITR by:

1. **Segment-level filtering**: Only reads segments that overlap the time window
2. **Record-level filtering**: Filters individual records within overlapping segments

This minimizes I/O and processing time for narrow time windows.

---

## Topic and Partition Filtering

### Topic Filtering

#### Glob Patterns (Default)

```yaml
topics:
  include:
    - orders           # Exact match
    - "payments-*"     # Wildcard: payments-v1, payments-v2, etc.
    - "*-events"       # Wildcard: user-events, order-events, etc.
    - "??-topic"       # Single char: us-topic, eu-topic, etc.
```

#### Regex Patterns (Prefix with `~`)

```yaml
topics:
  include:
    - "~orders-\\d+"           # orders-1, orders-123, etc.
    - "~^(payments|billing)$"  # Exact: payments OR billing
    - "~.*-v[0-9]+$"           # Versioned topics: topic-v1, topic-v2
```

#### Combining Include and Exclude

```yaml
topics:
  include:
    - "*"  # Start with all topics
  exclude:
    - "__*"           # Exclude internal topics
    - "*-changelog"   # Exclude Kafka Streams changelogs
    - "~.*-test$"     # Exclude topics ending in -test
```

### Partition Filtering

Restore only specific partitions:

```yaml
restore:
  source_partitions:
    - 0
    - 1
    - 2
```

This is useful for:
- Restoring a single corrupted partition
- Parallel restore across multiple processes
- Testing with subset of data

### Partition Remapping

Map source partitions to different target partitions:

```yaml
restore:
  partition_mapping:
    0: 0   # Source 0 -> Target 0
    1: 2   # Source 1 -> Target 2
    2: 4   # Source 2 -> Target 4
```

Use cases:
- Changing partition count
- Load balancing across different partition layout
- Testing specific partition scenarios

### Topic Remapping

Restore to different topic names:

```yaml
restore:
  topic_mapping:
    orders: orders-recovered
    payments: payments-backup
    events: events-clone
```

---

## Topic Auto-Creation

When restoring to a new cluster or with topic remapping, target topics may not exist. The `create_topics` option automatically creates missing topics before restore begins.

### Configuration

```yaml
restore:
  # Enable auto-creation of missing topics
  create_topics: true

  # Replication factor for created topics (optional)
  # -1 = use broker default
  default_replication_factor: 3

  # Topics will be created with names from topic_mapping
  topic_mapping:
    orders: orders-restored
    payments: payments-restored
```

### How It Works

1. **Topic Discovery**: Before restore starts, the engine identifies all target topics
2. **Existence Check**: Fetches cluster metadata to find existing topics
3. **Creation**: Missing topics are created via Kafka's CreateTopics API
4. **Partition Count**: Derived from the backup manifest (matches source topic)
5. **Metadata Propagation**: Waits for topic metadata to propagate before producing
6. **Restore Proceeds**: Normal restore flow continues once topics are ready

### Partition Count

The number of partitions for auto-created topics is determined from the backup:

| Source Topic | Partitions in Backup | Created Topic |
|--------------|---------------------|---------------|
| `orders` | 6 | `orders-restored` with 6 partitions |
| `payments` | 3 | `payments-restored` with 3 partitions |

### Replication Factor

The replication factor can be configured:

| Setting | Behavior |
|---------|----------|
| Not specified | Uses broker default (`-1`) |
| `-1` | Explicitly use broker default |
| `1` | Single replica (development) |
| `3` | Three replicas (production) |

### Error Handling

| Scenario | Behavior |
|----------|----------|
| Topic already exists | Skipped silently (no error) |
| Creation fails | Error with details, restore aborted |
| Insufficient permissions | Clear error about required ACLs |
| Metadata timeout | Retry with backoff, fail after 30s |

### Example: Disaster Recovery to New Cluster

```yaml
mode: restore
backup_id: "production-backup-2025-01-15"

target:
  bootstrap_servers:
    - dr-cluster.example.com:9092
  topics:
    include:
      - "*"

storage:
  backend: s3
  bucket: kafka-backups
  region: us-east-1

restore:
  # Create all topics in the new cluster
  create_topics: true
  default_replication_factor: 3

  # Optional: rename to indicate DR copy
  topic_mapping:
    orders: orders-dr
    payments: payments-dr
```

---

## Consumer Offset Management

### Overview

Consumer group offsets track consumption progress. During restore, you have several options for handling offsets:

| Strategy | Action | Use Case |
|----------|--------|----------|
| `skip` | Don't touch offsets | Replay data, existing offsets OK |
| `header-based` | Store in message headers | Exact recovery with app support |
| `timestamp-based` | Calculate from timestamps | Approximate recovery |
| `cluster-scan` | Scan target cluster | Post-restore mapping |
| `manual` | Report only | Operator-driven reset |

### Strategy: Skip (Default)

```yaml
restore:
  consumer_group_strategy: skip
```

- **Behavior**: Restore data only, don't modify consumer offsets
- **Result**: Consumer groups continue from their existing committed offsets
- **Use Case**: Replaying data where consumers should pick up from where they left off

### Strategy: Header-Based

```yaml
restore:
  consumer_group_strategy: header-based
  include_original_offset_header: true
```

- **Behavior**: Adds the source offset to every restored record as the `x-original-offset` header. The backup itself already archives that header by default (`backup.include_offset_headers: true`), so `header-based` works without any restore-side flag; `include_original_offset_header: true` merely forces the restore-side set on.
- **Result**: Applications can read the original offset from headers
- **Use Case**: Exact offset recovery when applications support header-based seeking

**Headers Added** (values are **binary little-endian**, not strings; most Kafka UIs show them as blank or unreadable text). Each record carries one of each, in place of the ones in the archive:
```
x-original-offset:    i64 LE, 8 bytes   (e.g. 12345)
x-original-timestamp: i64 LE, 8 bytes   (epoch ms, e.g. 1705312800000)
x-source-partition:   i32 LE, 4 bytes   (source partition number)
```

**Application-Side Usage (Java):**
```java
ConsumerRecord<String, String> record = ...;
Header offsetHeader = record.headers().lastHeader("x-original-offset");
long originalOffset = ByteBuffer.wrap(offsetHeader.value())
    .order(ByteOrder.LITTLE_ENDIAN)
    .getLong();
```

**Python (confluent-kafka):**
```python
headers = dict(message.headers())
original_offset = int.from_bytes(headers["x-original-offset"], "little")
```

To restore records *without* any of these headers (header-for-header identical to the source) set `strip_offset_headers: true` — see [Record Fidelity](#record-fidelity).

### Strategy: Timestamp-Based

```yaml
restore:
  consumer_group_strategy: timestamp-based
```

- **Behavior**: Uses Kafka's timestamp-based offset seeking
- **Result**: Consumer groups can seek to approximate positions
- **Use Case**: When you need approximate positioning without header support

### Strategy: Manual

```yaml
restore:
  consumer_group_strategy: manual
  offset_report: ./offset-mapping.json
```

- **Behavior**: Generates offset mapping report only
- **Result**: Report shows source/target offset mappings
- **Use Case**: Operator reviews and manually resets offsets

### Viewing Offset Mapping

```bash
kafka-backup show-offset-mapping \
  --path /var/lib/kafka-backup/data \
  --backup-id backup-2025-01-15
```

**Output:**
```
╔══════════════════════════════════════════════════════════════════════════════════════╗
║                              OFFSET MAPPING REPORT                                   ║
╠══════════════════════════════════════════════════════════════════════════════════════╣
║ Backup ID: backup-2025-01-15                                                         ║
╠══════════════════════════════════════════════════════════════════════════════════════╣
║ Topic/Partition    │ Source Offset Range     │ First Timestamp        │ Last Timestamp          ║
╠════════════════════╪═════════════════════════╪════════════════════════╪═════════════════════════╣
║ orders/0           │ 1000 - 5000             │ 2024-01-15 10:00:00    │ 2024-01-15 11:00:00     ║
║ orders/1           │ 1500 - 4500             │ 2024-01-15 10:00:05    │ 2024-01-15 10:59:55     ║
╚══════════════════════════════════════════════════════════════════════════════════════╝

To reset consumer group offsets, use the following commands:

# Reset to start of backup for orders/0
kafka-consumer-groups --bootstrap-server <BROKER> \
  --group <GROUP_NAME> \
  --topic orders:0 \
  --reset-offsets --to-offset 1000 --execute
```

### Automatic Offset Reset (Dangerous)

```yaml
restore:
  reset_consumer_offsets: true
  consumer_groups:
    - my-consumer-group
    - another-group
```

or, to take the groups from the snapshot the backup wrote
(`backup.consumer_group_snapshot: true` or `kafka-backup snapshot-groups`):

```yaml
restore:
  auto_consumer_groups: true   # implies reset_consumer_offsets
```

`kafka-backup snapshot-groups --config backup.yaml` lists the groups on every
broker and reads each group's offsets from its coordinator, so one bootstrap
server is enough. If a broker cannot be listed or a group's offsets cannot be
read, it exits non-zero and leaves the previous snapshot in place rather than
saving one that is missing groups; re-run it once the cluster is healthy.

**WARNING**: This modifies `__consumer_offsets` on the target cluster. Only use with explicit understanding of the implications.

How it is applied:

1. The data restore runs first and builds the source→target offset mapping
   (the restore engine itself never touches `__consumer_offsets`).
2. Once all data is restored, `kafka-backup restore` (and
   `kafka-backup three-phase-restore`, which is the explicit equivalent)
   generates the offset reset plan from that mapping and commits the
   translated offsets to the target — once. A `Consumer Group Offset Reset
   (Phase 3)` summary is printed with the groups, partitions and any errors.
   With explicit `consumer_groups`, the groups' committed offsets are read
   from the target cluster (useful when source and target are the same
   cluster, or the offsets were migrated) and each one is translated through
   `topic_mapping` / `partition_mapping`: a commit on `orders:0` restored as
   `orders-restored:0` is committed on `orders-restored:0`, in that topic's
   offset space. Commits already on a topic the restore renamed *into*, and
   repartitioned topics, are left unchanged. Groups from the snapshot
   (`auto_consumer_groups`) are translated the same way.
3. If any commit fails the command **exits non-zero** even though the data
   restore succeeded, so automation notices. The most common failure is
   `error code 25 (UNKNOWN_MEMBER_ID …)`: the group still has active
   consumers on the target. Stop them, then re-run the reset with
   `kafka-backup offset-reset execute` (or the restore again — re-applying
   the same offsets is idempotent).

Consumer groups on the target must be **inactive** when the offsets are
applied — the same rule MirrorMaker 2 and Confluent Replicator follow.

---

## Resumable Restores

### Overview

Large restores can take hours or days. Checkpointing enables:

- **Resume after failure**: Continue from last checkpoint
- **Planned interruptions**: Stop and resume later
- **Progress tracking**: Monitor restore progress

### Configuration

```yaml
restore:
  checkpoint_state: /var/lib/kafka-backup/restore-checkpoint.json
  checkpoint_interval_secs: 60
  checkpoint_storage: local     # local (default) | remote | both
  # restore_id: orders-dr-2025  # names the remote copy; derived by default
```

| Option | Default | Description |
|--------|---------|-------------|
| `checkpoint_state` | none | Local checkpoint file. Written atomically (temp file, fsync, rename), so a crash never leaves a partial file |
| `checkpoint_interval_secs` | 60 | Seconds between saves while the restore runs; the checkpoint is also saved after every topic and when the run stops |
| `checkpoint_storage` | `local` | `remote` keeps the checkpoint in backup storage at `{backup_id}/restore-checkpoints/{restore_id}.json`, so a restarted pod without the local file resumes; `both` writes both (`both` requires `checkpoint_state`) |
| `restore_id` | derived | Names the remote checkpoint. Default: a digest of the backup id, the target bootstrap servers and the restore configuration, so re-running the same restore finds it |

The checkpoint file is created as soon as the restore starts (before
anything is produced), not only after the first topic.

### What the checkpoint records

The checkpoint only ever describes work the target acknowledged:

- a segment is listed in `segments_completed` once **all** its records were
  acknowledged (on the repartitioning path too, where a segment's records
  go to several writers);
- each source partition records `last_source_offset_acked` (the source
  offset of its last acknowledged record) and `target_hw_after_ack` (the
  target partition's high watermark after that acknowledgement; before the
  first batch, the high watermark when the restore started);
- `records_restored` and `bytes_restored` count acknowledged records;
- `stopped_cleanly` is `true` once the run stopped by itself (finished or
  failed) with nothing in flight.

When one partition fails, the other partitions of the topic stop after the
batch they have in flight and are awaited before the error is reported, so
the saved checkpoint matches the target exactly.

### Checkpoint File Format

```json
{
  "backup_id": "backup-2025-01-15",
  "start_time": 1705312800000,
  "last_checkpoint_time": 1705313400000,
  "segments_completed": [
    "backup-2025-01-15/topics/orders/partition=0/segment-00000000000000000000.bin"
  ],
  "segments_in_progress": [],
  "records_restored": 125000,
  "bytes_restored": 52428800,
  "config_hash": "abc123...",
  "restore_id": "3f9c1e0a5b7d2c4e",
  "partitions": {
    "orders:0": {
      "source_topic": "orders",
      "source_partition": 0,
      "target_topic": "orders",
      "target_partition": 0,
      "last_source_offset_acked": 124999,
      "target_hw_after_ack": 125000,
      "records_acked": 125000,
      "bytes_acked": 52428800
    }
  },
  "stopped_cleanly": false
}
```

### Resuming a Restore

Run the same restore again (same configuration: a changed configuration
starts over). The engine:

1. Loads the checkpoint (the newer of the local and remote copies).
2. If the previous run did not stop cleanly, waits until
   `checkpoint_interval_secs` + `produce_timeout_ms` + 5 s have passed since
   its last save, so requests it had in flight cannot land later.
3. Skips completed segments, and inside a partially restored segment the
   records at or below `last_source_offset_acked`.
4. Compares each target partition's high watermark with
   `target_hw_after_ack`. Records written after the last save (the
   difference) are read back from the target and compared, record by
   record (key, value, headers), with the records the restore would
   produce next; matching records are skipped and mapped, not produced
   again. The resumed restore therefore writes **no duplicates and misses
   nothing**.
5. Fails with a clear error instead of guessing when the target was
   changed by someone else: a high watermark below the recorded one (topic
   deleted, recreated or truncated), a record that does not match, or more
   extra records than the backup has left ("another writer").

`purge_topics` is not applied again when resuming a checkpoint with
progress (it would delete the records already restored).

Limitations:

- The repartitioning path resumes at segment granularity: records of a
  segment that was not completely acknowledged are produced again.
- When several source partitions are mapped onto one target partition
  (`partition_mapping`), their high watermark cannot be attributed, so
  records acknowledged after the last save may be produced again (a
  warning is logged).

```bash
# Initial restore (interrupted)
kafka-backup restore --config restore.yaml
# killed, OOM, node drained ...

# Resume
kafka-backup restore --config restore.yaml
# INFO Loaded restore checkpoint from ...: 150 segments completed, 125000 records restored
# INFO Resuming orders[0] -> orders[0]: 2000 record(s) were acknowledged after the last
#      checkpoint save; verifying them against the target before continuing
```

### Checkpoint Best Practices

1. **Kubernetes:** use `checkpoint_storage: remote` (or `both`) so a
   rescheduled pod resumes without a persistent volume
2. **Set an appropriate interval**: 60s is good for most cases; a shorter
   interval shortens the wait after a crash
3. **Clean up** checkpoint files after a successful restore
4. **Don't modify config** between resume attempts, and don't let other
   producers write to the target topics during the restore

---

## Dry-Run Validation

### Overview

Always validate restore configurations before execution:

```yaml
restore:
  dry_run: true
```

Or use the CLI command:

```bash
kafka-backup validate-restore --config restore.yaml
```

### What Gets Validated

- **Backup existence**: Manifest can be loaded
- **Topic filtering**: Topics match configuration
- **Partition filtering**: Partitions are valid
- **Time window**: Overlapping segments exist
- **Configuration**: All settings are valid

### Validation Report

```
╔══════════════════════════════════════════════════════════════════════╗
║                    RESTORE VALIDATION REPORT                         ║
╠══════════════════════════════════════════════════════════════════════╣
║ Status:         ✓ VALID                                              ║
║ Backup ID:      backup-2025-01-15                                    ║
╠══════════════════════════════════════════════════════════════════════╣
║                         RESTORE SUMMARY                              ║
╠══════════════════════════════════════════════════════════════════════╣
║ Topics to restore:    5                                              ║
║ Segments to process:  156                                            ║
║ Records to restore:   45,234,567                                     ║
║ Bytes to restore:     12.5 GB                                        ║
╠══════════════════════════════════════════════════════════════════════╣
║                           TIME RANGE                                 ║
╠══════════════════════════════════════════════════════════════════════╣
║ From: 2024-01-15 10:00:00 UTC                                        ║
║ To:   2024-01-15 11:00:00 UTC                                        ║
╠══════════════════════════════════════════════════════════════════════╣
║                    CONSUMER OFFSET ACTIONS                           ║
╠══════════════════════════════════════════════════════════════════════╣
║ • Original offsets will be stored in message headers                 ║
╚══════════════════════════════════════════════════════════════════════╝
```

### Output Formats

```bash
# Text (default)
kafka-backup validate-restore --config restore.yaml

# JSON (for automation)
kafka-backup validate-restore --config restore.yaml --format json

# YAML
kafka-backup validate-restore --config restore.yaml --format yaml
```

---

## CLI Commands

### restore

Run a restore operation:

```bash
kafka-backup restore --config restore.yaml
```

### validate-restore

Validate restore configuration without executing:

```bash
kafka-backup validate-restore --config restore.yaml [--format text|json|yaml]
```

### describe

Show detailed backup information:

```bash
kafka-backup describe --path /storage --backup-id BACKUP_ID [--format text|json|yaml]
```

### show-offset-mapping

Display offset mappings for consumer group reset:

```bash
kafka-backup show-offset-mapping --path /storage --backup-id BACKUP_ID [--format text|json|yaml|csv]
```

---

## Use Cases

### Use Case 1: Disaster Recovery

**Scenario**: Topic `orders` was accidentally deleted.

```yaml
mode: restore
backup_id: "backup-2025-01-15"

target:
  bootstrap_servers:
    - localhost:9092
  topics:
    include:
      - orders

storage:
  backend: s3
  bucket: kafka-backups

restore:
  consumer_group_strategy: skip
```

### Use Case 2: Point-in-Time Recovery

**Scenario**: Bug introduced bad data at 15:30. Restore good data to a new topic.

```yaml
mode: restore
backup_id: "backup-2025-01-15"

target:
  bootstrap_servers:
    - localhost:9092
  topics:
    include:
      - transactions

storage:
  backend: s3
  bucket: kafka-backups

restore:
  time_window_end: 1705330800000  # Before 15:30
  topic_mapping:
    transactions: transactions-recovered
  dry_run: false
```

### Use Case 3: Environment Cloning

**Scenario**: Clone production data to staging for testing.

```yaml
mode: restore
backup_id: "backup-2025-01-15"

target:
  bootstrap_servers:
    - staging-kafka:9092
  topics:
    include:
      - orders
      - payments
      - inventory

storage:
  backend: s3
  bucket: kafka-backups

restore:
  topic_mapping:
    orders: orders-staging
    payments: payments-staging
    inventory: inventory-staging
  consumer_group_strategy: timestamp-based
  rate_limit_records_per_sec: 10000
```

### Use Case 4: Partition-Level Recovery

**Scenario**: Partition 2 of `high-volume-topic` is corrupted.

```yaml
mode: restore
backup_id: "backup-2025-01-15"

target:
  bootstrap_servers:
    - localhost:9092
  topics:
    include:
      - high-volume-topic

storage:
  backend: filesystem
  path: /var/lib/kafka-backup

restore:
  source_partitions:
    - 2
  consumer_group_strategy: skip
```

### Use Case 5: Cross-Cluster Migration

**Scenario**: Migrate from on-prem to cloud Kafka.

```yaml
mode: restore
backup_id: "backup-2025-01-15"

target:
  bootstrap_servers:
    - pkc-12345.us-east-1.aws.confluent.cloud:9092
  security:
    security_protocol: SASL_SSL
    sasl_mechanism: PLAIN
    sasl_username: ${CONFLUENT_KEY}
    sasl_password: ${CONFLUENT_SECRET}
  topics:
    include:
      - "*"
    exclude:
      - "__*"

storage:
  backend: s3
  bucket: kafka-backups

restore:
  consumer_group_strategy: header-based
  include_original_offset_header: true
  max_concurrent_partitions: 8
```

---

## Best Practices

### 1. Always Validate First

```bash
kafka-backup validate-restore --config restore.yaml
```

### 2. Restore to Different Topic First

```yaml
restore:
  topic_mapping:
    orders: orders-recovered
```

Then validate data before switching traffic.

### 3. Use Rate Limiting for Production

```yaml
restore:
  rate_limit_records_per_sec: 50000
```

### 4. Enable Checkpointing for Large Restores

```yaml
restore:
  checkpoint_state: ./checkpoint.json
  checkpoint_interval_secs: 60
```

### 5. Monitor Progress

```bash
# Watch checkpoint file
watch -n 5 'cat checkpoint.json | jq .records_restored'

# Check health endpoint (if enabled)
curl http://localhost:9090/health
```

### 6. Plan Consumer Group Reset

Before restore:
1. Stop consumers
2. Plan offset reset strategy
3. Test on non-production first

After restore:
1. Verify data integrity
2. Reset consumer offsets if needed
3. Start consumers

---

## Troubleshooting

### Restore performance summary

From 0.27.3, restore logs show restored records, exact payload bytes,
bytes/s and MiB/s, segments read, and errors. Payload bytes are key plus value
lengths after filtering and transformations; they exclude headers, protocol
overhead and compression. They match `kafka_restore_bytes_total`, rather than
the size of the compressed objects read from storage. Tombstones contribute
only their key length. A failed batch adds no records or bytes; acknowledged
work before a later failure remains visible.

On resume, completed checkpoint segments are skipped. Records in an unsaved
tail that are verified as already present on the target count once as restored,
as in the restore report and Prometheus counters; they are not produced again.
Dry runs report planned work and do not print a restore performance summary.

Backup compression ratios, segments written, checkpoint latencies and segment
write latencies do not apply to this summary and are no longer shown.

### "Backup not found"

```
Error: Could not load manifest for backup 'backup-2025-01-15'
```

**Solutions:**
1. Verify backup exists: `kafka-backup list --path /storage`
2. Check backup_id spelling
3. Verify storage credentials

### "No topics matched"

```
WARN No topics matched for restore
```

**Solutions:**
1. Check topic patterns in config
2. Use `kafka-backup describe` to see available topics
3. Verify exclude patterns aren't too broad

### "No segments match time window"

**Solutions:**
1. Verify time window overlaps backup data
2. Use `kafka-backup describe` to see time range
3. Ensure timestamps are in milliseconds

### "Connection refused"

**Solutions:**
1. Verify Kafka is running
2. Check bootstrap_servers
3. Verify network connectivity
4. Check security configuration

### "Produce timeout"

**Solutions:**
1. Reduce `max_concurrent_partitions`
2. Reduce `produce_batch_size`
3. Add rate limiting
4. Check target cluster capacity

### Memory use

Since 0.32.0 the memory of a restore does not depend on the number of records.
For each partition restored at the same time (`max_concurrent_partitions`) it
holds:

- one compressed segment object, and about 16 MB of decoded records. A
  segment compressed with lz4 is also held uncompressed (up to
  `segment_max_bytes` of the backup, 128 MB by default); zstd, the default, is
  decompressed as it is read;
- the offset mapping: 24 bytes per run of consecutive offsets. A topic without
  gaps in its offsets needs a handful of runs. A compacted topic, or one
  written by small transactions, needs one run per gap, at worst one per
  record.

To use less, lower `max_concurrent_partitions`.

### Enable Debug Logging

```bash
RUST_LOG=kafka_backup_core=debug kafka-backup restore --config restore.yaml
```

### Validation message counts

`validation run` checks the configured Kafka target; its “restored” count is
a bounded scan of visible `read_committed` application records, not a dry-run
restore and not the difference between Kafka offsets. Offsets include
compacted holes, transaction markers and aborted records. An exact count
requires reading the selected partitions, so allow time and network capacity
for large topics. The scan captures each partition's end before reading and
excludes later appends; use a quiet target for a stable comparison. Retention
advancing or a stalled fetch fails the check rather than claiming an exact count.

`validate-restore` and `restore --dry-run` inspect archive metadata without
producing records. Overlapping legacy segments, partial PITR windows and
programmatic record filters require reading the selected segments to count
records using replay's rules. Full disjoint segments use manifest counts;
byte and timestamp summaries still describe selected segment metadata. Neither
path adds `offsets.db` checkpoint values to manifest record counts.

### Investigating a validation count difference

`MessageCountCheck.data.topic_counts` contains every selected topic, including
passes. Each row records `manifest_count` (the raw sum of manifest segment
counts), `expected` (records selected from the archive using replay overlap/PITR
rules), `observed` (visible target `read_committed` records), signed `delta`
(observed minus expected), `delta_percentage` (100 * delta / expected), and
`outcome`. The nested `partitions` include the same comparison plus archive
bounds, captured target start and exclusive end, the offset reached, last
reported high watermark/LSO, and errors. The target is the configured Kafka
cluster, including when you point validation back at the live source.

Zero expected and zero observed gives 0%; zero expected and a nonzero delta is
undefined (`null` in JSON, `n/a` in text). A failed scan or unreadable archive
has an unknown count (`null`), never an invented zero. `counts_complete: false`
means aggregate numeric totals contain only known counts and cannot be used as
a complete shortfall measurement. A topic fails if any partition exceeds
`fail_threshold` or errors, even when opposite deltas cancel in its total.

#### Compacted topics

Kafka goes on compacting a topic with `cleanup.policy=compact` (or
`compact,delete`) after a backup or a restore, so the cluster can hold far
fewer records than the archive without a record being lost. When such a topic
has fewer records than expected, the check compares it by key, because the
latest value of every key is what compaction guarantees:

- The partition **passes** when the cluster has the latest archived value of
  every key, or a value or deletion written after it. `expected`, `observed`
  and `delta` still show the real counts.
- It **fails** when more than `fail_threshold` keys are missing or have an
  outdated value.

The partition row then has a `compaction` object: `cleanup_policy`,
`keys_compared`, `keys_missing`, `keys_outdated`, `keys_updated_after_backup`
and `records_without_key` (Kafka drops records without a key from a compacted
topic). A superseded record that is missing cannot be told from a compacted
one, so it is not reported as lost.

The comparison reads the partition and its segments once more and holds about
50 to 100 bytes per distinct key in memory, one partition at a time. It needs
`DescribeConfigs` on the topic; without it the check fails as before and
`compaction.error` says why. Two cases can fail without a loss: a key that was
deleted after the backup and whose tombstone Kafka has already removed, and
keys that retention removed from a `compact,delete` topic.

#### Other differences

A backup and a later live scan need not contain the same records. Retention,
aborted transactions, older read-uncommitted archives and the last stable
offset can also affect comparisons. An offset-range check can pass while
record counts differ. There is no atomic snapshot across topics: each target
partition captures its own scan bounds and later appends are excluded. Use a
quiet completed restore for parity checks, and inspect the failed partitions
before attributing a difference to backup loss. Per-topic/partition counts do
not by themselves verify record contents or prove the cause of a discrepancy.

The OSS CLI prints these rows and saves them in JSON/PDF evidence. Existing
older evidence is unchanged; rerun validation to collect the new diagnostics.
