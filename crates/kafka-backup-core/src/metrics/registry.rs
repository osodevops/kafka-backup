//! Prometheus metrics registry for kafka-backup.
//!
//! This module provides a comprehensive metrics registry using the prometheus-client crate,
//! implementing all metrics specified in the Kafka Backup Metrics PRD.

use parking_lot::RwLock;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use super::labels::{
    BackupLabels, CommitLabels, CompressionLabels, DurationLabels, ErrorLabels, ErrorType,
    LagLabels, OperationStatus, RestoreErrorLabels, RestoreLabels, RestoreProgressLabels,
    RetryLabels, StorageBytesLabels, StorageErrorLabels, StorageLabels, StorageOperation,
    ThroughputLabels,
};

/// Storage latency histogram buckets (in seconds).
/// Covers typical cloud storage latencies: 10ms to 10s.
const STORAGE_LATENCY_BUCKETS: [f64; 9] = [0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

/// Operation duration histogram buckets (in seconds).
/// Covers typical backup/restore durations: 1s to 1 hour.
const OPERATION_DURATION_BUCKETS: [f64; 10] = [
    1.0, 5.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0,
];

/// Prometheus metrics registry for kafka-backup.
///
/// This struct holds all Prometheus metrics as defined in the PRD,
/// organized by category: consumer lag, throughput, operation duration,
/// storage I/O, compression, errors, and restore operations.
pub struct PrometheusMetrics {
    /// Internal prometheus-client registry.
    registry: RwLock<Registry>,

    /// OAuth token caches whose request counts are exported as
    /// `kafka_backup_oauth_token_requests_total` (see [`Self::track_oauth`]).
    oauth_caches: RwLock<Vec<crate::oauth::TokenCache>>,

    // ========================================
    // Consumer Lag Metrics
    // ========================================
    /// Number of records the backup consumer is behind (per topic/partition).
    pub lag_records: Family<LagLabels, Gauge>,

    /// Approximate bytes behind (estimated from avg record size).
    pub lag_bytes: Family<LagLabels, Gauge>,

    /// Time lag based on message timestamps (seconds).
    pub lag_seconds: Family<LagLabels, Gauge<f64, AtomicU64>>,

    /// Maximum lag across all partitions.
    pub lag_records_max: Family<BackupLabels, Gauge>,

    /// Current lag summed across all partitions.
    pub lag_records_sum: Family<BackupLabels, Gauge>,

    /// Total records in the captured snapshot offset range.
    pub snapshot_records_target: Family<BackupLabels, Gauge>,

    /// Records remaining before the captured snapshot target is reached.
    pub snapshot_records_remaining: Family<BackupLabels, Gauge>,

    /// High watermark minus last stable offset, per partition, from the
    /// latest fetch or snapshot capture: offsets held back by open
    /// transactions. A value that stays above 0 means a hanging transaction
    /// is stalling a `read_committed` backup of that partition.
    pub lso_lag: Family<LagLabels, Gauge>,

    // ========================================
    // Throughput Metrics
    // ========================================
    /// Records consumed per second.
    pub throughput_records_per_sec: Family<ThroughputLabels, Gauge<f64, AtomicU64>>,

    /// Bytes consumed per second.
    pub throughput_bytes_per_sec: Family<ThroughputLabels, Gauge<f64, AtomicU64>>,

    /// Cumulative records backed up.
    pub records_total: Family<BackupLabels, Counter>,

    /// Cumulative bytes backed up.
    pub bytes_total: Family<BackupLabels, Counter>,

    /// Offset gaps recorded because the source no longer had the records
    /// (issue #144). Each increment is one contiguous range skipped.
    pub offset_gaps_total: Family<BackupLabels, Counter>,

    /// Cumulative source offsets skipped across all recorded gaps. An upper
    /// bound on records permanently missing from the backup.
    pub offsets_skipped_total: Family<BackupLabels, Counter>,

    /// Records of aborted transactions a `read_committed` backup dropped.
    pub aborted_records_dropped_total: Family<BackupLabels, Counter>,

    /// Transaction markers (control records) a `read_committed` backup
    /// passed over.
    pub control_records_skipped_total: Family<BackupLabels, Counter>,

    /// Segments deliberately deleted by retention (`prune` /
    /// `backup.retention`). Each increment is one segment removed.
    pub segments_pruned_total: Family<BackupLabels, Counter>,

    /// Cumulative compressed bytes deleted by retention.
    pub bytes_pruned_total: Family<BackupLabels, Counter>,

    /// Literal `topics.include` entries absent from the cluster at the last
    /// discovery pass and skipped (`backup.on_missing_topic: warn`,
    /// issue #167). Re-evaluated every cycle; 0 once they exist again.
    pub missing_topics: Family<BackupLabels, Gauge>,

    // ========================================
    // Operation Duration Metrics
    // ========================================
    /// Backup job duration histogram.
    pub backup_duration_seconds: Family<DurationLabels, Histogram>,

    /// Restore job duration histogram.
    pub restore_duration_seconds: Family<DurationLabels, Histogram>,

    // ========================================
    // Storage I/O Metrics
    // ========================================
    /// Storage write latency histogram (by backend and operation type).
    pub storage_write_latency_seconds: Family<StorageLabels, Histogram>,

    /// Storage read latency histogram (by backend and operation type).
    pub storage_read_latency_seconds: Family<StorageLabels, Histogram>,

    /// Cumulative bytes written to storage.
    pub storage_write_bytes_total: Family<StorageBytesLabels, Counter>,

    /// Cumulative bytes read from storage.
    pub storage_read_bytes_total: Family<StorageBytesLabels, Counter>,

    /// Storage operation errors by type.
    pub storage_errors_total: Family<StorageErrorLabels, Counter>,

    // ========================================
    // Compression Metrics
    // ========================================
    /// Compression ratio (uncompressed / compressed).
    pub compression_ratio: Family<CompressionLabels, Gauge<f64, AtomicU64>>,

    /// Cumulative bytes after compression.
    pub compressed_bytes_total: Family<CompressionLabels, Counter>,

    /// Cumulative bytes before compression.
    pub uncompressed_bytes_total: Family<CompressionLabels, Counter>,

    // ========================================
    // Error & Health Metrics
    // ========================================
    /// Cumulative errors by category.
    pub errors_total: Family<ErrorLabels, Counter>,

    /// Cumulative retries by operation.
    pub retries_total: Family<RetryLabels, Counter>,

    /// Unix timestamp of last successful offset commit.
    pub last_successful_commit: Family<CommitLabels, Gauge>,

    /// Number of consumer group rebalances.
    pub consumer_rebalance_total: Family<BackupLabels, Counter>,

    /// Unix timestamp of the last successful manifest save.
    pub last_manifest_save_timestamp_seconds: Family<BackupLabels, Gauge>,

    // ========================================
    // Restore Operation Metrics
    // ========================================
    /// Restore progress as percentage (0-100).
    pub restore_progress_percent: Family<RestoreLabels, Gauge<f64, AtomicU64>>,

    /// Estimated seconds until restore completes.
    pub restore_eta_seconds: Family<RestoreProgressLabels, Gauge<f64, AtomicU64>>,

    /// Records written to target cluster per second.
    pub restore_throughput_records_per_sec: Family<RestoreProgressLabels, Gauge<f64, AtomicU64>>,

    /// Cumulative records restored.
    pub restore_records_total: Family<RestoreProgressLabels, Counter>,

    /// Cumulative bytes restored (record keys plus values, as in the
    /// restore report).
    pub restore_bytes_total: Family<RestoreProgressLabels, Counter>,

    /// Partitions whose restore finished (target partitions on the
    /// repartition path).
    pub restore_partitions_completed_total: Family<RestoreProgressLabels, Counter>,

    /// Restore errors by type: one per failed topic, or one for a restore
    /// that failed before any topic did.
    pub restore_errors_total: Family<RestoreErrorLabels, Counter>,

    // ========================================
    // Internal tracking
    // ========================================
    /// Start time for throughput calculations.
    start_time: Instant,

    /// Maximum partition labels to prevent cardinality explosion.
    max_partition_labels: usize,

    /// Unique topic/partition label sets admitted to per-partition metrics.
    partition_labels: RwLock<HashSet<LagLabels>>,

    /// Last observed lag for each partition, used to maintain the aggregate.
    partition_lag: RwLock<HashMap<LagLabels, i64>>,

    /// Current aggregate lag keyed by backup.
    aggregate_lag: RwLock<HashMap<BackupLabels, i64>>,

    /// Snapshot remainder used to make concurrent progress updates saturating.
    snapshot_remaining: RwLock<HashMap<BackupLabels, i64>>,
}

impl Default for PrometheusMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl PrometheusMetrics {
    /// Create a new PrometheusMetrics registry with default settings.
    pub fn new() -> Self {
        Self::with_max_labels(100)
    }

    /// Create a new PrometheusMetrics registry with a custom max label count.
    pub fn with_max_labels(max_partition_labels: usize) -> Self {
        let mut registry = Registry::default();

        // Create metric families

        // Consumer Lag Metrics
        let lag_records = Family::<LagLabels, Gauge>::default();
        let lag_bytes = Family::<LagLabels, Gauge>::default();
        let lag_seconds = Family::<LagLabels, Gauge<f64, AtomicU64>>::default();
        let lag_records_max = Family::<BackupLabels, Gauge>::default();
        let lag_records_sum = Family::<BackupLabels, Gauge>::default();
        let snapshot_records_target = Family::<BackupLabels, Gauge>::default();
        let snapshot_records_remaining = Family::<BackupLabels, Gauge>::default();
        let lso_lag = Family::<LagLabels, Gauge>::default();

        // Throughput Metrics
        let throughput_records_per_sec =
            Family::<ThroughputLabels, Gauge<f64, AtomicU64>>::default();
        let throughput_bytes_per_sec = Family::<ThroughputLabels, Gauge<f64, AtomicU64>>::default();
        let records_total = Family::<BackupLabels, Counter>::default();
        let bytes_total = Family::<BackupLabels, Counter>::default();
        let offset_gaps_total = Family::<BackupLabels, Counter>::default();
        let offsets_skipped_total = Family::<BackupLabels, Counter>::default();
        let aborted_records_dropped_total = Family::<BackupLabels, Counter>::default();
        let control_records_skipped_total = Family::<BackupLabels, Counter>::default();
        let segments_pruned_total = Family::<BackupLabels, Counter>::default();
        let bytes_pruned_total = Family::<BackupLabels, Counter>::default();
        let missing_topics = Family::<BackupLabels, Gauge>::default();

        // Operation Duration Metrics
        let backup_duration_seconds =
            Family::<DurationLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(OPERATION_DURATION_BUCKETS.iter().cloned())
            });
        let restore_duration_seconds =
            Family::<DurationLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(OPERATION_DURATION_BUCKETS.iter().cloned())
            });

        // Storage I/O Metrics
        let storage_write_latency_seconds =
            Family::<StorageLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(STORAGE_LATENCY_BUCKETS.iter().cloned())
            });
        let storage_read_latency_seconds =
            Family::<StorageLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(STORAGE_LATENCY_BUCKETS.iter().cloned())
            });
        let storage_write_bytes_total = Family::<StorageBytesLabels, Counter>::default();
        let storage_read_bytes_total = Family::<StorageBytesLabels, Counter>::default();
        let storage_errors_total = Family::<StorageErrorLabels, Counter>::default();

        // Compression Metrics
        let compression_ratio = Family::<CompressionLabels, Gauge<f64, AtomicU64>>::default();
        let compressed_bytes_total = Family::<CompressionLabels, Counter>::default();
        let uncompressed_bytes_total = Family::<CompressionLabels, Counter>::default();

        // Error & Health Metrics
        let errors_total = Family::<ErrorLabels, Counter>::default();
        let retries_total = Family::<RetryLabels, Counter>::default();
        let last_successful_commit = Family::<CommitLabels, Gauge>::default();
        let consumer_rebalance_total = Family::<BackupLabels, Counter>::default();
        let last_manifest_save_timestamp_seconds = Family::<BackupLabels, Gauge>::default();

        // Restore Operation Metrics
        let restore_progress_percent = Family::<RestoreLabels, Gauge<f64, AtomicU64>>::default();
        let restore_eta_seconds = Family::<RestoreProgressLabels, Gauge<f64, AtomicU64>>::default();
        let restore_throughput_records_per_sec =
            Family::<RestoreProgressLabels, Gauge<f64, AtomicU64>>::default();
        let restore_records_total = Family::<RestoreProgressLabels, Counter>::default();
        let restore_bytes_total = Family::<RestoreProgressLabels, Counter>::default();
        let restore_partitions_completed_total =
            Family::<RestoreProgressLabels, Counter>::default();
        let restore_errors_total = Family::<RestoreErrorLabels, Counter>::default();

        // Register all metrics with the registry

        // Consumer Lag Metrics
        registry.register(
            "kafka_backup_lag_records",
            "Number of records the backup consumer is behind",
            lag_records.clone(),
        );
        registry.register(
            "kafka_backup_lag_bytes",
            "Approximate bytes behind (estimated from avg record size)",
            lag_bytes.clone(),
        );
        registry.register(
            "kafka_backup_lag_seconds",
            "Time lag based on message timestamps",
            lag_seconds.clone(),
        );
        registry.register(
            "kafka_backup_lag_records_max",
            "Maximum lag across all partitions",
            lag_records_max.clone(),
        );
        registry.register(
            "kafka_backup_lag_records_sum",
            "Current lag summed across all partitions",
            lag_records_sum.clone(),
        );
        registry.register(
            "kafka_backup_snapshot_records_target",
            "Records this backup run will fetch: the captured snapshot range minus offsets already archived by earlier runs (checkpoints), summed over partitions",
            snapshot_records_target.clone(),
        );
        registry.register(
            "kafka_backup_snapshot_records_remaining",
            "Records this backup run has still to fetch before the captured snapshot target is reached",
            snapshot_records_remaining.clone(),
        );
        registry.register(
            "kafka_backup_lso_lag",
            "High watermark minus last stable offset: offsets held back by open transactions (stays above 0 under a hanging transaction)",
            lso_lag.clone(),
        );

        // Throughput Metrics
        registry.register(
            "kafka_backup_throughput_records_per_sec",
            "Records consumed per second",
            throughput_records_per_sec.clone(),
        );
        registry.register(
            "kafka_backup_throughput_bytes_per_sec",
            "Bytes consumed per second",
            throughput_bytes_per_sec.clone(),
        );
        registry.register(
            "kafka_backup_records",
            "Cumulative records backed up",
            records_total.clone(),
        );
        registry.register(
            "kafka_backup_bytes",
            "Cumulative bytes backed up",
            bytes_total.clone(),
        );
        registry.register(
            "kafka_backup_offset_gaps",
            "Offset ranges skipped because the source no longer had the records",
            offset_gaps_total.clone(),
        );
        registry.register(
            "kafka_backup_offsets_skipped",
            "Cumulative source offsets skipped across all recorded gaps",
            offsets_skipped_total.clone(),
        );
        registry.register(
            "kafka_backup_aborted_records_dropped",
            "Records of aborted transactions not archived (backup.isolation_level: read_committed)",
            aborted_records_dropped_total.clone(),
        );
        registry.register(
            "kafka_backup_control_records_skipped",
            "Transaction markers (commit/abort control records) not archived (backup.isolation_level: read_committed)",
            control_records_skipped_total.clone(),
        );
        registry.register(
            "kafka_backup_segments_pruned",
            "Segments deliberately deleted by retention (prune / backup.retention)",
            segments_pruned_total.clone(),
        );
        registry.register(
            "kafka_backup_bytes_pruned",
            "Cumulative compressed bytes deleted by retention",
            bytes_pruned_total.clone(),
        );
        registry.register(
            "kafka_backup_missing_topics",
            "Literal include topics absent from the cluster at the last discovery pass (backup.on_missing_topic: warn)",
            missing_topics.clone(),
        );

        // Operation Duration Metrics
        registry.register(
            "kafka_backup_duration_seconds",
            "Backup job duration",
            backup_duration_seconds.clone(),
        );
        registry.register(
            "kafka_restore_duration_seconds",
            "Restore job duration",
            restore_duration_seconds.clone(),
        );

        // Storage I/O Metrics
        registry.register(
            "kafka_backup_storage_write_latency_seconds",
            "Storage write latency by backend and operation",
            storage_write_latency_seconds.clone(),
        );
        registry.register(
            "kafka_backup_storage_read_latency_seconds",
            "Storage read latency by backend and operation",
            storage_read_latency_seconds.clone(),
        );
        registry.register(
            "kafka_backup_storage_write_bytes",
            "Cumulative bytes written to storage",
            storage_write_bytes_total.clone(),
        );
        registry.register(
            "kafka_backup_storage_read_bytes",
            "Cumulative bytes read from storage",
            storage_read_bytes_total.clone(),
        );
        registry.register(
            "kafka_backup_storage_errors",
            "Storage operation errors by type",
            storage_errors_total.clone(),
        );

        // Compression Metrics
        registry.register(
            "kafka_backup_compression_ratio",
            "Compression ratio (uncompressed / compressed)",
            compression_ratio.clone(),
        );
        registry.register(
            "kafka_backup_compressed_bytes",
            "Cumulative bytes after compression",
            compressed_bytes_total.clone(),
        );
        registry.register(
            "kafka_backup_uncompressed_bytes",
            "Cumulative bytes before compression",
            uncompressed_bytes_total.clone(),
        );

        // Error & Health Metrics
        registry.register(
            "kafka_backup_errors",
            "Cumulative errors by category",
            errors_total.clone(),
        );
        registry.register(
            "kafka_backup_retries",
            "Cumulative retries by operation",
            retries_total.clone(),
        );
        registry.register(
            "kafka_backup_last_successful_commit",
            "Unix timestamp of last successful offset commit",
            last_successful_commit.clone(),
        );
        registry.register(
            "kafka_backup_consumer_rebalance",
            "Number of consumer group rebalances",
            consumer_rebalance_total.clone(),
        );
        registry.register(
            "kafka_backup_last_manifest_save_timestamp_seconds",
            "Unix timestamp of the last successful manifest save",
            last_manifest_save_timestamp_seconds.clone(),
        );

        // Restore Operation Metrics
        registry.register(
            "kafka_restore_progress_percent",
            "Restore progress as percentage (0-100)",
            restore_progress_percent.clone(),
        );
        registry.register(
            "kafka_restore_eta_seconds",
            "Estimated seconds until restore completes",
            restore_eta_seconds.clone(),
        );
        registry.register(
            "kafka_restore_throughput_records_per_sec",
            "Records written to target cluster per second",
            restore_throughput_records_per_sec.clone(),
        );
        registry.register(
            "kafka_restore_records",
            "Cumulative records restored",
            restore_records_total.clone(),
        );
        registry.register(
            "kafka_restore_bytes",
            "Cumulative bytes restored (record keys and values)",
            restore_bytes_total.clone(),
        );
        registry.register(
            "kafka_restore_partitions_completed",
            "Partitions whose restore finished",
            restore_partitions_completed_total.clone(),
        );
        registry.register(
            "kafka_restore_errors",
            "Restore errors by type",
            restore_errors_total.clone(),
        );

        Self {
            registry: RwLock::new(registry),
            oauth_caches: RwLock::new(Vec::new()),
            lag_records,
            lag_bytes,
            lag_seconds,
            lag_records_max,
            lag_records_sum,
            snapshot_records_target,
            snapshot_records_remaining,
            lso_lag,
            throughput_records_per_sec,
            throughput_bytes_per_sec,
            records_total,
            bytes_total,
            offset_gaps_total,
            offsets_skipped_total,
            aborted_records_dropped_total,
            control_records_skipped_total,
            segments_pruned_total,
            bytes_pruned_total,
            missing_topics,
            backup_duration_seconds,
            restore_duration_seconds,
            storage_write_latency_seconds,
            storage_read_latency_seconds,
            storage_write_bytes_total,
            storage_read_bytes_total,
            storage_errors_total,
            compression_ratio,
            compressed_bytes_total,
            uncompressed_bytes_total,
            errors_total,
            retries_total,
            last_successful_commit,
            consumer_rebalance_total,
            last_manifest_save_timestamp_seconds,
            restore_progress_percent,
            restore_eta_seconds,
            restore_throughput_records_per_sec,
            restore_records_total,
            restore_bytes_total,
            restore_partitions_completed_total,
            restore_errors_total,
            start_time: Instant::now(),
            max_partition_labels,
            partition_labels: RwLock::new(HashSet::new()),
            partition_lag: RwLock::new(HashMap::new()),
            aggregate_lag: RwLock::new(HashMap::new()),
            snapshot_remaining: RwLock::new(HashMap::new()),
        }
    }

    // ========================================
    // Consumer Lag Methods
    // ========================================

    /// Record consumer lag for a specific topic/partition.
    ///
    /// # Arguments
    /// * `topic` - The topic name
    /// * `partition` - The partition ID
    /// * `backup_id` - The backup identifier
    /// * `lag_records` - Number of records behind
    /// * `avg_record_size` - Average record size for bytes estimation
    pub fn record_lag(
        &self,
        topic: &str,
        partition: i32,
        backup_id: &str,
        lag_records: i64,
        avg_record_size: Option<u64>,
    ) {
        let labels = LagLabels::new(topic, partition, backup_id);
        let lag_records = lag_records.max(0);
        let previous_lag = {
            let mut partition_lag = self.partition_lag.write();
            partition_lag
                .insert(labels.clone(), lag_records)
                .unwrap_or(0)
        };
        let backup_labels = BackupLabels::new(backup_id);
        {
            let mut aggregate_lag = self.aggregate_lag.write();
            let total = aggregate_lag.entry(backup_labels.clone()).or_insert(0);
            *total = (*total + lag_records - previous_lag).max(0);
            self.lag_records_sum
                .get_or_create(&backup_labels)
                .set(*total);
        }

        if !self.check_partition_cardinality(&labels) {
            return;
        }

        self.lag_records.get_or_create(&labels).set(lag_records);

        if let Some(avg_size) = avg_record_size {
            let lag_bytes_est = lag_records as u64 * avg_size;
            self.lag_bytes
                .get_or_create(&labels)
                .set(lag_bytes_est as i64);
        }
    }

    /// Record time-based lag for a specific topic/partition.
    pub fn record_lag_seconds(
        &self,
        topic: &str,
        partition: i32,
        backup_id: &str,
        lag_seconds: f64,
    ) {
        let labels = LagLabels::new(topic, partition, backup_id);
        if !self.check_partition_cardinality(&labels) {
            return;
        }
        self.lag_seconds.get_or_create(&labels).set(lag_seconds);
    }

    /// Record a partition's LSO lag: high watermark minus last stable
    /// offset (offsets held back by open transactions). Subject to
    /// `max_partition_labels` like the other per-partition gauges.
    pub fn record_lso_lag(&self, topic: &str, partition: i32, backup_id: &str, lso_lag: i64) {
        let labels = LagLabels::new(topic, partition, backup_id);
        if !self.check_partition_cardinality(&labels) {
            return;
        }
        self.lso_lag.get_or_create(&labels).set(lso_lag.max(0));
    }

    /// Count transaction markers skipped and aborted records dropped by a
    /// `read_committed` backup.
    pub fn record_transaction_skips(
        &self,
        backup_id: &str,
        control_records_skipped: u64,
        aborted_records_dropped: u64,
    ) {
        if control_records_skipped == 0 && aborted_records_dropped == 0 {
            return;
        }
        let labels = BackupLabels::new(backup_id);
        self.control_records_skipped_total
            .get_or_create(&labels)
            .inc_by(control_records_skipped);
        self.aborted_records_dropped_total
            .get_or_create(&labels)
            .inc_by(aborted_records_dropped);
    }

    /// Update maximum lag across all partitions.
    pub fn record_max_lag(&self, backup_id: &str, max_lag: i64) {
        let labels = BackupLabels::new(backup_id);
        self.lag_records_max.get_or_create(&labels).set(max_lag);
    }

    /// Initialize low-cardinality progress gauges for a captured snapshot.
    pub fn initialize_snapshot_progress(&self, backup_id: &str, target_records: i64) {
        let labels = BackupLabels::new(backup_id);
        let target_records = target_records.max(0);
        self.snapshot_records_target
            .get_or_create(&labels)
            .set(target_records);
        self.snapshot_records_remaining
            .get_or_create(&labels)
            .set(target_records);
        self.snapshot_remaining
            .write()
            .insert(labels, target_records);
    }

    /// Decrease the snapshot's remaining offset span as partitions advance.
    pub fn advance_snapshot_progress(&self, backup_id: &str, offsets_advanced: i64) {
        if offsets_advanced <= 0 {
            return;
        }

        let labels = BackupLabels::new(backup_id);
        let remaining = {
            let mut snapshots = self.snapshot_remaining.write();
            let remaining = snapshots.entry(labels.clone()).or_insert(0);
            *remaining = (*remaining - offsets_advanced).max(0);
            *remaining
        };
        self.snapshot_records_remaining
            .get_or_create(&labels)
            .set(remaining);
    }

    // ========================================
    // Throughput Methods
    // ========================================

    /// Record throughput metrics.
    pub fn record_throughput(
        &self,
        backup_id: &str,
        topic: &str,
        records_per_sec: f64,
        bytes_per_sec: f64,
    ) {
        let labels = ThroughputLabels::new(backup_id, topic);
        self.throughput_records_per_sec
            .get_or_create(&labels)
            .set(records_per_sec);
        self.throughput_bytes_per_sec
            .get_or_create(&labels)
            .set(bytes_per_sec);
    }

    /// Increment cumulative record counter.
    pub fn inc_records(&self, backup_id: &str, count: u64) {
        let labels = BackupLabels::new(backup_id);
        self.records_total.get_or_create(&labels).inc_by(count);
    }

    /// Record an offset gap: the backup skipped `offsets_skipped` source
    /// offsets because the broker no longer had them (issue #144).
    pub fn record_offset_gap(&self, backup_id: &str, offsets_skipped: i64) {
        let labels = BackupLabels::new(backup_id);
        self.offset_gaps_total.get_or_create(&labels).inc();
        self.offsets_skipped_total
            .get_or_create(&labels)
            .inc_by(offsets_skipped.max(0) as u64);
    }

    /// Record segments deleted by retention.
    pub fn record_segments_pruned(&self, backup_id: &str, segments: u64, bytes: u64) {
        let labels = BackupLabels::new(backup_id);
        self.segments_pruned_total
            .get_or_create(&labels)
            .inc_by(segments);
        self.bytes_pruned_total.get_or_create(&labels).inc_by(bytes);
    }

    /// Set the number of literal include topics absent at the last discovery
    /// pass (`backup.on_missing_topic: warn`). Re-evaluated every cycle.
    pub fn set_missing_topics(&self, backup_id: &str, count: usize) {
        let labels = BackupLabels::new(backup_id);
        self.missing_topics.get_or_create(&labels).set(count as i64);
    }

    /// Increment cumulative bytes counter.
    pub fn inc_bytes(&self, backup_id: &str, count: u64) {
        let labels = BackupLabels::new(backup_id);
        self.bytes_total.get_or_create(&labels).inc_by(count);
    }

    // ========================================
    // Operation Duration Methods
    // ========================================

    /// Record backup operation duration.
    pub fn record_backup_duration(
        &self,
        backup_id: &str,
        status: OperationStatus,
        duration_secs: f64,
    ) {
        let labels = DurationLabels::new(backup_id, status);
        self.backup_duration_seconds
            .get_or_create(&labels)
            .observe(duration_secs);
    }

    /// Record restore operation duration.
    pub fn record_restore_duration(
        &self,
        backup_id: &str,
        status: OperationStatus,
        duration_secs: f64,
    ) {
        let labels = DurationLabels::new(backup_id, status);
        self.restore_duration_seconds
            .get_or_create(&labels)
            .observe(duration_secs);
    }

    // ========================================
    // Storage I/O Methods
    // ========================================

    /// Record storage write latency.
    pub fn record_storage_write_latency(
        &self,
        backend: &str,
        operation: StorageOperation,
        latency_secs: f64,
    ) {
        let labels = StorageLabels::new(backend, operation.as_str());
        self.storage_write_latency_seconds
            .get_or_create(&labels)
            .observe(latency_secs);
    }

    /// Record storage read latency.
    pub fn record_storage_read_latency(
        &self,
        backend: &str,
        operation: StorageOperation,
        latency_secs: f64,
    ) {
        let labels = StorageLabels::new(backend, operation.as_str());
        self.storage_read_latency_seconds
            .get_or_create(&labels)
            .observe(latency_secs);
    }

    /// Increment storage write bytes counter.
    pub fn inc_storage_write_bytes(&self, backend: &str, backup_id: &str, bytes: u64) {
        let labels = StorageBytesLabels::new(backend, backup_id);
        self.storage_write_bytes_total
            .get_or_create(&labels)
            .inc_by(bytes);
    }

    /// Increment storage read bytes counter.
    pub fn inc_storage_read_bytes(&self, backend: &str, backup_id: &str, bytes: u64) {
        let labels = StorageBytesLabels::new(backend, backup_id);
        self.storage_read_bytes_total
            .get_or_create(&labels)
            .inc_by(bytes);
    }

    /// Increment storage error counter.
    pub fn inc_storage_error(&self, backend: &str, error_type: ErrorType) {
        let labels = StorageErrorLabels::new(backend, error_type);
        self.storage_errors_total.get_or_create(&labels).inc();
    }

    // ========================================
    // Compression Methods
    // ========================================

    /// Record compression metrics.
    pub fn record_compression(
        &self,
        algorithm: &str,
        backup_id: &str,
        compressed_bytes: u64,
        uncompressed_bytes: u64,
    ) {
        let labels = CompressionLabels::new(algorithm, backup_id);

        self.compressed_bytes_total
            .get_or_create(&labels)
            .inc_by(compressed_bytes);
        self.uncompressed_bytes_total
            .get_or_create(&labels)
            .inc_by(uncompressed_bytes);

        // Update ratio
        if compressed_bytes > 0 {
            let ratio = uncompressed_bytes as f64 / compressed_bytes as f64;
            self.compression_ratio.get_or_create(&labels).set(ratio);
        }
    }

    // ========================================
    // Error & Health Methods
    // ========================================

    /// Expose zero-valued error counters for a configured backup before its first error.
    ///
    /// Only the actual backup ID and the bounded error categories are initialized.
    /// Repeated calls preserve existing counts, including when a registry is shared.
    pub fn initialize_backup_errors(&self, backup_id: &str) {
        for error_type in ErrorType::ALL {
            drop(
                self.errors_total
                    .get_or_create(&ErrorLabels::new(backup_id, error_type)),
            );
        }
    }

    /// Record an error.
    pub fn record_error(&self, backup_id: &str, error_type: ErrorType) {
        let labels = ErrorLabels::new(backup_id, error_type);
        self.errors_total.get_or_create(&labels).inc();
    }

    /// Record a retry.
    pub fn record_retry(&self, backup_id: &str, operation: &str) {
        let labels = RetryLabels::new(backup_id, operation);
        self.retries_total.get_or_create(&labels).inc();
    }

    /// Record successful commit timestamp.
    pub fn record_successful_commit(&self, backup_id: &str, topic: &str, partition: i32) {
        let labels = CommitLabels::new(backup_id, topic, partition);
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        self.last_successful_commit
            .get_or_create(&labels)
            .set(timestamp);
    }

    /// Record consumer rebalance.
    pub fn record_rebalance(&self, backup_id: &str) {
        let labels = BackupLabels::new(backup_id);
        self.consumer_rebalance_total.get_or_create(&labels).inc();
    }

    /// Record when the manifest was last saved.
    pub fn set_last_manifest_save(&self, backup_id: &str, unix_secs: i64) {
        self.last_manifest_save_timestamp_seconds
            .get_or_create(&BackupLabels::new(backup_id))
            .set(unix_secs);
    }

    // ========================================
    // Restore Operation Methods
    // ========================================

    /// Record restore progress.
    pub fn record_restore_progress(
        &self,
        restore_id: &str,
        backup_id: &str,
        progress_percent: f64,
        eta_seconds: Option<f64>,
        throughput_rps: Option<f64>,
    ) {
        let restore_labels = RestoreLabels::new(restore_id, backup_id);
        let progress_labels = RestoreProgressLabels::new(restore_id);

        self.restore_progress_percent
            .get_or_create(&restore_labels)
            .set(progress_percent);

        if let Some(eta) = eta_seconds {
            self.restore_eta_seconds
                .get_or_create(&progress_labels)
                .set(eta);
        }

        if let Some(throughput) = throughput_rps {
            self.restore_throughput_records_per_sec
                .get_or_create(&progress_labels)
                .set(throughput);
        }
    }

    /// Increment restore records counter.
    pub fn inc_restore_records(&self, restore_id: &str, count: u64) {
        let labels = RestoreProgressLabels::new(restore_id);
        self.restore_records_total
            .get_or_create(&labels)
            .inc_by(count);
    }

    /// Increment restore bytes counter.
    pub fn inc_restore_bytes(&self, restore_id: &str, bytes: u64) {
        let labels = RestoreProgressLabels::new(restore_id);
        self.restore_bytes_total
            .get_or_create(&labels)
            .inc_by(bytes);
    }

    /// Count one partition whose restore finished.
    pub fn inc_restore_partitions_completed(&self, restore_id: &str) {
        let labels = RestoreProgressLabels::new(restore_id);
        self.restore_partitions_completed_total
            .get_or_create(&labels)
            .inc();
    }

    /// Count one restore error.
    pub fn record_restore_error(&self, restore_id: &str, error_type: ErrorType) {
        let labels = RestoreErrorLabels::new(restore_id, error_type);
        self.restore_errors_total.get_or_create(&labels).inc();
    }

    // ========================================
    // Utility Methods
    // ========================================

    /// Get elapsed time since metrics collection started.
    pub fn elapsed(&self) -> std::time::Duration {
        self.start_time.elapsed()
    }

    /// Export the identity-provider request counts of `caches` as
    /// `kafka_backup_oauth_token_requests_total{provider,kind,outcome}`
    /// (`outcome` is `success` or `failure`). The counts are read from the
    /// caches at scrape time; a cache already tracked is not added twice.
    pub fn track_oauth(&self, caches: &[crate::oauth::TokenCache]) {
        let mut tracked = self.oauth_caches.write();
        for cache in caches {
            if !tracked.iter().any(|c| c.ptr_eq(cache)) {
                tracked.push(cache.clone());
            }
        }
    }

    /// Encode all metrics to Prometheus text format.
    pub fn encode(&self) -> String {
        let registry = self.registry.read();
        let mut buffer = String::new();
        if encode(&mut buffer, &registry).is_err() {
            return String::new();
        }
        let oauth = self.encode_oauth();
        if !oauth.is_empty() {
            // The registry's output ends with the OpenMetrics `# EOF` line.
            match buffer.rfind("# EOF") {
                Some(eof) => buffer.insert_str(eof, &oauth),
                None => buffer.push_str(&oauth),
            }
        }
        buffer
    }

    fn encode_oauth(&self) -> String {
        let caches = self.oauth_caches.read();
        if caches.is_empty() {
            return String::new();
        }
        let mut out = String::from(
            "# HELP kafka_backup_oauth_token_requests Token requests made to the identity \
             provider, per OAuth provider.\n\
             # TYPE kafka_backup_oauth_token_requests counter\n",
        );
        for cache in caches.iter() {
            let failures = cache.failure_count();
            let successes = cache.fetch_count().saturating_sub(failures);
            let provider = cache
                .name()
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            for (outcome, value) in [("success", successes), ("failure", failures)] {
                out.push_str(&format!(
                    "kafka_backup_oauth_token_requests_total{{provider=\"{provider}\",kind=\"{}\",outcome=\"{outcome}\"}} {value}\n",
                    cache.provider_kind()
                ));
            }
        }
        out
    }

    /// Admit existing label sets, or one new label set while under the limit.
    /// A configured limit of zero explicitly disables the cardinality cap.
    fn check_partition_cardinality(&self, labels: &LagLabels) -> bool {
        if self.max_partition_labels == 0 {
            return true;
        }

        let mut partition_labels = self.partition_labels.write();
        if partition_labels.contains(labels) {
            return true;
        }
        if partition_labels.len() >= self.max_partition_labels {
            return false;
        }

        partition_labels.insert(labels.clone());
        true
    }

    /// Reset partition cardinality counter (for testing or job restarts).
    pub fn reset_partition_cardinality(&self) {
        self.partition_labels.write().clear();
    }
}

/// A guard that records duration when dropped.
pub struct TimerGuard<'a> {
    metrics: &'a PrometheusMetrics,
    backend: String,
    operation: StorageOperation,
    is_write: bool,
    start: Instant,
}

impl<'a> TimerGuard<'a> {
    /// Create a new write timer guard.
    pub fn write(
        metrics: &'a PrometheusMetrics,
        backend: impl Into<String>,
        operation: StorageOperation,
    ) -> Self {
        Self {
            metrics,
            backend: backend.into(),
            operation,
            is_write: true,
            start: Instant::now(),
        }
    }

    /// Create a new read timer guard.
    pub fn read(
        metrics: &'a PrometheusMetrics,
        backend: impl Into<String>,
        operation: StorageOperation,
    ) -> Self {
        Self {
            metrics,
            backend: backend.into(),
            operation,
            is_write: false,
            start: Instant::now(),
        }
    }
}

impl Drop for TimerGuard<'_> {
    fn drop(&mut self) {
        let latency = self.start.elapsed().as_secs_f64();
        if self.is_write {
            self.metrics
                .record_storage_write_latency(&self.backend, self.operation, latency);
        } else {
            self.metrics
                .record_storage_read_latency(&self.backend, self.operation, latency);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn oauth_token_requests_are_exported_once_per_cache() {
        use crate::oauth::providers::static_token::StaticTokenProvider;
        use crate::oauth::{CacheSettings, TokenCache};

        let metrics = PrometheusMetrics::new();
        assert!(!metrics.encode().contains("kafka_backup_oauth"));

        let cache = TokenCache::new(
            "entra",
            std::sync::Arc::new(StaticTokenProvider::new("t").unwrap()),
            CacheSettings::default(),
        );
        cache.get().await.unwrap();
        metrics.track_oauth(&[cache.clone(), cache]);
        let text = metrics.encode();
        assert!(
            text.contains(
                "kafka_backup_oauth_token_requests_total{provider=\"entra\",kind=\"static\",outcome=\"success\"} 1\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "kafka_backup_oauth_token_requests_total{provider=\"entra\",kind=\"static\",outcome=\"failure\"} 0\n"
            ),
            "{text}"
        );
        assert_eq!(
            text.matches("kafka_backup_oauth_token_requests_total{")
                .count(),
            2,
            "one cache, two outcomes: {text}"
        );
        assert!(text.contains("# TYPE kafka_backup_oauth_token_requests counter\n"));
        assert!(text.trim_end().ends_with("# EOF"), "{text}");
    }

    #[test]
    fn test_metrics_creation() {
        let metrics = PrometheusMetrics::new();
        assert!(metrics.max_partition_labels > 0);
    }

    #[test]
    fn test_record_lag() {
        let metrics = PrometheusMetrics::new();
        metrics.record_lag("orders", 0, "backup-001", 1000, Some(100));

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_backup_lag_records"));
        assert!(encoded.contains("kafka_backup_lag_bytes"));
    }

    #[test]
    fn test_record_throughput() {
        let metrics = PrometheusMetrics::new();
        metrics.record_throughput("backup-001", "orders", 1000.0, 1048576.0);

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_backup_throughput_records_per_sec"));
        assert!(encoded.contains("kafka_backup_throughput_bytes_per_sec"));
    }

    #[test]
    fn test_record_storage_latency() {
        let metrics = PrometheusMetrics::new();
        metrics.record_storage_write_latency("s3", StorageOperation::Segment, 0.05);

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_backup_storage_write_latency_seconds"));
    }

    #[test]
    fn backup_errors_are_zero_before_the_first_error() {
        let metrics = PrometheusMetrics::new();
        metrics.initialize_backup_errors("healthy");
        let encoded = metrics.encode();
        let samples: Vec<_> = encoded
            .lines()
            .filter(|line| line.starts_with("kafka_backup_errors_total{"))
            .collect();
        assert_eq!(
            samples.len(),
            11,
            "one series per bounded error category: {encoded}"
        );
        for sample in samples {
            assert!(sample.contains("backup_id=\"healthy\""), "{sample}");
            assert!(sample.ends_with(" 0"), "{sample}");
        }
        assert!(!encoded.contains("_total_total"));
    }

    #[test]
    fn initializing_backup_errors_is_idempotent_and_does_not_reset_counts() {
        let metrics = PrometheusMetrics::with_max_labels(1);
        metrics.initialize_backup_errors("first");
        metrics.record_error("first", ErrorType::BrokerConnection);
        metrics.record_error("first", ErrorType::BrokerConnection);
        metrics.initialize_backup_errors("first");
        metrics.initialize_backup_errors("second");
        let encoded = metrics.encode();
        assert!(
            encoded.contains(
                "kafka_backup_errors_total{backup_id=\"first\",error_type=\"broker_connection\"} 2"
            ),
            "{encoded}"
        );
        assert!(encoded.contains("kafka_backup_errors_total{backup_id=\"second\",error_type=\"broker_connection\"} 0"), "{encoded}");
        assert_eq!(
            encoded
                .lines()
                .filter(|l| l.starts_with("kafka_backup_errors_total{"))
                .count(),
            22
        );
    }

    #[test]
    fn test_record_error() {
        let metrics = PrometheusMetrics::new();
        metrics.record_error("backup-001", ErrorType::BrokerConnection);

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_backup_errors"));
        assert!(encoded.contains("broker_connection"));
    }

    #[test]
    fn test_record_offset_gap() {
        let metrics = PrometheusMetrics::new();
        metrics.record_offset_gap("backup-001", 150);
        metrics.record_offset_gap("backup-001", 50);
        metrics.record_offset_gap("backup-001", -5); // clamped to 0, still one gap event

        let encoded = metrics.encode();
        assert!(
            encoded.contains("kafka_backup_offset_gaps_total{backup_id=\"backup-001\"} 3"),
            "{encoded}"
        );
        assert!(
            encoded.contains("kafka_backup_offsets_skipped_total{backup_id=\"backup-001\"} 200"),
            "{encoded}"
        );
    }

    #[test]
    fn transaction_skip_counters_accumulate_per_backup() {
        let metrics = PrometheusMetrics::new();
        metrics.record_transaction_skips("backup-001", 1, 3);
        metrics.record_transaction_skips("backup-001", 2, 0);
        metrics.record_transaction_skips("backup-001", 0, 0);

        let encoded = metrics.encode();
        assert!(
            encoded
                .contains("kafka_backup_control_records_skipped_total{backup_id=\"backup-001\"} 3"),
            "{encoded}"
        );
        assert!(
            encoded
                .contains("kafka_backup_aborted_records_dropped_total{backup_id=\"backup-001\"} 3"),
            "{encoded}"
        );
    }

    #[test]
    fn lso_lag_is_a_per_partition_gauge_under_the_cardinality_limit() {
        let metrics = PrometheusMetrics::with_max_labels(1);
        metrics.record_lso_lag("txn", 0, "b", 7);
        metrics.record_lso_lag("txn", 1, "b", 9); // over the limit: dropped
        metrics.record_lso_lag("txn", 0, "b", 0); // the transaction resolved

        let encoded = metrics.encode();
        assert!(
            encoded
                .contains("kafka_backup_lso_lag{topic=\"txn\",partition=\"0\",backup_id=\"b\"} 0"),
            "{encoded}"
        );
        assert!(!encoded.contains("partition=\"1\""), "{encoded}");
    }

    #[test]
    fn test_record_compression() {
        let metrics = PrometheusMetrics::new();
        metrics.record_compression("zstd", "backup-001", 100, 400);

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_backup_compression_ratio"));
        assert!(encoded.contains("kafka_backup_compressed_bytes"));
    }

    #[test]
    fn test_record_restore_progress() {
        let metrics = PrometheusMetrics::new();
        metrics.record_restore_progress(
            "restore-001",
            "backup-001",
            50.0,
            Some(300.0),
            Some(1000.0),
        );

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_restore_progress_percent"));
        assert!(encoded.contains("kafka_restore_eta_seconds"));
    }

    #[test]
    fn test_restore_bytes_partitions_and_errors() {
        let metrics = PrometheusMetrics::new();
        metrics.inc_restore_records("restore-001", 10);
        metrics.inc_restore_bytes("restore-001", 2048);
        metrics.inc_restore_partitions_completed("restore-001");
        metrics.inc_restore_partitions_completed("restore-001");
        metrics.record_restore_error("restore-001", ErrorType::BrokerConnection);

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_restore_records_total{restore_id=\"restore-001\"} 10"));
        assert!(encoded.contains("kafka_restore_bytes_total{restore_id=\"restore-001\"} 2048"));
        assert!(encoded
            .contains("kafka_restore_partitions_completed_total{restore_id=\"restore-001\"} 2"));
        assert!(encoded.contains(
            "kafka_restore_errors_total{restore_id=\"restore-001\",error_type=\"broker_connection\"} 1"
        ));
    }

    #[test]
    fn test_cardinality_limiting() {
        let metrics = PrometheusMetrics::with_max_labels(3);

        // Repeated updates to one partition consume one slot, not the whole
        // budget. This was the cause of fewer than 100 visible partitions.
        for lag in (1..=100).rev() {
            metrics.record_lag("topic1", 0, "backup", lag, None);
        }
        metrics.record_lag("topic2", 0, "backup", 100, None);
        metrics.record_lag("topic3", 0, "backup", 100, None);

        // A fourth unique label set is dropped, but admitted labels continue
        // to update after the limit is reached.
        metrics.record_lag("topic4", 0, "backup", 100, None);
        metrics.record_lag("topic1", 0, "backup", 0, None);

        let encoded = metrics.encode();
        assert!(encoded.contains("topic1"));
        assert!(encoded.contains("topic2"));
        assert!(encoded.contains("topic3"));
        assert!(!encoded.contains("topic4"));
        assert!(encoded.contains("topic=\"topic1\",partition=\"0\",backup_id=\"backup\"} 0"));
    }

    #[test]
    fn zero_cardinality_limit_exposes_all_partitions() {
        let metrics = PrometheusMetrics::with_max_labels(0);
        for partition in 0..150 {
            metrics.record_lag("orders", partition, "backup", 100, None);
        }

        let encoded = metrics.encode();
        assert_eq!(encoded.matches("kafka_backup_lag_records{").count(), 150);
    }

    #[test]
    fn aggregate_lag_includes_partitions_hidden_by_cardinality_limit() {
        let metrics = PrometheusMetrics::with_max_labels(1);
        metrics.record_lag("orders", 0, "continuous", 10, None);
        metrics.record_lag("orders", 1, "continuous", 20, None);
        metrics.record_lag("orders", 0, "continuous", 5, None);

        let encoded = metrics.encode();
        assert_eq!(encoded.matches("kafka_backup_lag_records{").count(), 1);
        assert!(encoded.contains("kafka_backup_lag_records_sum{backup_id=\"continuous\"} 25"));
    }

    #[test]
    fn snapshot_progress_reports_target_and_remaining_without_partition_labels() {
        let metrics = PrometheusMetrics::with_max_labels(1);
        metrics.initialize_snapshot_progress("snapshot-001", 12_000);
        metrics.advance_snapshot_progress("snapshot-001", 2_500);

        let encoded = metrics.encode();
        assert!(encoded
            .contains("kafka_backup_snapshot_records_target{backup_id=\"snapshot-001\"} 12000"));
        assert!(encoded
            .contains("kafka_backup_snapshot_records_remaining{backup_id=\"snapshot-001\"} 9500"));

        metrics.advance_snapshot_progress("snapshot-001", 20_000);
        let encoded = metrics.encode();
        assert!(encoded
            .contains("kafka_backup_snapshot_records_remaining{backup_id=\"snapshot-001\"} 0"));
    }

    #[test]
    fn test_timer_guard() {
        let metrics = PrometheusMetrics::new();

        {
            let _timer = TimerGuard::write(&metrics, "s3", StorageOperation::Segment);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        let encoded = metrics.encode();
        assert!(encoded.contains("kafka_backup_storage_write_latency_seconds"));
    }

    #[test]
    fn test_encode_output_format() {
        let metrics = PrometheusMetrics::new();
        metrics.inc_records("backup-001", 100);

        let encoded = metrics.encode();

        // Check for Prometheus text format markers
        assert!(encoded.contains("# HELP"));
        assert!(encoded.contains("# TYPE"));
        assert!(encoded.contains("kafka_backup_records_total{"));
    }

    #[test]
    fn counters_expose_single_total_suffix() {
        // prometheus-client appends `_total` to counters at encode time, so
        // registering counters with an explicit `_total` produced names like
        // `kafka_backup_records_total_total` (operator issue #50).
        let metrics = PrometheusMetrics::new();
        metrics.inc_records("backup-001", 100);
        metrics.inc_bytes("backup-001", 1024);
        metrics.inc_storage_write_bytes("s3", "backup-001", 2048);
        metrics.inc_storage_read_bytes("s3", "backup-001", 512);
        metrics.inc_storage_error("s3", ErrorType::StorageIo);
        metrics.record_compression("zstd", "backup-001", 100, 400);
        metrics.record_error("backup-001", ErrorType::BrokerConnection);
        metrics.record_retry("backup-001", "fetch");
        metrics.record_rebalance("backup-001");
        metrics.inc_restore_records("restore-001", 10);

        let encoded = metrics.encode();
        assert!(!encoded.contains("_total_total"));
        for name in [
            "kafka_backup_records_total{",
            "kafka_backup_bytes_total{",
            "kafka_backup_storage_write_bytes_total{",
            "kafka_backup_storage_read_bytes_total{",
            "kafka_backup_storage_errors_total{",
            "kafka_backup_compressed_bytes_total{",
            "kafka_backup_uncompressed_bytes_total{",
            "kafka_backup_errors_total{",
            "kafka_backup_retries_total{",
            "kafka_backup_consumer_rebalance_total{",
            "kafka_restore_records_total{",
        ] {
            assert!(encoded.contains(name), "missing counter series: {name}");
        }
    }

    #[test]
    fn missing_topics_gauge_encodes_and_resets() {
        let metrics = PrometheusMetrics::with_max_labels(10);
        metrics.set_missing_topics("daily", 2);
        let text = metrics.encode();
        assert!(
            text.contains("kafka_backup_missing_topics{backup_id=\"daily\"} 2"),
            "{text}"
        );
        metrics.set_missing_topics("daily", 0);
        assert!(metrics
            .encode()
            .contains("kafka_backup_missing_topics{backup_id=\"daily\"} 0"));
    }
}
