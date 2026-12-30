//! Fan-out repartitioning for restore to a different partition count.
//!
//! When restoring a backup to a cluster with fewer (or more) partitions,
//! this module re-partitions records on the fly using Kafka's default
//! murmur2 partitioner so that records land on the correct target partition
//! based on their key — just like a native Kafka producer.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex, Semaphore};
use tracing::{debug, info, warn};

use crate::circuit_breaker::CircuitBreaker;
use crate::config::{RepartitioningStrategy, RestoreOptions, TopicRepartitioning};
use crate::health::HealthCheck;
use crate::kafka::produce::{record_size_upper_bound, RECORD_BATCH_OVERHEAD};
use crate::kafka::PartitionLeaderRouter;
use crate::manifest::{
    BackupRecord, PartitionRestoreReport, RestoreCheckpoint, SegmentMetadata, TopicBackup,
    TopicRestoreReport,
};
use crate::metrics::PerformanceMetrics;
use crate::segment::SegmentStream;
use crate::storage::StorageBackend;
use crate::{Error, Result};

use super::helpers;
use super::produce_path::{ProducePath, RecordOrigin};
use super::telemetry::{payload_bytes, RestoreTelemetry};

/// Kafka's default seed for murmur2 hashing (0x9747b28c).
const KAFKA_MURMUR2_SEED: u32 = murmur2::KAFKA_SEED;

/// Channel capacity for backpressure between reader and writer tasks.
const CHANNEL_CAPACITY: usize = 1_000;

/// One record on its way from a reader to a writer, with the
/// acknowledgement tracker of the segment it came from.
type Routed = (BackupRecord, Arc<SegmentAck>);

/// Tracks the records of one segment across the writers they were routed
/// to: the segment is marked complete in the checkpoint only once every
/// one of them was acknowledged by the target, so a resume never skips a
/// segment whose records were merely queued.
pub(crate) struct SegmentAck {
    key: String,
    remaining: AtomicUsize,
    checkpoint: Arc<Mutex<Option<RestoreCheckpoint>>>,
}

impl SegmentAck {
    /// The reader holds one count until it has sent all of the segment, so
    /// the acknowledged chunks before that do not complete it: it calls
    /// [`Self::expect`] for every chunk and finally `acknowledge(1)`.
    fn new(key: &str, checkpoint: Arc<Mutex<Option<RestoreCheckpoint>>>) -> Self {
        Self {
            key: key.to_string(),
            remaining: AtomicUsize::new(1),
            checkpoint,
        }
    }

    /// `count` more records are about to be sent.
    fn expect(&self, count: usize) {
        self.remaining.fetch_add(count, Ordering::AcqRel);
    }

    /// `count` of the segment's records were acknowledged.
    async fn acknowledge(&self, count: usize) {
        if self.remaining.fetch_sub(count, Ordering::AcqRel) == count {
            helpers::mark_segment_completed(&self.checkpoint, &self.key).await;
        }
    }
}

/// Acknowledge the records of a produced batch, segment by segment.
async fn acknowledge_segments(acks: &[Arc<SegmentAck>]) {
    let mut i = 0;
    while i < acks.len() {
        let mut j = i + 1;
        while j < acks.len() && Arc::ptr_eq(&acks[i], &acks[j]) {
            j += 1;
        }
        acks[i].acknowledge(j - i).await;
        i = j;
    }
}

/// Partitioner that routes records to target partitions.
pub struct Partitioner {
    strategy: RepartitioningStrategy,
    target_partitions: i32,
    round_robin_counter: AtomicI32,
}

impl Partitioner {
    pub fn new(strategy: RepartitioningStrategy, target_partitions: i32) -> Self {
        Self {
            strategy,
            target_partitions,
            round_robin_counter: AtomicI32::new(0),
        }
    }

    /// Compute the target partition for a record.
    ///
    /// - **Murmur2 + key present** (including empty `[]`): `(murmur2(key) as i32 & 0x7fffffff) % N`
    /// - **Murmur2 + key is None**: atomic round-robin
    /// - **Automatic**: round-robin for all records
    pub fn partition(&self, key: Option<&[u8]>) -> i32 {
        match self.strategy {
            RepartitioningStrategy::Murmur2 => match key {
                Some(k) => {
                    let hash = murmur2::murmur2(k, KAFKA_MURMUR2_SEED);
                    ((hash as i32) & 0x7fffffff) % self.target_partitions
                }
                None => self.next_round_robin(),
            },
            RepartitioningStrategy::Automatic => self.next_round_robin(),
        }
    }

    fn next_round_robin(&self) -> i32 {
        let val = self.round_robin_counter.fetch_add(1, Ordering::Relaxed);
        // Wrap-safe: use unsigned modulo via rem_euclid
        val.rem_euclid(self.target_partitions)
    }
}

/// Restore a topic using fan-out repartitioning.
///
/// N source-partition reader tasks feed M target-partition writer tasks
/// through bounded channels, with the `Partitioner` routing each record
/// to the correct channel based on its key. Produced batches, segments and
/// completed target partitions are reported to `telemetry`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn restore_topic_repartitioned(
    topic_backup: &TopicBackup,
    target_topic: &str,
    repart_config: &TopicRepartitioning,
    options: &RestoreOptions,
    router: Arc<PartitionLeaderRouter>,
    produce_path: ProducePath,
    storage: Arc<dyn StorageBackend>,
    metrics: Arc<PerformanceMetrics>,
    health: Arc<HealthCheck>,
    kafka_cb: Arc<CircuitBreaker>,
    storage_cb: Arc<CircuitBreaker>,
    checkpoint: Arc<Mutex<Option<RestoreCheckpoint>>>,
    telemetry: Arc<RestoreTelemetry>,
) -> Result<TopicRestoreReport> {
    let num_target_partitions = repart_config.target_partitions;
    info!(
        "Repartitioning topic {} -> {} ({} source partitions -> {} target partitions, strategy: {:?})",
        topic_backup.name,
        target_topic,
        topic_backup.partitions.len(),
        num_target_partitions,
        repart_config.strategy,
    );

    // Filter source partitions
    let partitions_to_restore: Vec<_> = topic_backup
        .partitions
        .iter()
        .filter(|p| {
            options
                .source_partitions
                .as_ref()
                .map(|filter| filter.contains(&p.partition_id))
                .unwrap_or(true)
        })
        .collect();

    if partitions_to_restore.is_empty() {
        debug!(
            "No partitions to restore for topic {} after filtering",
            topic_backup.name
        );
        return Ok(TopicRestoreReport {
            source_topic: topic_backup.name.clone(),
            target_topic: target_topic.to_string(),
            partitions: Vec::new(),
            records: 0,
            bytes: 0,
            records_dropped_by_filter: 0,
            records_tombstoned_by_filter: 0,
            schema_ids_rewritten: 0,
            schema_ids_unmapped: 0,
        });
    }

    // Create M bounded channels (one per target partition)
    let mut senders: Vec<mpsc::Sender<Routed>> = Vec::with_capacity(num_target_partitions as usize);
    let mut receivers: Vec<Option<mpsc::Receiver<Routed>>> =
        Vec::with_capacity(num_target_partitions as usize);

    for _ in 0..num_target_partitions {
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        senders.push(tx);
        receivers.push(Some(rx));
    }

    let partitioner = Arc::new(Partitioner::new(
        repart_config.strategy,
        num_target_partitions,
    ));
    let cancel = Arc::new(AtomicBool::new(false));
    // Topic-level filter counters, shared by all reader tasks.
    let filter_dropped = Arc::new(AtomicU64::new(0));
    let filter_tombstoned = Arc::new(AtomicU64::new(0));
    let schema_ids = Arc::new(helpers::SchemaIdCounts::default());

    // Spawn N reader tasks
    let semaphore = Arc::new(Semaphore::new(options.max_concurrent_partitions));
    let mut reader_handles = Vec::new();

    for partition_backup in &partitions_to_restore {
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let segments = partition_backup.segments.clone();
        let source_partition = partition_backup.partition_id;
        let source_topic = topic_backup.name.clone();
        let senders = senders.clone();
        let partitioner = Arc::clone(&partitioner);
        let cancel = Arc::clone(&cancel);
        let filter_dropped = Arc::clone(&filter_dropped);
        let filter_tombstoned = Arc::clone(&filter_tombstoned);
        let schema_ids = Arc::clone(&schema_ids);
        let storage = Arc::clone(&storage);
        let storage_cb = Arc::clone(&storage_cb);
        let health = Arc::clone(&health);
        let checkpoint = Arc::clone(&checkpoint);
        let options = options.clone();
        let telemetry = Arc::clone(&telemetry);

        reader_handles.push(tokio::spawn(async move {
            let result = run_reader(
                &source_topic,
                source_partition,
                &segments,
                &senders,
                &partitioner,
                &cancel,
                storage.as_ref(),
                &storage_cb,
                &health,
                &checkpoint,
                &options,
                &schema_ids,
                &filter_dropped,
                &filter_tombstoned,
                &telemetry,
            )
            .await;
            if result.is_err() {
                cancel.store(true, Ordering::Relaxed);
            }
            drop(permit);
            result
        }));
    }

    // Drop our copies of the senders so writers see EOF when all readers finish
    drop(senders);

    // Spawn M writer tasks (one per target partition)
    let mut writer_handles = Vec::new();

    for target_partition in 0..num_target_partitions {
        let rx = receivers[target_partition as usize]
            .take()
            .expect("receiver already taken");
        let produce_path = produce_path.clone();
        let source_topic = topic_backup.name.clone();
        let target_topic = target_topic.to_string();
        let cancel = Arc::clone(&cancel);
        let kafka_cb = Arc::clone(&kafka_cb);
        let health = Arc::clone(&health);
        let metrics = Arc::clone(&metrics);
        let telemetry = Arc::clone(&telemetry);

        writer_handles.push(tokio::spawn(async move {
            run_writer(
                rx,
                &produce_path,
                &source_topic,
                &target_topic,
                target_partition,
                &cancel,
                &kafka_cb,
                &health,
                &metrics,
                &telemetry,
            )
            .await
        }));
    }
    drop(router);

    // Join all reader tasks
    let mut reader_errors = Vec::new();
    for handle in reader_handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => reader_errors.push(e),
            Err(e) => reader_errors.push(Error::Io(std::io::Error::other(format!(
                "Reader task join error: {}",
                e
            )))),
        }
    }

    // Join all writer tasks
    let mut partition_reports = Vec::new();
    let mut total_records = 0u64;
    let mut total_bytes = 0u64;

    for handle in writer_handles {
        match handle.await {
            Ok(Ok(Some(report))) => {
                total_records += report.records;
                total_bytes += report.bytes;
                partition_reports.push(report);
                telemetry.partition_completed();
            }
            // Stopped early by a failure reported by another task.
            Ok(Ok(None)) => {}
            Ok(Err(e)) => reader_errors.push(e),
            Err(e) => reader_errors.push(Error::Io(std::io::Error::other(format!(
                "Writer task join error: {}",
                e
            )))),
        }
    }

    if let Some(first_err) = reader_errors.into_iter().next() {
        return Err(first_err);
    }

    let (schema_ids_rewritten, schema_ids_unmapped) = schema_ids.finish(&topic_backup.name);
    Ok(TopicRestoreReport {
        source_topic: topic_backup.name.clone(),
        target_topic: target_topic.to_string(),
        partitions: partition_reports,
        records: total_records,
        bytes: total_bytes,
        records_dropped_by_filter: filter_dropped.load(Ordering::Relaxed),
        records_tombstoned_by_filter: filter_tombstoned.load(Ordering::Relaxed),
        schema_ids_rewritten,
        schema_ids_unmapped,
    })
}

/// Reader task: reads segments from storage, routes records through partitioner to channels.
#[allow(clippy::too_many_arguments)]
async fn run_reader(
    source_topic: &str,
    source_partition: i32,
    segments: &[SegmentMetadata],
    senders: &[mpsc::Sender<Routed>],
    partitioner: &Partitioner,
    cancel: &Arc<AtomicBool>,
    storage: &dyn StorageBackend,
    storage_cb: &CircuitBreaker,
    health: &HealthCheck,
    checkpoint: &Arc<Mutex<Option<RestoreCheckpoint>>>,
    options: &RestoreOptions,
    schema_ids: &helpers::SchemaIdCounts,
    filter_dropped: &AtomicU64,
    filter_tombstoned: &AtomicU64,
    telemetry: &RestoreTelemetry,
) -> Result<()> {
    // Filter segments by time window
    let filtered_segments: Vec<&SegmentMetadata> = segments
        .iter()
        .filter(|s| s.overlaps_time_window(options.time_window_start, options.time_window_end))
        .collect();

    // Check which segments are already completed (for resume)
    let completed_segments: HashSet<String> = {
        let cp = checkpoint.lock().await;
        cp.as_ref()
            .map(|c| c.segments_completed.iter().cloned().collect())
            .unwrap_or_default()
    };

    // Source-offset order, never producing an offset twice when a legacy
    // manifest lists overlapping segments.
    let mut overlap = helpers::OverlapGuard::default();
    for segment in helpers::segments_in_offset_order(filtered_segments) {
        // Abort if a writer has failed
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }

        if completed_segments.contains(&segment.key) {
            debug!("Skipping completed segment: {}", segment.key);
            continue;
        }

        let read_failed = |e: Error| {
            storage_cb.record_failure();
            health.mark_degraded("storage", &format!("Read error: {}", e));
            e
        };
        let mut stream = SegmentStream::open(storage, segment)
            .await
            .map_err(read_failed)?;
        storage_cb.record_success();
        health.mark_healthy("storage");
        overlap.next_segment();
        let mut overlapping = 0;
        // The segment is marked complete by the writers, once all its records
        // are acknowledged.
        let ack = Arc::new(SegmentAck::new(&segment.key, Arc::clone(checkpoint)));

        // One chunk of the segment in memory at a time (issue #274).
        while let Some(mut records) = stream.next_chunk().map_err(read_failed)? {
            overlapping += overlap.skip_restored(&mut records);
            let filtered = helpers::filter_records_by_time(records, options);

            // Programmatic record filter (Keep / Drop / Tombstone), if set. The
            // fan-out path records no per-record offset mapping, so only the
            // counters are tracked here.
            let filtered = match &options.record_filter {
                Some(handle) => {
                    let (kept, outcome) =
                        super::filter::apply_record_filter(source_topic, filtered, handle);
                    filter_dropped.fetch_add(outcome.dropped, Ordering::Relaxed);
                    filter_tombstoned.fetch_add(outcome.tombstoned, Ordering::Relaxed);
                    kept
                }
                None => filtered,
            };

            // Same order as the 1:1 path: the record transform, the schema-ID
            // rewrite, then the offset headers. Both run before the partitioner
            // sees the key, so a key whose schema ID is rewritten is routed by
            // the bytes a native producer on the target would write. A failure
            // stops the other readers and the writers too (the task wrapper
            // sets `cancel`).
            let mut filtered =
                super::transform::apply(source_topic, filtered, options.record_transform.as_ref())?;
            helpers::rewrite_schema_ids(
                &mut filtered,
                source_topic,
                source_partition,
                options,
                schema_ids,
            )?;

            let stripped = helpers::strip_offset_headers(filtered, options);
            let records_to_send =
                helpers::inject_offset_headers(stripped, source_partition, options);

            // Route each record through the partitioner.
            ack.expect(records_to_send.len());
            for record in records_to_send {
                if cancel.load(Ordering::Relaxed) {
                    return Ok(());
                }

                let target_partition = partitioner.partition(record.key.as_deref());
                if senders[target_partition as usize]
                    .send((record, Arc::clone(&ack)))
                    .await
                    .is_err()
                {
                    // Channel closed — writer died, cancellation will propagate
                    return Ok(());
                }
            }
        }
        if overlapping > 0 {
            warn!(
                "{}:{}: skipped {} record(s) in {} already restored from an overlapping segment",
                source_topic, source_partition, overlapping, segment.key
            );
        }
        telemetry.segment_processed();
        ack.acknowledge(1).await;
    }

    debug!("Reader for {}:{} finished", source_topic, source_partition);
    Ok(())
}

/// Writer task: receives records from a channel and produces them in
/// batches capped by record count and encoded bytes. `None` when it stopped
/// early because a reader or another writer failed (that error is the
/// topic's result).
#[allow(clippy::too_many_arguments)]
async fn run_writer(
    mut rx: mpsc::Receiver<Routed>,
    produce_path: &ProducePath,
    source_topic: &str,
    target_topic: &str,
    target_partition: i32,
    cancel: &Arc<AtomicBool>,
    kafka_cb: &CircuitBreaker,
    health: &HealthCheck,
    metrics: &PerformanceMetrics,
    telemetry: &RestoreTelemetry,
) -> Result<Option<PartitionRestoreReport>> {
    let batch_size = produce_path.max_batch_records();
    let max_batch_bytes = produce_path.max_batch_bytes();
    let mut total_records = 0u64;
    let mut total_bytes = 0u64;

    let mut batch: Vec<BackupRecord> = Vec::with_capacity(batch_size);
    // The segment tracker of each record in `batch`.
    let mut acks: Vec<Arc<SegmentAck>> = Vec::with_capacity(batch_size);
    // A record drained from the channel that did not fit the previous batch.
    let mut carry: Option<Routed> = None;
    let mut stopped = false;

    loop {
        // A reader or another writer failed: stop before the next batch.
        // Records still queued are not acknowledged, so their segments stay
        // incomplete in the checkpoint.
        if cancel.load(Ordering::Relaxed) {
            stopped = true;
            break;
        }
        // Start the batch with the carried record, else block on the first one
        let mut batch_encoded = RECORD_BATCH_OVERHEAD;
        let first = match carry.take() {
            Some(routed) => routed,
            None => match rx.recv().await {
                Some(routed) => routed,
                None => break, // channel closed, all readers done
            },
        };
        batch_encoded += record_size_upper_bound(&first.0);
        batch.push(first.0);
        acks.push(first.1);

        // Non-blocking drain to fill the batch up to both caps
        while batch.len() < batch_size {
            match rx.try_recv() {
                Ok(routed) => {
                    let size = record_size_upper_bound(&routed.0);
                    if batch_encoded + size > max_batch_bytes {
                        carry = Some(routed);
                        break;
                    }
                    batch_encoded += size;
                    batch.push(routed.0);
                    acks.push(routed.1);
                }
                Err(_) => break,
            }
        }

        // The fan-out path has no single source partition per writer; the
        // error names the record's source offset and the target partition.
        if let Err(e) = produce_path.check_record_sizes(
            &batch,
            RecordOrigin {
                source_topic,
                source_partition: -1,
            },
            target_topic,
            target_partition,
        ) {
            cancel.store(true, Ordering::Relaxed);
            return Err(e);
        }

        let batch_bytes = payload_bytes(&batch);

        // Produce (after the restore-wide rate limit, unless the restore
        // started stopping while the batch waited for it)
        match produce_path
            .produce(target_topic, target_partition, &batch, || {
                cancel.load(Ordering::Relaxed)
            })
            .await
        {
            Ok(None) => {
                stopped = true;
                break;
            }
            Ok(Some(_)) => {
                kafka_cb.record_success();
                health.mark_healthy("kafka");
                acknowledge_segments(&acks).await;

                total_records += batch.len() as u64;
                total_bytes += batch_bytes;
                metrics.record_records(batch.len() as u64);
                metrics.record_bytes(batch_bytes, batch_bytes);
                health.record_records(batch.len() as u64);
                telemetry.record_produced(target_topic, target_partition, &batch);
            }
            Err(e) => {
                kafka_cb.record_failure();
                health.mark_degraded("kafka", &format!("Produce error: {}", e));
                cancel.store(true, Ordering::Relaxed);
                return Err(e);
            }
        }

        batch.clear();
        acks.clear();
    }

    // A writer whose readers all stopped because one failed also ends here
    // with the channel closed: it did not finish the topic either.
    if stopped || cancel.load(Ordering::Relaxed) {
        debug!(
            "Writer for {}:{} stopped after {} records: a reader or writer failed",
            target_topic, target_partition, total_records
        );
        return Ok(None);
    }
    debug!(
        "Writer for {}:{} finished ({} records)",
        target_topic, target_partition, total_records
    );

    Ok(Some(PartitionRestoreReport {
        source_partition: -1, // N:M mapping, no single source
        target_partition,
        segments_processed: 0, // tracked by readers
        records: total_records,
        bytes: total_bytes,
        first_offset: 0,
        last_offset: 0,
        first_timestamp: 0,
        last_timestamp: 0,
        records_dropped_by_filter: 0, // tracked at topic level by readers
        records_tombstoned_by_filter: 0,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Murmur2 cross-language verification ────────────────────────────
    // The murmur2 crate implements Kafka's murmur2 algorithm with KAFKA_SEED.
    // We verify determinism and the toPositive + modulo partition assignment.

    #[test]
    fn test_murmur2_known_keys() {
        // Verify the hash is deterministic and the seed constant matches
        assert_eq!(KAFKA_MURMUR2_SEED, 0x9747b28c);

        let keys: Vec<&[u8]> = vec![b"hello", b"test-key", b"", b"order-12345"];
        for key in &keys {
            let h1 = murmur2::murmur2(key, KAFKA_MURMUR2_SEED);
            let h2 = murmur2::murmur2(key, KAFKA_MURMUR2_SEED);
            assert_eq!(h1, h2, "murmur2 must be deterministic for key {:?}", key);
        }

        // Different keys should (almost certainly) produce different hashes
        let h_hello = murmur2::murmur2(b"hello", KAFKA_MURMUR2_SEED);
        let h_world = murmur2::murmur2(b"world", KAFKA_MURMUR2_SEED);
        assert_ne!(h_hello, h_world);
    }

    #[test]
    fn test_murmur2_partition_assignment() {
        // Verify toPositive: (hash as i32 & 0x7fffffff) is always >= 0
        let keys: Vec<&[u8]> = vec![b"hello", b"test-key", b"", b"order-12345", b"\xff\xff"];
        for key in &keys {
            let hash = murmur2::murmur2(key, KAFKA_MURMUR2_SEED);
            let positive = (hash as i32) & 0x7fffffff;
            assert!(
                positive >= 0,
                "toPositive must produce non-negative for {:?}",
                key
            );
            let partition = positive % 6;
            assert!((0..6).contains(&partition));
        }
    }

    // ── Segment acknowledgement ────────────────────────────────────────

    #[tokio::test]
    async fn segment_is_completed_only_once_every_record_is_acknowledged() {
        let checkpoint = Arc::new(Mutex::new(Some(RestoreCheckpoint::new(
            "b".to_string(),
            "h".to_string(),
        ))));
        let completed = |cp: &Option<RestoreCheckpoint>| {
            let mut keys = cp.as_ref().unwrap().segments_completed.clone();
            keys.sort();
            keys
        };
        let sent = |key, records| {
            let ack = Arc::new(SegmentAck::new(key, Arc::clone(&checkpoint)));
            ack.expect(records);
            ack
        };
        let a = sent("seg-a", 3);
        let b = sent("seg-b", 2);

        // Writer 1 acknowledges two records of a and one of b.
        acknowledge_segments(&[a.clone(), a.clone(), b.clone()]).await;
        assert!(completed(&*checkpoint.lock().await).is_empty());

        // Writer 2 acknowledges the rest of b, then the rest of a.
        acknowledge_segments(std::slice::from_ref(&b)).await;
        // Everything sent of b is acknowledged, but the reader may still have
        // more of it to send.
        assert!(completed(&*checkpoint.lock().await).is_empty());
        b.expect(1);
        b.acknowledge(1).await; // the reader is done
        assert!(completed(&*checkpoint.lock().await).is_empty());
        acknowledge_segments(std::slice::from_ref(&b)).await;
        assert_eq!(completed(&*checkpoint.lock().await), vec!["seg-b"]);

        // The reader finishes before the writers.
        a.acknowledge(1).await;
        assert_eq!(completed(&*checkpoint.lock().await), vec!["seg-b"]);
        acknowledge_segments(std::slice::from_ref(&a)).await;
        assert_eq!(completed(&*checkpoint.lock().await), vec!["seg-a", "seg-b"]);
    }

    // ── Partitioner behavior ───────────────────────────────────────────

    #[test]
    fn test_empty_key_is_hashed() {
        // Empty key (Some(vec![])) should be hashed, NOT round-robin
        let p = Partitioner::new(RepartitioningStrategy::Murmur2, 10);
        let key: Vec<u8> = vec![];
        let p1 = p.partition(Some(&key));
        let p2 = p.partition(Some(&key));
        assert_eq!(p1, p2, "Empty key must hash deterministically");
    }

    #[test]
    fn test_null_key_round_robin() {
        let p = Partitioner::new(RepartitioningStrategy::Murmur2, 3);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..9 {
            seen.insert(p.partition(None));
        }
        // After 9 calls with 3 partitions, should have hit all 3
        assert_eq!(
            seen.len(),
            3,
            "Null key must round-robin across all partitions"
        );
    }

    #[test]
    fn test_automatic_round_robin() {
        let p = Partitioner::new(RepartitioningStrategy::Automatic, 4);
        let key = b"some-key";
        let results: Vec<i32> = (0..8).map(|_| p.partition(Some(key))).collect();
        // Should cycle: 0,1,2,3,0,1,2,3
        assert_eq!(results, vec![0, 1, 2, 3, 0, 1, 2, 3]);
    }

    #[test]
    fn test_determinism() {
        let p = Partitioner::new(RepartitioningStrategy::Murmur2, 12);
        let key = b"deterministic-key";
        let first = p.partition(Some(key));
        for _ in 0..1000 {
            assert_eq!(p.partition(Some(key)), first);
        }
    }
}
