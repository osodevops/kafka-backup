//! Issue #274 — a segment is replayed in chunks of about 16 MB instead of
//! being held in memory as a whole. These restores have one segment of
//! several chunks. In-process broker mock, no Docker.

use std::collections::HashMap;
use std::time::Duration;

use kafka_backup_core::config::{RepartitioningStrategy, RestoreOptions, TopicRepartitioning};
use kafka_backup_core::manifest::{BackupRecord, OffsetRun, RestoreCheckpoint};
use kafka_backup_core::restore::RestoreEngine;
use tempfile::TempDir;

use super::produce_mock_broker::{Fault, MockBroker};
use super::restore_produce_path::{
    base_options, log_digest, record, restore_config, source_digest, write_backup, TOPIC,
};

/// 450 records of 100 kB: 45 MB, three chunks.
const RECORDS: i64 = 450;

fn source() -> Vec<BackupRecord> {
    (0..RECORDS)
        .map(|i| {
            let mut r = record(i, 16, false);
            r.value = Some(vec![i as u8; 100_000]);
            r
        })
        .collect()
}

fn options(dir: &TempDir) -> RestoreOptions {
    RestoreOptions {
        checkpoint_state: Some(dir.path().join("cp.json")),
        checkpoint_interval_secs: 3_600,
        produce_timeout_ms: 1_000,
        ..base_options()
    }
}

fn checkpoint(dir: &TempDir) -> RestoreCheckpoint {
    serde_json::from_slice(&std::fs::read(dir.path().join("cp.json")).unwrap()).unwrap()
}

#[tokio::test]
async fn a_segment_of_several_chunks_is_restored_in_order() {
    let broker = MockBroker::start(TOPIC, 1).await;
    let dir = TempDir::new().unwrap();
    let source = source();
    let partitions = HashMap::from([(0, source.clone())]);
    write_backup(dir.path(), "chunks", &partitions, RECORDS as usize).await;

    let report = RestoreEngine::new(restore_config(
        &broker.bootstrap(),
        dir.path(),
        "chunks",
        options(&dir),
    ))
    .unwrap()
    .run()
    .await
    .expect("restore");

    assert_eq!(report.records_restored, RECORDS as u64);
    assert_eq!(
        report.segments_processed, 1,
        "one segment, not one per chunk"
    );
    assert!(log_digest(&broker.log(0)) == source_digest(&source));
    assert_eq!(checkpoint(&dir).segments_completed.len(), 1);
    assert_eq!(
        report.offset_mapping.detailed_mappings[&format!("{TOPIC}/0")].runs(),
        [OffsetRun {
            source_start: 0,
            target_start: 0,
            len: RECORDS
        }]
    );
}

/// Killed in the second chunk: the segment is not complete, and the resumed
/// run carries on inside it.
#[tokio::test]
async fn a_restore_killed_in_a_later_chunk_resumes_there() {
    let broker = MockBroker::start(TOPIC, 1).await;
    let dir = TempDir::new().unwrap();
    let source = source();
    let partitions = HashMap::from([(0, source.clone())]);
    write_backup(dir.path(), "kill", &partitions, RECORDS as usize).await;
    let config = || restore_config(&broker.bootstrap(), dir.path(), "kill", options(&dir));

    // Batches hold ten records; the 26th request never gets an answer.
    broker.schedule(25, Fault::Hang);
    let first = config();
    let run = tokio::spawn(async move { RestoreEngine::new(first).unwrap().run().await });
    for _ in 0..2_000 {
        if broker.attempts().len() >= 26 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    run.abort();
    let _ = run.await;
    let written = broker.log(0).len();
    assert!((170..RECORDS as usize).contains(&written), "{written}");
    let mut cp = checkpoint(&dir);
    assert!(cp.segments_completed.is_empty());

    // As if the interrupted run's in-doubt window had passed.
    cp.last_checkpoint_time -= 3_600_000;
    std::fs::write(dir.path().join("cp.json"), serde_json::to_vec(&cp).unwrap()).unwrap();
    RestoreEngine::new(config())
        .unwrap()
        .run()
        .await
        .expect("resume");
    assert!(log_digest(&broker.log(0)) == source_digest(&source));
    assert_eq!(checkpoint(&dir).segments_completed.len(), 1);
}

#[tokio::test]
async fn repartitioning_completes_a_segment_after_its_last_chunk() {
    let broker = MockBroker::start(TOPIC, 3).await;
    let dir = TempDir::new().unwrap();
    let partitions = HashMap::from([(0, source())]);
    write_backup(dir.path(), "fan-out", &partitions, RECORDS as usize).await;

    let report = RestoreEngine::new(restore_config(
        &broker.bootstrap(),
        dir.path(),
        "fan-out",
        RestoreOptions {
            repartitioning: HashMap::from([(
                TOPIC.to_string(),
                TopicRepartitioning {
                    strategy: RepartitioningStrategy::Automatic,
                    target_partitions: 3,
                },
            )]),
            ..options(&dir)
        },
    ))
    .unwrap()
    .run()
    .await
    .expect("restore");

    assert_eq!(report.records_restored, RECORDS as u64);
    let written: usize = (0..3).map(|p| broker.log(p).len()).sum();
    assert_eq!(written, RECORDS as usize);
    assert_eq!(checkpoint(&dir).segments_completed.len(), 1);
}
