//! Issue #286 — the offset mapping of a topic that had itself been restored
//! before it was backed up was wrong: its records already carry the
//! `x-original-offset` of an earlier generation, and the mapping used that
//! one instead of the record's offset in the source topic. Consumer groups
//! were then reset to the wrong records.
//!
//! In-process broker mock, no Docker. The duplicate headers of the same
//! issue are covered by the unit tests in `restore::helpers` and by
//! `issue_154_offset_headers` (the mock collapses repeated header keys).

use std::collections::HashMap;

use kafka_backup_core::manifest::{BackupRecord, RecordHeader};
use kafka_backup_core::offset_headers::{
    X_ORIGINAL_OFFSET, X_ORIGINAL_TIMESTAMP, X_SOURCE_PARTITION,
};
use kafka_backup_core::restore::RestoreEngine;
use tempfile::TempDir;

use super::produce_mock_broker::MockBroker;
use super::restore_produce_path::{base_options, record, restore_config, write_backup, TOPIC};

fn header(key: &str, value: &[u8]) -> RecordHeader {
    RecordHeader {
        key: key.to_string(),
        value: Some(value.to_vec()),
    }
}

/// A record of a topic that was restored once (its first five records had
/// offsets 0-4 in the original topic and got 100-104 here) and then backed
/// up with the default `include_offset_headers: true`.
fn twice_restored(offset: i64) -> BackupRecord {
    let mut r = record(offset, 16, false);
    r.headers = vec![
        header("tenant", b"42"),
        header(X_ORIGINAL_OFFSET, &(offset - 100).to_le_bytes()),
        header(X_ORIGINAL_TIMESTAMP, &7i64.to_le_bytes()),
        header(X_SOURCE_PARTITION, &3i32.to_le_bytes()),
        header(X_ORIGINAL_OFFSET, &offset.to_le_bytes()),
        header(X_ORIGINAL_TIMESTAMP, &r.timestamp.to_le_bytes()),
    ];
    r
}

/// Offsets 0-4 were there before the restore wrote 100-104: the restored
/// records' old headers (0-4) collide with them.
fn source() -> Vec<BackupRecord> {
    (0..5)
        .map(|i| record(i, 16, false))
        .chain((100..105).map(twice_restored))
        .collect()
}

#[tokio::test]
async fn mapping_uses_the_archived_offset_not_an_older_header() {
    let broker = MockBroker::start(TOPIC, 1).await;
    let dir = TempDir::new().unwrap();
    write_backup(dir.path(), "chain", &HashMap::from([(0, source())]), 100).await;

    let report = RestoreEngine::new(restore_config(
        &broker.bootstrap(),
        dir.path(),
        "chain",
        base_options(),
    ))
    .unwrap()
    .run()
    .await
    .expect("restore");

    for (target, source) in (0..5).chain(100..105).enumerate() {
        let found = report
            .offset_mapping
            .resolve_target_offset(TOPIC, 0, source)
            .unwrap_or_else(|| panic!("source offset {source} is not mapped"));
        assert_eq!(found.target_offset, target as i64, "source offset {source}");
    }
}
