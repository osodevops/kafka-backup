//! Compares a compacted topic with its archive by key.
//!
//! Kafka removes superseded records of a compacted topic whenever the log
//! cleaner runs, so between a backup (or a restore) and the validation the
//! record count can only be compared if nothing was cleaned (issue #288).
//! What compaction guarantees is the latest value of every key, so that is
//! what is checked. A superseded record that is missing cannot be told from a
//! compacted one.

use std::collections::HashMap;

use sha2::{Digest, Sha256};

use crate::manifest::BackupRecord;

/// The topic configs the comparison depends on.
#[derive(Debug, Clone)]
pub(super) struct TopicPolicy {
    pub(super) cleanup_policy: String,
    /// Records carry the time they were appended, not their own.
    append_time: bool,
}

impl TopicPolicy {
    /// `None` when the topic is not compacted.
    pub(super) fn compacted(config: &HashMap<String, String>) -> Option<Self> {
        let cleanup_policy = config.get("cleanup.policy")?;
        cleanup_policy
            .split(',')
            .any(|policy| policy.trim() == "compact")
            .then(|| Self {
                cleanup_policy: cleanup_policy.clone(),
                append_time: config
                    .get("message.timestamp.type")
                    .is_some_and(|t| t == "LogAppendTime"),
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnCluster {
    Missing,
    /// The key's latest record is the archived one.
    Same,
    /// A different value, written after the archived one.
    Newer,
    /// A different value that is not newer: the archived one was lost.
    Outdated,
}

struct Latest {
    value: u64,
    timestamp: i64,
    tombstone: bool,
    on_cluster: OnCluster,
}

/// The latest archived value of every key of one partition. Holds hashes, not
/// data: 128 bits per key and 64 per value.
#[derive(Default)]
pub(super) struct LatestValues {
    keys: HashMap<[u8; 16], Latest>,
    records_without_key: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct KeyComparison {
    pub(super) compared: u64,
    pub(super) missing: u64,
    pub(super) outdated: u64,
    pub(super) updated: u64,
    pub(super) records_without_key: u64,
}

impl KeyComparison {
    /// Keys whose latest archived value compaction cannot have removed.
    pub(super) fn lost(&self) -> u64 {
        self.missing + self.outdated
    }
}

impl LatestValues {
    /// Add an archived record; call in offset order.
    pub(super) fn archived(&mut self, record: &BackupRecord) {
        let Some(key) = &record.key else {
            self.records_without_key += 1;
            return;
        };
        self.keys.insert(
            key_hash(key),
            Latest {
                value: value_hash(record),
                timestamp: record.timestamp,
                tombstone: record.value.is_none(),
                on_cluster: OnCluster::Missing,
            },
        );
    }

    /// Compare a record on the cluster; call in offset order, so that each
    /// key ends up compared with its latest record.
    pub(super) fn on_cluster(&mut self, record: &BackupRecord, policy: &TopicPolicy) {
        let Some(latest) = record
            .key
            .as_ref()
            .and_then(|key| self.keys.get_mut(&key_hash(key)))
        else {
            return;
        };
        latest.on_cluster = if value_hash(record) == latest.value {
            OnCluster::Same
        } else if !policy.append_time && record.timestamp > latest.timestamp {
            OnCluster::Newer
        } else {
            OnCluster::Outdated
        };
    }

    pub(super) fn finish(self) -> KeyComparison {
        let mut result = KeyComparison {
            compared: self.keys.len() as u64,
            records_without_key: self.records_without_key,
            ..Default::default()
        };
        for latest in self.keys.values() {
            match latest.on_cluster {
                // Kafka removes a tombstone after delete.retention.ms.
                OnCluster::Missing if latest.tombstone => {}
                OnCluster::Missing => result.missing += 1,
                OnCluster::Outdated => result.outdated += 1,
                OnCluster::Newer => result.updated += 1,
                OnCluster::Same => {}
            }
        }
        result
    }
}

fn key_hash(key: &[u8]) -> [u8; 16] {
    let digest = Sha256::digest(key);
    digest[..16].try_into().expect("a SHA-256 has 32 bytes")
}

/// Tells a null value (tombstone) from an empty one.
fn value_hash(record: &BackupRecord) -> u64 {
    let mut hasher = Sha256::new();
    if let Some(value) = &record.value {
        hasher.update([1]);
        hasher.update(value);
    }
    u64::from_le_bytes(
        hasher.finalize()[..8]
            .try_into()
            .expect("a SHA-256 has 32 bytes"),
    )
}
