//! Hourly backup folders and restore chains.
//!
//! With `backup.hourly_folders` a continuous backup writes every hour into
//! `<backup_id>/<YYYY-MM-DD-HH>-00-00` (UTC) with its own manifest, segments and
//! consumer-group snapshot. A start that finds no folder for the current hour
//! opens `<backup_id>/<YYYY-MM-DD-HH-MM-SS>` (the start time) as a FULL folder:
//! every partition is read from its earliest offset. Its full pass finishes
//! when every partition has been read up to the offsets taken when the folder
//! was opened; that is marked `complete` (+ `complete_at`) in its manifest and
//! in the index, and the process goes on writing new records into the folder
//! until the hour changes. A one-shot full backup writes
//! `<backup_id>/<YYYY-MM-DD-HH-MM-SS>.full`. Every opened folder is appended to
//! `<backup_id>/folders.json` (`full` = it started with a full pass).
//!
//! A restore to the point T reads the chain: the last full folder whose full
//! pass completed at or before T (else the first folder), every folder after
//! it opened at or before T, and the first folder opened after T (it holds
//! records with a time at or before T read after the hour changed). Each
//! folder added to the chain drops what the chain already covers.

use std::collections::BTreeMap;

use bytes::Bytes;
use chrono::{NaiveDateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};

use crate::manifest::{BackupManifest, PartitionBackup, TopicBackup};
use crate::storage::{get_if_exists, StorageBackend};
use crate::{Error, Result};

/// Name of the folder index under `<backup_id>/`.
pub const FOLDERS_INDEX: &str = "folders.json";

/// Suffix of a one-shot full folder name (`<YYYY-MM-DD-HH-MM-SS>.full`).
pub const FULL_SUFFIX: &str = ".full";

/// One folder of an hourly-folder backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FolderEntry {
    /// `<YYYY-MM-DD-HH>-00-00` (hourly), `<YYYY-MM-DD-HH-MM-SS>` (a continuous
    /// start) or `<YYYY-MM-DD-HH-MM-SS>.full` (one-shot).
    pub folder: String,
    /// When the folder was opened (epoch milliseconds).
    pub opened_at: i64,
    /// The folder started with a full pass (every partition from its earliest
    /// offset).
    #[serde(default)]
    pub full: bool,
    /// When that full pass finished (epoch ms); the manifest carries the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete_at: Option<i64>,
}

/// The hourly folder of the UTC hour of `at_ms`.
pub fn hourly_folder(at_ms: i64) -> String {
    let t = Utc.timestamp_millis_opt(at_ms).single().unwrap_or_default();
    t.format("%Y-%m-%d-%H-00-00").to_string()
}

/// The folder a continuous backup opens when it starts at `at_ms` without a
/// folder for the current hour (a full folder, named by the start time).
pub fn start_folder(at_ms: i64) -> String {
    let t = Utc.timestamp_millis_opt(at_ms).single().unwrap_or_default();
    t.format("%Y-%m-%d-%H-%M-%S").to_string()
}

/// The folder of a one-shot full backup opened at `at_ms`.
pub fn full_folder(at_ms: i64) -> String {
    format!("{}{FULL_SUFFIX}", start_folder(at_ms))
}

/// The hour (`<YYYY-MM-DD-HH>-00-00`) a folder belongs to.
pub fn folder_hour(folder: &str) -> String {
    match folder.get(..13) {
        Some(hour) => format!("{hour}-00-00"),
        None => folder.to_string(),
    }
}

/// A one-shot full folder: named `<YYYY-MM-DD-HH-MM-SS>.full`.
pub fn is_one_shot(folder: &str) -> bool {
    folder.ends_with(FULL_SUFFIX)
}

/// The storage prefix of `folder` (manifest, segments and snapshot keys
/// start with it).
pub fn folder_prefix(backup_id: &str, folder: &str) -> String {
    format!("{backup_id}/{folder}")
}

/// When a folder was opened, from its name (for a backup set without an
/// index): the time in the name. A folder not opened on the hour, and every
/// one-shot folder, started with a full pass.
pub fn parse_folder(folder: &str) -> Option<FolderEntry> {
    let stamp = folder.strip_suffix(FULL_SUFFIX).unwrap_or(folder);
    if stamp.len() != 19 || !stamp.is_ascii() {
        return None;
    }
    let at = NaiveDateTime::parse_from_str(stamp, "%Y-%m-%d-%H-%M-%S").ok()?;
    let at = Utc.from_utc_datetime(&at).timestamp_millis();
    Some(FolderEntry {
        folder: folder.to_string(),
        opened_at: at,
        full: is_one_shot(folder) || !stamp.ends_with("-00-00"),
        complete_at: None,
    })
}

/// The folders of `backup_id`, oldest first: from `folders.json`, else from a
/// listing of the folder manifests.
pub async fn read_index(storage: &dyn StorageBackend, backup_id: &str) -> Result<Vec<FolderEntry>> {
    let key = format!("{backup_id}/{FOLDERS_INDEX}");
    let mut entries: Vec<FolderEntry> = match get_if_exists(storage, &key).await? {
        Some(data) => serde_json::from_slice(&data)?,
        None => {
            let prefix = format!("{backup_id}/");
            storage
                .list(&prefix)
                .await?
                .into_iter()
                .filter_map(|k| {
                    let rest = k.strip_prefix(&prefix)?;
                    let folder = rest.strip_suffix("/manifest.json")?;
                    parse_folder(folder)
                })
                .collect()
        }
    };
    entries.sort_by(|a, b| a.opened_at.cmp(&b.opened_at).then(a.folder.cmp(&b.folder)));
    entries.dedup_by(|a, b| a.folder == b.folder);
    Ok(entries)
}

/// Append `entry` to `folders.json` (no-op when the folder is listed).
pub async fn append_index(
    storage: &dyn StorageBackend,
    backup_id: &str,
    entry: FolderEntry,
) -> Result<()> {
    let key = format!("{backup_id}/{FOLDERS_INDEX}");
    let mut entries: Vec<FolderEntry> = match get_if_exists(storage, &key).await? {
        Some(data) => serde_json::from_slice(&data)?,
        None => Vec::new(),
    };
    if entries.iter().any(|e| e.folder == entry.folder) {
        return Ok(());
    }
    entries.push(entry);
    storage
        .put(&key, Bytes::from(serde_json::to_vec_pretty(&entries)?))
        .await
}

/// Mark the full pass of `folder` finished at `at_ms` in `folders.json` (a
/// folder missing from the index is added from its name).
pub async fn set_complete(
    storage: &dyn StorageBackend,
    backup_id: &str,
    folder: &str,
    at_ms: i64,
) -> Result<()> {
    let key = format!("{backup_id}/{FOLDERS_INDEX}");
    let mut entries: Vec<FolderEntry> = match get_if_exists(storage, &key).await? {
        Some(data) => serde_json::from_slice(&data)?,
        None => Vec::new(),
    };
    match entries.iter_mut().find(|e| e.folder == folder) {
        Some(e) => {
            e.full = true;
            e.complete_at = Some(at_ms);
        }
        None => {
            if let Some(mut e) = parse_folder(folder) {
                e.full = true;
                e.complete_at = Some(at_ms);
                entries.push(e);
            }
        }
    }
    storage
        .put(&key, Bytes::from(serde_json::to_vec_pretty(&entries)?))
        .await
}

async fn load_folder_manifest(
    storage: &dyn StorageBackend,
    backup_id: &str,
    folder: &str,
) -> Result<Option<BackupManifest>> {
    let key = format!("{}/manifest.json", folder_prefix(backup_id, folder));
    match get_if_exists(storage, &key).await? {
        Some(data) => Ok(Some(serde_json::from_slice(&data)?)),
        None => Ok(None),
    }
}

/// The folders a restore to `at_ms` reads, in order, and the index of the
/// last folder opened at or before `at_ms` (its consumer-group snapshot is
/// the one to use). `None` when no folder was opened by `at_ms`.
pub async fn chain_folders(
    storage: &dyn StorageBackend,
    backup_id: &str,
    entries: &[FolderEntry],
    at_ms: i64,
) -> Result<Option<(Vec<FolderEntry>, usize)>> {
    let Some(last) = entries.iter().rposition(|e| e.opened_at <= at_ms) else {
        return Ok(None);
    };
    // The base: the last full folder whose full pass completed at or before
    // the point (its manifest is the authority; the index only lists it).
    let mut base = 0;
    for idx in (0..=last).rev() {
        let e = &entries[idx];
        if !e.full {
            continue;
        }
        if let Some(m) = load_folder_manifest(storage, backup_id, &e.folder).await? {
            if m.complete && m.complete_at.is_some_and(|c| c <= at_ms) {
                base = idx;
                break;
            }
        }
    }
    let end = (last + 1).min(entries.len() - 1);
    let mut chain = vec![entries[base].clone()];
    // A one-shot full folder (`.full`) stops at the offsets
    // taken at its start, while the folder the continuous process was writing
    // then (hourly, or its own start folder) keeps the records after them.
    // That folder goes right after the one-shot one; the chain drops what the
    // one-shot one already covers.
    let mut shift = 0;
    if is_one_shot(&entries[base].folder) {
        if let Some(open) = entries[..base]
            .iter()
            .rposition(|e| !is_one_shot(&e.folder))
        {
            chain.push(entries[open].clone());
            shift = 1;
        }
    }
    chain.extend_from_slice(&entries[base + 1..=end]);
    let snapshot = if last == base { 0 } else { last - base + shift };
    Ok(Some((chain, snapshot)))
}

/// Load the chain for a restore to `at_ms` and merge it into one manifest.
/// Returns the manifest and the folder whose consumer-group snapshot applies.
pub async fn load_chain(
    storage: &dyn StorageBackend,
    backup_id: &str,
    at_ms: i64,
) -> Result<(BackupManifest, String)> {
    let entries = read_index(storage, backup_id).await?;
    let Some((chain, snapshot_idx)) = chain_folders(storage, backup_id, &entries, at_ms).await?
    else {
        return Err(Error::BackupNotFound(format!(
            "backup '{backup_id}' has no hourly folder opened at or before {at_ms}"
        )));
    };
    let mut merged: Option<BackupManifest> = None;
    for e in &chain {
        let Some(next) = load_folder_manifest(storage, backup_id, &e.folder).await? else {
            // An index entry whose manifest was never written (a run that
            // died before its first save) holds nothing.
            continue;
        };
        merged = Some(match merged {
            None => next,
            Some(acc) => append_folder(acc, next),
        });
    }
    let mut manifest = merged.ok_or_else(|| {
        Error::BackupNotFound(format!(
            "backup '{backup_id}': no manifest in the restore chain"
        ))
    })?;
    manifest.backup_id = backup_id.to_string();
    manifest.complete = false;
    // The folder whose consumer-group snapshot applies to the restore point.
    let snapshot_folder = chain[snapshot_idx].folder.clone();
    manifest.folder = Some(snapshot_folder.clone());
    Ok((manifest, snapshot_folder))
}

/// The highest offset `part` accounts for.
fn reach(part: &PartitionBackup) -> Option<i64> {
    let seg = part.segments.iter().map(|s| s.covered_end()).max();
    match (part.covered_through, seg) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

/// Add `next` (a later folder) to the chain `acc`: per topic incarnation and
/// partition, segments wholly within what `acc` already covers are dropped,
/// a segment across that boundary is read from the first uncovered offset
/// (`restore_from_offset`), and the rest is appended.
pub fn append_folder(mut acc: BackupManifest, next: BackupManifest) -> BackupManifest {
    for mut topic in next.topics {
        let idx = acc.topics.iter().position(|t| t.same_incarnation(&topic));
        let Some(idx) = idx else {
            acc.topics.push(topic);
            continue;
        };
        let target: &mut TopicBackup = &mut acc.topics[idx];
        if target.topic_id.is_none() {
            target.topic_id = topic.topic_id.clone();
        }
        target.first_seen = match (target.first_seen, topic.first_seen) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        target.deleted_at = target.deleted_at.or(topic.deleted_at);
        if topic.original_partition_count.is_some() {
            target.original_partition_count = topic.original_partition_count;
        }
        if topic.source_replication_factor.is_some() {
            target.source_replication_factor = topic.source_replication_factor;
        }
        if !topic.configurations.is_empty() {
            target.configurations = std::mem::take(&mut topic.configurations);
        }
        let mut by_id: BTreeMap<i32, usize> = target
            .partitions
            .iter()
            .enumerate()
            .map(|(i, p)| (p.partition_id, i))
            .collect();
        for mut part in topic.partitions {
            let Some(&pidx) = by_id.get(&part.partition_id) else {
                by_id.insert(part.partition_id, target.partitions.len());
                target.partitions.push(part);
                continue;
            };
            let have = &mut target.partitions[pidx];
            let covered = reach(have);
            if let Some(c) = covered {
                part.segments.retain(|s| s.covered_end() > c);
                for s in &mut part.segments {
                    if s.start_offset <= c {
                        s.restore_from_offset = Some(c + 1);
                    }
                }
            }
            have.segments.extend(part.segments);
            have.segments.sort_by_key(|s| s.effective_start());
            for gap in part.gaps {
                if covered.is_none_or(|c| gap.end_offset - 1 > c) {
                    have.add_gap(gap);
                }
            }
            for range in part.pruned {
                have.add_pruned(range);
            }
            have.covered_through = match (have.covered_through, part.covered_through) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            have.tail_control_records_skipped = part.tail_control_records_skipped;
            have.tail_aborted_records_dropped = part.tail_aborted_records_dropped;
        }
    }
    acc.missing_topics = next.missing_topics;
    if next.isolation_level.is_some() {
        acc.isolation_level = next.isolation_level;
    }
    acc
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::SegmentMetadata;
    use crate::storage::MemoryBackend;

    const H: i64 = 3_600_000;
    // 2026-12-01T00:00:00Z
    const T0: i64 = 1_796_083_200_000;

    fn seg(prefix: &str, start: i64, end: i64) -> SegmentMetadata {
        SegmentMetadata {
            key: format!("{prefix}/topics/t/x/partition=0/segment-{start:020}.bin.zst"),
            start_offset: start,
            end_offset: end,
            start_timestamp: start,
            end_timestamp: end,
            record_count: end - start + 1,
            uncompressed_size: 0,
            compressed_size: 0,
            sha256: String::new(),
            uploaded_at: 0,
            covered_start_offset: None,
            covered_end_offset: None,
            control_records_skipped: 0,
            aborted_records_dropped: 0,
            restore_from_offset: None,
        }
    }

    fn folder_manifest(
        folder: &str,
        complete_at: Option<i64>,
        segments: &[(i64, i64)],
    ) -> BackupManifest {
        let mut m = BackupManifest::new("b".to_string());
        m.folder = Some(folder.to_string());
        m.complete = complete_at.is_some();
        m.complete_at = complete_at;
        let t = m.get_or_create_topic("t");
        t.topic_id = Some("x".to_string());
        let p = t.get_or_create_partition(0);
        for &(s, e) in segments {
            p.add_segment(seg(&folder_prefix("b", folder), s, e));
        }
        p.covered_through = segments.iter().map(|&(_, e)| e).max();
        m
    }

    async fn put(storage: &MemoryBackend, m: &BackupManifest, full: bool, opened_at: i64) {
        let folder = m.folder.clone().unwrap();
        storage
            .put(
                &format!("{}/manifest.json", folder_prefix("b", &folder)),
                Bytes::from(serde_json::to_vec(m).unwrap()),
            )
            .await
            .unwrap();
        append_index(
            storage,
            "b",
            FolderEntry {
                folder,
                opened_at,
                full,
                complete_at: None,
            },
        )
        .await
        .unwrap();
    }

    #[test]
    fn folder_names_and_parsing() {
        assert_eq!(hourly_folder(T0 + 5 * H + 1234), "2026-12-01-05-00-00");
        assert_eq!(start_folder(T0 + 5 * H + 61_000), "2026-12-01-05-01-01");
        assert_eq!(full_folder(T0 + 5 * H + 61_000), "2026-12-01-05-01-01.full");
        assert_eq!(
            folder_hour("2026-12-01-05-01-01.full"),
            "2026-12-01-05-00-00"
        );
        assert_eq!(folder_hour("2026-12-01-05-01-01"), "2026-12-01-05-00-00");
        assert_eq!(folder_hour("2026-12-01-05-00-00"), "2026-12-01-05-00-00");
        let one_shot = parse_folder("2026-12-01-05-01-01.full").unwrap();
        assert!(one_shot.full && is_one_shot(&one_shot.folder));
        assert_eq!(one_shot.opened_at, T0 + 5 * H + 61_000);
        let start = parse_folder("2026-12-01-05-30-00").unwrap();
        assert!(start.full && !is_one_shot(&start.folder));
        assert_eq!(start.opened_at, T0 + 5 * H + 30 * 60_000);
        let hourly = parse_folder("2026-12-01-05-00-00").unwrap();
        assert!(!hourly.full);
        assert_eq!(hourly.opened_at, T0 + 5 * H);
        assert!(parse_folder("redpanda").is_none());
        assert!(parse_folder("redpanda/2026-12-01-05-00-00").is_none());
        assert!(parse_folder("2026-12-01-05-01-01.fullx").is_none());
        assert!(parse_folder("topics/t").is_none());
    }

    #[tokio::test]
    async fn chain_starts_at_the_last_full_completed_by_the_point() {
        let storage = MemoryBackend::new();
        // 00:10 continuous start (full pass done 00:15), 01 hourly, 01:20 continuous
        // start after a restart (full pass done 01:50), 02:30 one-shot (never done),
        // 03 hourly, 04 hourly.
        let m = 60_000;
        put(
            &storage,
            &folder_manifest("2026-12-01-00-10-00", Some(T0 + 15 * m), &[(0, 99)]),
            true,
            T0 + 10 * m,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-01-00-00", None, &[(100, 149)]),
            false,
            T0 + H,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-01-20-00", Some(T0 + H + 50 * m), &[(0, 159)]),
            true,
            T0 + H + 20 * m,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-02-30-00.full", None, &[(0, 179)]),
            true,
            T0 + 2 * H + 30 * m,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-03-00-00", None, &[(180, 199)]),
            false,
            T0 + 3 * H,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-04-00-00", None, &[(200, 219)]),
            false,
            T0 + 4 * H,
        )
        .await;
        let entries = read_index(&storage, "b").await.unwrap();
        assert_eq!(entries.len(), 6);

        // At 01:40: the 01:20 full pass is not done yet -> base = the 00:10 folder.
        let (chain, snap) = chain_folders(&storage, "b", &entries, T0 + H + 40 * m)
            .await
            .unwrap()
            .unwrap();
        let names: Vec<_> = chain.iter().map(|e| e.folder.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "2026-12-01-00-10-00",
                "2026-12-01-01-00-00",
                "2026-12-01-01-20-00",
                "2026-12-01-02-30-00.full"
            ]
        );
        assert_eq!(chain[snap].folder, "2026-12-01-01-20-00");

        // At 03:45: the 01:20 pass is done, the 02:30 one-shot never -> base = 01:20.
        let (chain, _) = chain_folders(&storage, "b", &entries, T0 + 3 * H + 45 * m)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chain.first().unwrap().folder, "2026-12-01-01-20-00");
        assert_eq!(chain.last().unwrap().folder, "2026-12-01-04-00-00");

        // At 00:12: no full pass done yet -> chain from the first folder.
        let (chain, _) = chain_folders(&storage, "b", &entries, T0 + 12 * m)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chain.first().unwrap().folder, "2026-12-01-00-10-00");

        // Before any folder: nothing.
        assert!(chain_folders(&storage, "b", &entries, T0 - 1)
            .await
            .unwrap()
            .is_none());

        // The merged chain from 01:20 covers 0..=219 once and in order.
        let (merged, _) = load_chain(&storage, "b", T0 + 4 * H + 1).await.unwrap();
        let p = &merged.topics[0].partitions[0];
        let ranges: Vec<_> = p
            .segments
            .iter()
            .map(|s| (s.start_offset, s.end_offset, s.restore_from_offset))
            .collect();
        assert_eq!(
            ranges,
            vec![
                (0, 159, None),
                (0, 179, Some(160)),
                (180, 199, None),
                (200, 219, None)
            ]
        );
        assert_eq!(p.covered_through, Some(219));
    }

    #[tokio::test]
    async fn set_complete_marks_the_index_entry() {
        let storage = MemoryBackend::new();
        put(
            &storage,
            &folder_manifest("2026-12-01-00-10-00", None, &[(0, 9)]),
            true,
            T0 + 600_000,
        )
        .await;
        set_complete(&storage, "b", "2026-12-01-00-10-00", T0 + 900_000)
            .await
            .unwrap();
        let entries = read_index(&storage, "b").await.unwrap();
        assert_eq!(entries[0].complete_at, Some(T0 + 900_000));
        assert!(entries[0].full);
    }

    /// The continuous
    /// start folder opened at 15:10 takes every record of that hour; a one-shot
    /// full at 15:18 stops at the offsets of 15:18. A chain from the one-shot
    /// takes the continuous folder right after it, so 15:18..16:00 is not lost.
    #[tokio::test]
    async fn one_shot_full_takes_the_continuous_folder_open_at_its_start() {
        let storage = MemoryBackend::new();
        let m = 60_000;
        let t15 = T0 + 15 * H;
        put(
            &storage,
            &folder_manifest("2026-12-01-15-10-00", Some(t15 + 11 * m), &[(0, 179)]),
            true,
            t15 + 10 * m,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-15-18-00.full", Some(t15 + 19 * m), &[(0, 150)]),
            true,
            t15 + 18 * m,
        )
        .await;
        put(
            &storage,
            &folder_manifest("2026-12-01-16-00-00", None, &[(180, 199)]),
            false,
            t15 + H,
        )
        .await;
        let entries = read_index(&storage, "b").await.unwrap();

        let at = t15 + H + 30 * m;
        let (chain, snap) = chain_folders(&storage, "b", &entries, at)
            .await
            .unwrap()
            .unwrap();
        let names: Vec<_> = chain.iter().map(|e| e.folder.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "2026-12-01-15-18-00.full",
                "2026-12-01-15-10-00",
                "2026-12-01-16-00-00"
            ]
        );
        assert_eq!(chain[snap].folder, "2026-12-01-16-00-00");

        let (merged, _) = load_chain(&storage, "b", at).await.unwrap();
        let p = &merged.topics[0].partitions[0];
        let ranges: Vec<_> = p
            .segments
            .iter()
            .map(|s| (s.start_offset, s.end_offset, s.restore_from_offset))
            .collect();
        assert_eq!(
            ranges,
            vec![(0, 150, None), (0, 179, Some(151)), (180, 199, None)]
        );
        assert_eq!(p.covered_through, Some(199));
    }

    #[test]
    fn a_folder_wholly_covered_by_the_chain_adds_nothing() {
        let acc = folder_manifest("2026-12-01-00-10-00", Some(T0), &[(0, 99)]);
        let next = folder_manifest("2026-12-01-01-00-00", None, &[(10, 50), (60, 99)]);
        let merged = append_folder(acc, next);
        assert_eq!(merged.topics[0].partitions[0].segments.len(), 1);
    }
}
