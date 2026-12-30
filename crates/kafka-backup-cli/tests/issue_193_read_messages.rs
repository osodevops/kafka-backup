//! Issue #193 — `kafka-backup read` prints the messages in a backup, or in
//! segment files, without a Kafka cluster.

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use bytes::Bytes;
use kafka_backup_core::config::CompressionType;
use kafka_backup_core::metrics::PerformanceMetrics;
use kafka_backup_core::segment::format::BinaryRecord;
use kafka_backup_core::segment::{SegmentWriter, SegmentWriterConfig};
use kafka_backup_core::storage::{create_backend, StorageBackendConfig};
use kafka_backup_core::BackupManifest;
use serde_json::{json, Value};

const ID: &str = "daily";
const T0: i64 = 1_700_000_000_000;

fn text(s: &str) -> Option<Bytes> {
    Some(Bytes::copy_from_slice(s.as_bytes()))
}

fn record(offset: i64, key: Option<Bytes>, value: Option<Bytes>) -> BinaryRecord {
    BinaryRecord {
        timestamp: T0 + offset * 1_000,
        offset,
        key,
        value,
        headers: vec![],
    }
}

/// `orders`: partition 0 has offsets 0-9 in two zstd segments, partition 1
/// offsets 100-101 in an lz4 one. `events`: binary data, nulls and headers.
async fn backup(root: &Path) {
    let storage = create_backend(&StorageBackendConfig::Filesystem {
        path: root.to_path_buf(),
    })
    .unwrap();
    let mut manifest = BackupManifest::new(ID.to_string());
    let orders = |range: std::ops::Range<i64>| -> Vec<BinaryRecord> {
        range
            .map(|i| record(i, text(&format!("user-{i}")), text(&format!("order {i}"))))
            .collect()
    };
    let mut binary = record(1, Some(Bytes::from_static(&[0xff, 0x00])), None);
    binary.headers = vec![
        ("trace".into(), None),
        ("trace".into(), text("abc")),
        (
            "x-original-offset".into(),
            Some(Bytes::copy_from_slice(&1i64.to_le_bytes())),
        ),
        (
            "x-source-partition".into(),
            Some(Bytes::copy_from_slice(&3i32.to_le_bytes())),
        ),
    ];
    for (topic, partition, name, codec, records) in [
        (
            "orders",
            0,
            "segment-5.bin.zst",
            CompressionType::Zstd,
            orders(5..10),
        ),
        (
            "orders",
            0,
            "segment-0.bin.zst",
            CompressionType::Zstd,
            orders(0..5),
        ),
        (
            "orders",
            1,
            "segment-100.bin.lz4",
            CompressionType::Lz4,
            orders(100..102),
        ),
        (
            "events",
            0,
            "segment-0.bin",
            CompressionType::None,
            vec![
                record(0, None, text("")),
                binary,
                record(2, text("esc"), text("a\u{1b}[31mred\nb")),
            ],
        ),
    ] {
        let mut writer = SegmentWriter::new(
            SegmentWriterConfig {
                compression: codec,
                ..Default::default()
            },
            storage.clone(),
            Arc::new(PerformanceMetrics::new()),
        );
        for r in records {
            writer.add_record(r).unwrap();
        }
        let key = format!("{ID}/topics/{topic}/partition={partition}/{name}");
        let segment = writer.flush(&key).await.unwrap().unwrap();
        manifest
            .get_or_create_topic(topic)
            .get_or_create_partition(partition)
            .add_segment(segment);
    }
    let manifest = serde_json::to_vec(&manifest).unwrap();
    storage
        .put(&format!("{ID}/manifest.json"), manifest.into())
        .await
        .unwrap();
}

fn read(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_kafka-backup"))
        .arg("read")
        .args(args)
        .env_remove("BACKUP_ID")
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn read_json(root: &Path, args: &[&str]) -> Vec<Value> {
    let path = ["--path", root.to_str().unwrap(), "--backup-id", ID];
    let out = read(&[&path[..], &["--format", "json"], args].concat());
    stdout(&out)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn offsets(root: &Path, args: &[&str]) -> Vec<i64> {
    read_json(root, args)
        .iter()
        .map(|r| r["offset"].as_i64().unwrap())
        .collect()
}

#[tokio::test]
async fn messages_are_selected_by_position_time_and_content() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    backup(root).await;
    let all: Vec<i64> = (0..10).collect();
    let p0 = ["--topic", "orders", "--partition", "0"];
    let with = |args: &[&'static str]| [&p0[..], args].concat();

    // In offset order, although the manifest lists the later segment first.
    assert_eq!(offsets(root, &p0), all);
    assert_eq!(offsets(root, &["--topic", "orders"]).len(), 12);
    assert_eq!(read_json(root, &[]).len(), 15);
    assert_eq!(offsets(root, &with(&["--offset", "7"])), [7]);
    assert_eq!(
        offsets(root, &with(&["--offset", "7", "--offset", "2"])),
        [2, 7]
    );
    assert_eq!(
        offsets(root, &with(&["--from-offset", "4", "--to-offset", "6"])),
        [4, 5, 6]
    );
    // Epoch milliseconds and RFC 3339; both ends inclusive.
    assert_eq!(
        offsets(
            root,
            &with(&["--from", "1700000003000", "--to", "2023-11-14T22:13:25Z"])
        ),
        [3, 4, 5]
    );
    // --key is exact, the others look inside.
    assert_eq!(offsets(root, &["--key", "user-1"]), [1]);
    assert_eq!(
        offsets(root, &["--topic", "orders", "--key-contains", "user-1"]),
        [1, 100, 101]
    );
    assert_eq!(offsets(root, &["--value-contains", "der 10"]), [100, 101]);
    assert_eq!(offsets(root, &with(&["--limit", "3"])), [0, 1, 2]);
    assert_eq!(
        offsets(root, &with(&["--from-offset", "5", "--key-contains", "9"])),
        [9]
    );
}

#[tokio::test]
async fn json_keeps_nulls_binary_data_and_repeated_headers() {
    let dir = tempfile::tempdir().unwrap();
    backup(dir.path()).await;
    let records = read_json(dir.path(), &["--topic", "events"]);
    assert_eq!(
        records[0],
        json!({"topic": "events", "partition": 0, "offset": 0, "timestamp": T0,
               "key": null, "value": "", "headers": []})
    );
    assert_eq!(
        records[1],
        json!({"topic": "events", "partition": 0, "offset": 1, "timestamp": T0 + 1_000,
        "key_hex": "ff00", "value": null, "headers": [
            {"key": "trace", "value": null},
            {"key": "trace", "value": "abc"},
            // kafka-backup's own headers are numbers (issue #286).
            {"key": "x-original-offset", "value": 1},
            {"key": "x-source-partition", "value": 3},
        ]})
    );
    assert_eq!(records[2]["value"], "a\u{1b}[31mred\nb");
}

#[tokio::test]
async fn text_output_is_readable_and_cannot_control_the_terminal() {
    let dir = tempfile::tempdir().unwrap();
    backup(dir.path()).await;
    let path = dir.path().to_str().unwrap();
    let out = stdout(&read(&[
        "--path",
        path,
        "--backup-id",
        ID,
        "--topic",
        "events",
    ]));
    for expected in [
        "topic:     events\npartition: 0\noffset:    1\ntimestamp: 2023-11-14T22:13:21.000Z\n",
        "key:       0xff00\nvalue:     <null>\n",
        "  trace: <null>\n  trace: abc\n  x-original-offset: 1\n  x-source-partition: 3\n",
        "value:     a\\u{1b}[31mred\nb\n",
    ] {
        assert!(out.contains(expected), "{expected:?} not in:\n{out}");
    }
    assert!(!out.contains('\u{1b}'));
}

/// The request in the issue: segment files on disk, without the backup.
#[tokio::test]
async fn segment_files_can_be_read_directly() {
    let dir = tempfile::tempdir().unwrap();
    backup(dir.path()).await;
    let file = |p: &str| {
        let path = dir.path().join(ID).join("topics").join(p);
        path.to_str().unwrap().to_string()
    };
    let zstd = file("orders/partition=0/segment-0.bin.zst");
    let lz4 = file("orders/partition=1/segment-100.bin.lz4");
    let out = stdout(&read(&[&zstd, &lz4, "--format", "json"]));
    let records: Vec<Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(records.len(), 7);
    assert_eq!(records[6]["value"], "order 101");
    assert_eq!(records[6]["file"], lz4.as_str());
    assert!(records[6].get("topic").is_none());
    // A BACKUP_ID in the environment does not get in the way.
    let out = Command::new(env!("CARGO_BIN_EXE_kafka-backup"))
        .args(["read", &zstd, "--value-contains", "order 3"])
        .env("BACKUP_ID", "other")
        .output()
        .unwrap();
    assert!(stdout(&out).contains("offset:    3\n"));

    let other = dir.path().join("notes.txt");
    std::fs::write(&other, "not a segment").unwrap();
    let out = read(&[other.to_str().unwrap()]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        err.contains("notes.txt") && err.contains("segment"),
        "{err}"
    );
}

#[tokio::test]
async fn mistakes_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    backup(dir.path()).await;
    let path = dir.path().to_str().unwrap();
    let target = ["--path", path, "--backup-id", ID];
    let failed = |args: &[&str]| {
        let out = read(args);
        assert!(!out.status.success(), "{args:?}");
        assert!(out.stdout.is_empty());
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    // A misspelt topic or partition is not "no messages".
    let err = failed(&[&target[..], &["--topic", "order"]].concat());
    assert!(err.contains("order") && err.contains("orders"), "{err}");
    let err = failed(&[&target[..], &["--topic", "orders", "--partition", "9"]].concat());
    assert!(err.contains('9'), "{err}");
    failed(&[&target[..], &["file.bin"]].concat());
    failed(&[&target[..], &["--format", "xml"]].concat());
    failed(&["--topic", "orders"]);

    // Nothing matches: success, and stderr says so.
    let out = read(&[&target[..], &["--key", "nobody"]].concat());
    assert_eq!(stdout(&out), "");
    assert!(String::from_utf8_lossy(&out.stderr).contains("No matching messages"));

    // A damaged segment is an error, not a shorter result.
    let segment = dir
        .path()
        .join(ID)
        .join("topics/orders/partition=0/segment-5.bin.zst");
    let mut data = std::fs::read(&segment).unwrap();
    data[40] ^= 1;
    std::fs::write(&segment, data).unwrap();
    let out = read(&[&target[..], &["--topic", "orders"]].concat());
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("segment-5.bin.zst"));
}

/// `kafka-backup read ... | head`
#[tokio::test]
async fn a_closed_pipe_ends_the_command_quietly() {
    let dir = tempfile::tempdir().unwrap();
    backup(dir.path()).await;
    let mut child = Command::new(env!("CARGO_BIN_EXE_kafka-backup"))
        .args(["read", "--path", dir.path().to_str().unwrap()])
        .args(["--backup-id", ID])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(!err.contains("panicked"), "{err}");
}
