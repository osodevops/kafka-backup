//! Issue #285 — `show-offset-mapping` printed its table with fixed column
//! widths, so a topic name longer than 16 characters pushed the rest of the
//! row out of line. `describe` prints topic names in the same kind of box.

use std::path::Path;
use std::process::Command;

/// Kafka's maximum topic name length.
const MAX_TOPIC_LEN: usize = 249;

fn write_manifest(root: &Path, backup_id: &str, topics: &[&str], end_offset: i64) {
    let partition = |p: i32| {
        serde_json::json!({"partition_id": p, "segments": [{
            "key": "k", "start_offset": 0, "end_offset": end_offset,
            "start_timestamp": 1_744_636_518_000i64, "end_timestamp": 1_796_218_891_000i64,
            "record_count": 5, "uncompressed_size": 1, "compressed_size": 1,
        }]})
    };
    let topics: Vec<_> = topics
        .iter()
        .map(|t| serde_json::json!({"name": t, "partitions": [partition(0), partition(11)]}))
        .collect();
    let dir = root.join(backup_id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::json!({
            "backup_id": backup_id, "created_at": 1, "source_cluster_id": null,
            "source_brokers": [], "compression": "zstd", "topics": topics,
        })
        .to_string(),
    )
    .unwrap();
}

fn stdout(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_kafka-backup"))
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// Character positions of the vertical borders of a box line.
fn borders(line: &str) -> Vec<usize> {
    line.chars()
        .enumerate()
        .filter(|(_, c)| "║│╪╠╣".contains(*c))
        .map(|(i, _)| i)
        .collect()
}

fn box_lines(out: &str) -> Vec<&str> {
    out.lines()
        .filter(|l| l.starts_with(['╔', '║', '╠', '╟', '╚']))
        .collect()
}

fn assert_box_is_aligned(out: &str) {
    let lines = box_lines(out);
    assert!(lines.len() > 5, "no box in:\n{out}");
    let width = lines[0].chars().count();
    for line in &lines {
        assert_eq!(
            line.chars().count(),
            width,
            "misaligned row {line:?}:\n{out}"
        );
    }
}

#[test]
fn show_offset_mapping_columns_line_up_for_every_topic_name_length() {
    let dir = tempfile::tempdir().unwrap();
    let longest = "t".repeat(MAX_TOPIC_LEN);
    let reported = "NNNNNNNNN.NNNNNN.NNN.NNNNNNNNNNNNNNN";
    for (id, topics, end) in [
        ("short", vec!["a"], 1),
        ("reported", vec![reported, "kafka_backup_poc"], 35_146_198),
        ("longest", vec![longest.as_str(), "a"], i64::MAX),
        // The backup ID and an empty table must not break the box either.
        (&*"b".repeat(150), vec!["orders"], 1),
        ("empty", vec![], 1),
    ] {
        write_manifest(dir.path(), id, &topics, end);
        let path = dir.path().to_str().unwrap();
        let out = stdout(&["show-offset-mapping", "--path", path, "--backup-id", id]);
        assert_box_is_aligned(&out);

        let table: Vec<_> = box_lines(&out)
            .into_iter()
            .filter(|l| l.contains(['│', '╪']))
            .collect();
        assert_eq!(table.len(), 2 + 2 * topics.len(), "{id}:\n{out}");
        for row in &table {
            assert_eq!(borders(row), borders(table[0]), "{id}: {row}\n{out}");
        }
        for topic in topics {
            assert!(out.contains(&format!("║ {topic}/11 ")), "{id}:\n{out}");
        }
    }
}

#[test]
fn describe_box_fits_its_longest_row() {
    let dir = tempfile::tempdir().unwrap();
    let longest = "t".repeat(MAX_TOPIC_LEN);
    write_manifest(dir.path(), "b", &["orders", &longest], i64::MAX);
    let path = dir.path().to_str().unwrap();
    let out = stdout(&["describe", "--path", path, "--backup-id", "b"]);
    assert_box_is_aligned(&out);
    assert!(out.contains(&format!("Topic: {longest}")), "{out}");
    assert!(
        out.contains("P11: 5 records, offsets 0-9223372036854775807 (1 segments)"),
        "{out}"
    );
}
