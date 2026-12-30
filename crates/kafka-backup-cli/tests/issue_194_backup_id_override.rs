//! Issue #194 — the backup ID can be given with `--backup-id`, which wins
//! over the configuration file, or with the `BACKUP_ID` environment
//! variable, which is used when neither the flag nor the file has one.

use std::path::Path;
use std::process::{Command, Output};

fn write_backup(root: &Path, backup_id: &str, topic: &str) {
    let dir = root.join("store").join(backup_id);
    std::fs::create_dir_all(&dir).unwrap();
    let manifest = serde_json::json!({
        "backup_id": backup_id, "created_at": 1, "source_cluster_id": null,
        "source_brokers": [], "compression": "zstd",
        "topics": [{"name": topic, "original_partition_count": 1, "partitions": [
            {"partition_id": 0, "segments": [{
                "key": "k", "start_offset": 0, "end_offset": 4, "start_timestamp": 1,
                "end_timestamp": 2, "record_count": 5, "uncompressed_size": 1,
                "compressed_size": 1,
            }]}
        ]}],
    });
    std::fs::write(dir.join("manifest.json"), manifest.to_string()).unwrap();
}

/// `id_line` is the `backup_id` line of the file, or empty.
fn write_config(root: &Path, mode: &str, id_line: &str) -> String {
    let cluster = if mode == "backup" { "source" } else { "target" };
    let path = root.join(format!("{mode}.yaml"));
    // A document marker and a comment first: the file need not start with a key.
    let yaml = format!(
        "---\n# config\nmode: {mode}\n{id_line}\n{cluster}:\n  bootstrap_servers: \
         [\"127.0.0.1:1\"]\n  topics: {{ include: [\"*\"] }}\nstorage:\n  backend: filesystem\n  \
         path: {}\n",
        root.join("store").display()
    );
    std::fs::write(&path, yaml).unwrap();
    path.to_str().unwrap().to_string()
}

fn run(args: &[&str], env: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_kafka-backup"));
    command
        .args(args)
        .env_remove("BACKUP_ID")
        .env("RUST_LOG", "info");
    if let Some(id) = env {
        command.env("BACKUP_ID", id);
    }
    command.output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The `backup_id` of the described manifest.
fn described(args: &[&str], env: Option<&str>) -> String {
    let out = run(&[&["describe", "--format", "json"], args].concat(), env);
    assert!(
        out.status.success(),
        "{args:?} {env:?} {:?}: {}",
        out.status,
        text(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    value["backup_id"].as_str().unwrap().to_string()
}

/// strimzi-backup-operator sets `BACKUP_ID` to the job name in every pod. An
/// incremental backup names its backup set in the configuration, and must
/// not start a new one because of the variable.
#[test]
fn flag_wins_over_the_file_and_the_file_over_env() {
    let dir = tempfile::tempdir().unwrap();
    for id in ["from-file", "from-env", "from-flag"] {
        write_backup(dir.path(), id, "orders");
    }
    let config = write_config(dir.path(), "backup", "backup_id: from-file");
    let c = ["--config", config.as_str()];
    let flag = ["--config", config.as_str(), "--backup-id", "from-flag"];

    assert_eq!(described(&c, None), "from-file");
    assert_eq!(described(&c, Some("from-env")), "from-file");
    assert_eq!(described(&flag, None), "from-flag");
    assert_eq!(described(&flag, Some("from-env")), "from-flag");
    // With --path, the variable stands in for the flag.
    let store = dir.path().join("store");
    let path = ["--path", store.to_str().unwrap()];
    assert_eq!(described(&path, Some("from-env")), "from-env");
}

#[test]
fn the_file_needs_no_backup_id_when_one_is_given() {
    let dir = tempfile::tempdir().unwrap();
    // A value YAML would read as a number must stay a string.
    for id in ["given", "20261230"] {
        write_backup(dir.path(), id, "orders");
    }
    let config = write_config(dir.path(), "backup", "");
    let c = ["--config", config.as_str()];
    assert_eq!(described(&c, Some("given")), "given");
    assert_eq!(described(&c, Some("20261230")), "20261230");

    let out = run(&["describe", "--config", &config], None);
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(
        err.contains("backup_id") && err.contains("--backup-id"),
        "{err}"
    );
}

#[test]
fn an_empty_flag_is_rejected_and_an_empty_variable_ignored() {
    let dir = tempfile::tempdir().unwrap();
    write_backup(dir.path(), "from-file", "orders");
    let config = write_config(dir.path(), "backup", "backup_id: from-file");
    let c = ["--config", config.as_str()];
    assert_eq!(described(&c, Some("")), "from-file");
    let out = run(
        &["describe", "--config", &config, "--backup-id", ""],
        Some("from-env"),
    );
    assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));

    let config = write_config(dir.path(), "restore", "");
    let out = run(&["describe", "--config", &config], Some(""));
    assert!(text(&out.stderr).contains("--backup-id"));
    let store = dir.path().join("store");
    let out = run(&["describe", "--path", store.to_str().unwrap()], Some(""));
    assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));
}

/// The commands that connect to Kafka log which backup they work on before
/// they fail to connect; the ID must have been applied by then.
#[test]
fn backup_and_restore_commands_use_the_given_backup_id() {
    let dir = tempfile::tempdir().unwrap();
    write_backup(dir.path(), "given", "orders");
    for (command, mode) in [
        ("backup", "backup"),
        ("snapshot-groups", "backup"),
        ("restore", "restore"),
        ("three-phase-restore", "restore"),
        ("validate-restore", "restore"),
    ] {
        for (id_line, flag, env) in [
            ("backup_id: from-file", &["--backup-id", "given"][..], None),
            ("", &["--backup-id", "given"], None),
            ("", &[], Some("given")),
        ] {
            let config = write_config(dir.path(), mode, id_line);
            let args = [&[command, "--config", &config], flag].concat();
            let log = log_until(&args, env, "Using backup_id 'given'", dir.path());
            assert!(
                log.contains("Using backup_id 'given'"),
                "{args:?} {env:?}: {log}"
            );
        }
    }
}

/// Run a command until it logs `wanted`, exits, or ten seconds have passed,
/// and return its log.
fn log_until(args: &[&str], env: Option<&str>, wanted: &str, dir: &Path) -> String {
    let path = dir.join("log");
    let mut command = Command::new(env!("CARGO_BIN_EXE_kafka-backup"));
    command
        .args(args)
        .env_remove("BACKUP_ID")
        .env("RUST_LOG", "info")
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(&path).unwrap());
    if let Some(id) = env {
        command.env("BACKUP_ID", id);
    }
    let mut child = command.spawn().unwrap();
    for _ in 0..1_000 {
        let exited = child.try_wait().unwrap().is_some();
        if exited || std::fs::read_to_string(&path).unwrap().contains(wanted) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let _ = child.kill();
    let _ = child.wait();
    std::fs::read_to_string(&path).unwrap()
}
