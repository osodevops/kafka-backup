use anyhow::Result;
use kafka_backup_core::BackupManifest;
use tracing::info;

use super::storage_path::resolve_target;
use super::text_box::TextBox;

/// Describe command output format
pub enum OutputFormat {
    Text,
    Json,
    Yaml,
}

impl OutputFormat {
    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "json" => Self::Json,
            "yaml" => Self::Yaml,
            _ => Self::Text,
        }
    }
}

pub async fn run(
    config: Option<&str>,
    path: Option<&str>,
    backup_id: Option<&str>,
    format: &str,
) -> Result<()> {
    let (storage, backup_id) = resolve_target(config, path, backup_id).await?;
    let output_format = OutputFormat::from_str(format);

    info!("Loading backup manifest: {}", backup_id);
    let manifest_key = format!("{}/manifest.json", backup_id);
    let data = storage.get(&manifest_key).await?;
    let manifest: BackupManifest = serde_json::from_slice(&data)?;

    match output_format {
        OutputFormat::Json => {
            println!("{}", serde_json::to_string_pretty(&manifest)?);
        }
        OutputFormat::Yaml => {
            println!("{}", serde_yaml::to_string(&manifest)?);
        }
        OutputFormat::Text => {
            print_manifest_text(&manifest);
        }
    }

    Ok(())
}

fn print_manifest_text(manifest: &BackupManifest) {
    let mut report = TextBox::new("BACKUP MANIFEST");
    report.rule();
    report.text(format!("Backup ID:      {}", manifest.backup_id));

    let created_str = chrono::DateTime::from_timestamp_millis(manifest.created_at)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "Unknown".to_string());
    report.text(format!("Created:        {}", created_str));

    if let Some(cluster_id) = &manifest.source_cluster_id {
        report.text(format!("Source Cluster: {}", cluster_id));
    }
    if !manifest.source_brokers.is_empty() {
        report.text(format!(
            "Source Brokers: {}",
            manifest.source_brokers.join(", ")
        ));
    }
    report.text(format!("Compression:    {}", manifest.compression));
    report.text(format!(
        "Isolation:      {}",
        match manifest.isolation_level {
            Some(level) => level.to_string(),
            // Manifests written before 0.25 always read uncommitted.
            None => "read_uncommitted (written before 0.25)".to_string(),
        }
    ));
    report.section("SUMMARY");
    report.text(format!("Total Topics:   {}", manifest.topics.len()));

    let total_partitions: usize = manifest.topics.iter().map(|t| t.partitions.len()).sum();
    report.text(format!("Total Partitions: {}", total_partitions));

    report.text(format!("Total Segments: {}", manifest.total_segments()));
    report.text(format!("Total Records:  {}", manifest.total_records()));
    let total_gaps = manifest.total_gaps();
    if total_gaps > 0 {
        let offsets_missing: i64 = manifest.gaps().map(|(_, _, g)| g.offset_span()).sum();
        report.text(format!(
            "Data Gaps:      {} ({} source offsets not captured)",
            total_gaps, offsets_missing
        ));
    }
    let markers = manifest.total_control_records_skipped();
    let aborted = manifest.total_aborted_records_dropped();
    if markers > 0 || aborted > 0 {
        report.text(format!(
            "Not Archived:   {markers} transaction markers, {aborted} aborted records"
        ));
    }
    let total_pruned = manifest.total_pruned();
    if total_pruned > 0 {
        let pruned_bytes: u64 = manifest.pruned().map(|(_, _, r)| r.bytes).sum();
        report.text(format!(
            "Pruned Ranges:  {} ({} bytes deleted by retention)",
            total_pruned, pruned_bytes
        ));
    }
    if !manifest.missing_topics.is_empty() {
        report.text(format!(
            "Missing Topics: {} (configured but absent at last run: {})",
            manifest.missing_topics.len(),
            manifest.missing_topics.join(", ")
        ));
    }

    // Calculate total size
    let total_compressed: u64 = manifest
        .topics
        .iter()
        .flat_map(|t| &t.partitions)
        .flat_map(|p| &p.segments)
        .map(|s| s.compressed_size)
        .sum();
    let total_uncompressed: u64 = manifest
        .topics
        .iter()
        .flat_map(|t| &t.partitions)
        .flat_map(|p| &p.segments)
        .map(|s| s.uncompressed_size)
        .sum();

    report.text(format!(
        "Compressed Size: {}",
        format_bytes(total_compressed)
    ));
    report.text(format!(
        "Uncompressed Size: {}",
        format_bytes(total_uncompressed)
    ));

    // Calculate compression ratio
    if total_uncompressed > 0 {
        let ratio = (total_compressed as f64 / total_uncompressed as f64) * 100.0;
        report.text(format!("Compression Ratio: {:.1}%", ratio));
    }

    // Time range
    let min_ts: Option<i64> = manifest
        .topics
        .iter()
        .flat_map(|t| &t.partitions)
        .flat_map(|p| &p.segments)
        .map(|s| s.start_timestamp)
        .min();
    let max_ts: Option<i64> = manifest
        .topics
        .iter()
        .flat_map(|t| &t.partitions)
        .flat_map(|p| &p.segments)
        .map(|s| s.end_timestamp)
        .max();

    if let (Some(min), Some(max)) = (min_ts, max_ts) {
        let min_str = chrono::DateTime::from_timestamp_millis(min)
            .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
            .unwrap_or_else(|| "Unknown".to_string());
        let max_str = chrono::DateTime::from_timestamp_millis(max)
            .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
            .unwrap_or_else(|| "Unknown".to_string());
        report.section("TIME RANGE");
        report.text(format!("Earliest: {}", min_str));
        report.text(format!("Latest:   {}", max_str));
    }

    report.section("TOPICS");

    for topic in &manifest.topics {
        let topic_records: i64 = topic
            .partitions
            .iter()
            .flat_map(|p| &p.segments)
            .map(|s| s.record_count)
            .sum();
        let topic_segments: usize = topic.partitions.iter().map(|p| p.segments.len()).sum();

        report.text("");
        report.text(format!("Topic: {}", topic.name));
        report.text(format!("  Partitions: {}", topic.partitions.len()));
        report.text(format!("  Segments:   {}", topic_segments));
        report.text(format!("  Records:    {}", topic_records));

        // Per-partition details
        for partition in &topic.partitions {
            let p_records: i64 = partition.segments.iter().map(|s| s.record_count).sum();
            let offset_range = partition
                .segments
                .iter()
                .map(|s| (s.start_offset, s.end_offset))
                .fold((i64::MAX, i64::MIN), |(min, max), (s, e)| {
                    (min.min(s), max.max(e))
                });

            if p_records > 0 {
                report.text(format!(
                    "    P{}: {} records, offsets {}-{} ({} segments)",
                    partition.partition_id,
                    p_records,
                    offset_range.0,
                    offset_range.1,
                    partition.segments.len()
                ));
            }
            if let (Some(end), Some(hw)) = (
                partition.snapshot_end_offset,
                partition.high_watermark_at_capture,
            ) {
                if hw > end {
                    report.text(format!(
                        "    P{}: snapshot ended at the last stable offset {} ({} offsets in open transactions below the high watermark {})",
                        partition.partition_id,
                        end,
                        hw - end,
                        hw
                    ));
                }
            }
            for gap in &partition.gaps {
                report.text(format!(
                    "    P{}: DATA GAP offsets {}..{} ({} offsets not captured: {})",
                    partition.partition_id,
                    gap.start_offset,
                    gap.end_offset,
                    gap.offset_span(),
                    gap.reason
                ));
            }
            for range in &partition.pruned {
                report.text(format!(
                    "    P{}: PRUNED offsets {}..{} ({} segments, {} bytes: {})",
                    partition.partition_id,
                    range.start_offset,
                    range.end_offset,
                    range.segments,
                    range.bytes,
                    range.reason
                ));
            }
        }
    }

    report.print();
}

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;
    const TB: u64 = GB * 1024;

    if bytes >= TB {
        format!("{:.2} TB", bytes as f64 / TB as f64)
    } else if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}
