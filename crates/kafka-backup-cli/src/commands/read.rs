//! `read`: print the messages in a backup, or in segment files (issue #193).

use std::io::{self, Write};
use std::path::Path;

use anyhow::{bail, Context, Result};
use clap::{Args, ValueEnum};
use kafka_backup_core::manifest::{BackupRecord, RecordHeader, SegmentMetadata};
use kafka_backup_core::offset_headers;
use kafka_backup_core::segment::SegmentStream;
use kafka_backup_core::BackupManifest;
use serde::Serialize;

use super::prune::parse_rfc3339_or_epoch_ms;
use super::storage_path::resolve_target;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Format {
    /// One block of lines per message; data that is not UTF-8 as 0x...
    Text,
    /// One JSON object per line; data that is not UTF-8 in key_hex / value_hex
    Json,
}

/// Which messages to print. All conditions must hold.
#[derive(Args, Debug)]
pub struct Selection {
    /// Only this topic
    #[arg(short, long)]
    pub topic: Option<String>,

    /// Only this partition
    #[arg(long)]
    pub partition: Option<i32>,

    /// Only this source offset (can be repeated)
    #[arg(short, long)]
    pub offset: Vec<i64>,

    /// Only source offsets from this one on
    #[arg(long)]
    pub from_offset: Option<i64>,

    /// Only source offsets up to and including this one
    #[arg(long)]
    pub to_offset: Option<i64>,

    /// Only messages from this time on (RFC 3339 or epoch ms)
    #[arg(long, value_parser = parse_time)]
    pub from: Option<i64>,

    /// Only messages up to and including this time (RFC 3339 or epoch ms)
    #[arg(long, value_parser = parse_time)]
    pub to: Option<i64>,

    /// Only messages with exactly this key
    #[arg(short, long)]
    pub key: Option<String>,

    /// Only messages whose key contains this text
    #[arg(long)]
    pub key_contains: Option<String>,

    /// Only messages whose value contains this text
    #[arg(long)]
    pub value_contains: Option<String>,

    /// Stop after this many messages
    #[arg(short = 'n', long)]
    pub limit: Option<u64>,
}

fn parse_time(raw: &str) -> Result<i64, String> {
    parse_rfc3339_or_epoch_ms(raw).map_err(|e| e.to_string())
}

fn contains(data: &Option<Vec<u8>>, text: &str) -> bool {
    data.as_ref().is_some_and(|data| {
        text.is_empty()
            || data
                .windows(text.len())
                .any(|window| window == text.as_bytes())
    })
}

impl Selection {
    /// Whether the segment can hold a matching message.
    fn may_match(&self, segment: &SegmentMetadata) -> bool {
        let (start, end) = (segment.start_offset, segment.end_offset);
        (self.offset.is_empty() || self.offset.iter().any(|o| (start..=end).contains(o)))
            && self.from_offset.is_none_or(|from| end >= from)
            && self.to_offset.is_none_or(|to| start <= to)
            && segment.overlaps_time_window(self.from, self.to)
    }

    fn matches(&self, record: &BackupRecord) -> bool {
        (self.offset.is_empty() || self.offset.contains(&record.offset))
            && self.from_offset.is_none_or(|from| record.offset >= from)
            && self.to_offset.is_none_or(|to| record.offset <= to)
            && self.from.is_none_or(|from| record.timestamp >= from)
            && self.to.is_none_or(|to| record.timestamp <= to)
            && self
                .key
                .as_ref()
                .is_none_or(|key| record.key.as_deref() == Some(key.as_bytes()))
            && self
                .key_contains
                .as_ref()
                .is_none_or(|text| contains(&record.key, text))
            && self
                .value_contains
                .as_ref()
                .is_none_or(|text| contains(&record.value, text))
    }
}

pub async fn run(
    files: &[String],
    config: Option<&str>,
    path: Option<&str>,
    backup_id: Option<&str>,
    selection: &Selection,
    format: Format,
) -> Result<()> {
    let mut printer = Printer {
        out: io::BufWriter::new(io::stdout().lock()),
        format,
        remaining: selection.limit.unwrap_or(u64::MAX),
        printed: 0,
    };
    let result = if files.is_empty() {
        read_backup(config, path, backup_id, selection, &mut printer).await
    } else {
        read_files(files, selection, &mut printer).await
    };
    // Messages found before an error are still printed.
    let flushed = printer.out.flush().map_err(anyhow::Error::from);
    match result.and(flushed) {
        // `kafka-backup read ... | head` closes the pipe: not an error.
        Err(e) if is_broken_pipe(&e) => {
            // The buffer cannot be written any more; do not try on drop.
            let _ = printer.out.into_parts();
            Ok(())
        }
        Err(e) => Err(e),
        Ok(()) => {
            if printer.printed == 0 {
                eprintln!("No matching messages");
            }
            Ok(())
        }
    }
}

fn is_broken_pipe(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == io::ErrorKind::BrokenPipe)
}

async fn read_backup(
    config: Option<&str>,
    path: Option<&str>,
    backup_id: Option<&str>,
    selection: &Selection,
    printer: &mut Printer<'_>,
) -> Result<()> {
    let (storage, backup_id) = resolve_target(config, path, backup_id).await?;
    let manifest_key = format!("{backup_id}/manifest.json");
    let data = storage
        .get(&manifest_key)
        .await
        .with_context(|| format!("loading {manifest_key}"))?;
    let manifest: BackupManifest =
        serde_json::from_slice(&data).with_context(|| format!("parsing {manifest_key}"))?;

    let mut partitions = Vec::new();
    for topic in &manifest.topics {
        if selection.topic.as_ref().is_some_and(|t| *t != topic.name) {
            continue;
        }
        for partition in &topic.partitions {
            if selection
                .partition
                .is_none_or(|p| p == partition.partition_id)
            {
                partitions.push((topic.name.as_str(), partition));
            }
        }
    }
    if partitions.is_empty() && !manifest.topics.is_empty() {
        let topics: Vec<_> = manifest.topics.iter().map(|t| t.name.as_str()).collect();
        bail!(
            "backup {backup_id} has no {}{}; its topics are: {}",
            match &selection.topic {
                Some(topic) => format!("topic '{topic}'"),
                None => "topic".to_string(),
            },
            match selection.partition {
                Some(partition) => format!(" with partition {partition}"),
                None => String::new(),
            },
            topics.join(", ")
        );
    }

    for (topic, partition) in partitions {
        let mut segments: Vec<_> = partition.segments.iter().collect();
        segments.sort_by_key(|s| s.start_offset);
        // A manifest written before 0.25 can list overlapping segments: print
        // each message once, as a restore writes it once.
        let mut last_offset = None;
        for segment in segments {
            let covered = last_offset;
            last_offset = last_offset.max(Some(segment.end_offset));
            if !selection.may_match(segment) {
                continue;
            }
            let mut stream = SegmentStream::open(storage.as_ref(), segment)
                .await
                .with_context(|| format!("reading {}", segment.key))?;
            let origin = Origin {
                file: None,
                topic: Some(topic),
                partition: Some(partition.partition_id),
            };
            let matches =
                |r: &BackupRecord| covered.is_none_or(|c| r.offset > c) && selection.matches(r);
            if !printer.print(&mut stream, &origin, &segment.key, matches)? {
                return Ok(());
            }
        }
    }
    Ok(())
}

async fn read_files(
    files: &[String],
    selection: &Selection,
    printer: &mut Printer<'_>,
) -> Result<()> {
    for file in files {
        let data = tokio::fs::read(Path::new(file))
            .await
            .with_context(|| format!("reading {file}"))?;
        let mut stream = SegmentStream::from_bytes(file, data.into())
            .with_context(|| format!("{file} is not a readable kafka-backup segment"))?;
        let origin = Origin {
            file: Some(file),
            topic: None,
            partition: None,
        };
        if !printer.print(&mut stream, &origin, file, |r| selection.matches(r))? {
            break;
        }
    }
    Ok(())
}

/// Where a message was found.
struct Origin<'a> {
    file: Option<&'a str>,
    topic: Option<&'a str>,
    partition: Option<i32>,
}

struct Printer<'a> {
    out: io::BufWriter<io::StdoutLock<'a>>,
    format: Format,
    remaining: u64,
    printed: u64,
}

impl Printer<'_> {
    /// Print the matching messages of a segment. `false` once the limit is
    /// reached.
    fn print(
        &mut self,
        stream: &mut SegmentStream,
        origin: &Origin<'_>,
        name: &str,
        matches: impl Fn(&BackupRecord) -> bool,
    ) -> Result<bool> {
        while self.remaining > 0 {
            let Some(records) = stream
                .next_chunk()
                .with_context(|| format!("reading {name}"))?
            else {
                return Ok(true);
            };
            for record in records.iter().filter(|r| matches(r)) {
                if self.remaining == 0 {
                    return Ok(false);
                }
                match self.format {
                    Format::Text => self.text(record, origin)?,
                    Format::Json => {
                        let line = serde_json::to_string(&JsonMessage::new(record, origin))?;
                        writeln!(self.out, "{line}")?;
                    }
                }
                self.remaining -= 1;
                self.printed += 1;
            }
        }
        Ok(false)
    }

    fn text(&mut self, record: &BackupRecord, origin: &Origin<'_>) -> io::Result<()> {
        let out = &mut self.out;
        if let Some(file) = origin.file {
            writeln!(out, "file:      {file}")?;
        }
        if let Some(topic) = origin.topic {
            writeln!(out, "topic:     {topic}")?;
        }
        if let Some(partition) = origin.partition {
            writeln!(out, "partition: {partition}")?;
        }
        writeln!(out, "offset:    {}", record.offset)?;
        match chrono::DateTime::from_timestamp_millis(record.timestamp) {
            Some(t) => writeln!(
                out,
                "timestamp: {}",
                t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            )?,
            None => writeln!(out, "timestamp: {}", record.timestamp)?,
        }
        writeln!(out, "key:       {}", printable(record.key.as_deref()))?;
        writeln!(out, "value:     {}", printable(record.value.as_deref()))?;
        if !record.headers.is_empty() {
            writeln!(out, "headers:")?;
        }
        for header in &record.headers {
            let key = printable(Some(header.key.as_bytes()));
            match tracking_number(header) {
                Some(number) => writeln!(out, "  {key}: {number}")?,
                None => writeln!(out, "  {key}: {}", printable(header.value.as_deref()))?,
            }
        }
        writeln!(out)
    }
}

/// The value of a header that kafka-backup wrote as a binary number.
fn tracking_number(header: &RecordHeader) -> Option<i64> {
    let value = header.value.as_deref()?;
    match header.key.as_str() {
        offset_headers::X_ORIGINAL_OFFSET | offset_headers::X_ORIGINAL_TIMESTAMP => {
            value.try_into().ok().map(i64::from_le_bytes)
        }
        offset_headers::X_SOURCE_PARTITION => value
            .try_into()
            .ok()
            .map(|bytes| i32::from_le_bytes(bytes).into()),
        _ => None,
    }
}

/// Text as it is, except for control characters: message data must not be
/// able to send escape sequences to the terminal.
fn printable(data: Option<&[u8]>) -> String {
    let Some(data) = data else {
        return "<null>".to_string();
    };
    let Ok(text) = std::str::from_utf8(data) else {
        return format!("0x{}", hex(data));
    };
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_control() && !matches!(c, '\n' | '\t') {
            out.extend(c.escape_unicode());
        } else {
            out.push(c);
        }
    }
    out
}

fn hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Serialize)]
struct JsonMessage<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition: Option<i32>,
    offset: i64,
    timestamp: i64,
    // `Some(None)` is a null key; `None` leaves the field out.
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_hex: Option<String>,
    headers: Vec<JsonHeader<'a>>,
}

#[derive(Serialize)]
struct JsonHeader<'a> {
    key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_hex: Option<String>,
}

/// `(text, hex)`: exactly one of them is set.
fn text_or_hex(data: Option<&[u8]>) -> (Option<Option<&str>>, Option<String>) {
    match data.map(|data| std::str::from_utf8(data).map_err(|_| hex(data))) {
        None => (Some(None), None),
        Some(Ok(text)) => (Some(Some(text)), None),
        Some(Err(hex)) => (None, Some(hex)),
    }
}

impl<'a> JsonMessage<'a> {
    fn new(record: &'a BackupRecord, origin: &Origin<'a>) -> Self {
        let (key, key_hex) = text_or_hex(record.key.as_deref());
        let (value, value_hex) = text_or_hex(record.value.as_deref());
        Self {
            file: origin.file,
            topic: origin.topic,
            partition: origin.partition,
            offset: record.offset,
            timestamp: record.timestamp,
            key,
            key_hex,
            value,
            value_hex,
            headers: record
                .headers
                .iter()
                .map(|header| {
                    let (value, value_hex) = match tracking_number(header) {
                        Some(number) => (Some(number.into()), None),
                        None => {
                            let (text, hex) = text_or_hex(header.value.as_deref());
                            (text.map(Into::into), hex)
                        }
                    };
                    JsonHeader {
                        key: &header.key,
                        value,
                        value_hex,
                    }
                })
                .collect(),
        }
    }
}
