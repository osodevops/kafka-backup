//! Reads the records of a segment in chunks of bounded size.
//!
//! A segment is up to 128 MB of record data by default, and every record
//! takes well over 100 bytes on top of its content once it is a
//! [`BackupRecord`]. Replaying it chunk by chunk keeps a restore's memory
//! independent of the segment size (issue #274). The compressed object is
//! held in memory; a zstd segment is decompressed as it is read, an lz4
//! segment (one block) at once.

use bytes::Bytes;

use super::format::MAGIC_BYTES;
use super::SegmentReader;
use crate::compression::{decompress, detect_from_extension};
use crate::manifest::{BackupRecord, SegmentMetadata};
use crate::storage::StorageBackend;
use crate::Result;

/// Target memory size of one chunk.
const CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// Memory a record takes besides its key, value and headers: the struct and
/// its allocations. An estimate.
const RECORD_OVERHEAD: usize = 128;
const HEADER_OVERHEAD: usize = 64;

/// The records of one segment, in the order they were archived.
pub struct SegmentStream {
    source: Source,
    /// Records before this offset are left out.
    from: Option<i64>,
    chunk_bytes: usize,
}

enum Source {
    Binary(Box<SegmentReader>),
    /// A legacy JSON segment, parsed at once.
    Legacy(std::vec::IntoIter<BackupRecord>),
}

impl SegmentStream {
    /// Open a segment of a backup, binary or legacy JSON. In a restore chain
    /// (hourly folders) the records an earlier folder holds are left out.
    pub async fn open(storage: &dyn StorageBackend, segment: &SegmentMetadata) -> Result<Self> {
        let data = storage.get(&segment.key).await?;
        let mut stream = Self::from_bytes(&segment.key, data)?;
        stream.from = segment.restore_from_offset;
        Ok(stream)
    }

    /// Open the content of a segment object. `key` is its name; the
    /// compression of a legacy JSON segment is taken from the extension.
    pub fn from_bytes(key: &str, data: Bytes) -> Result<Self> {
        let source = if data.starts_with(&MAGIC_BYTES) {
            Source::Binary(Box::new(SegmentReader::open_streaming(data)?))
        } else {
            // `detect_from_extension` matches on `.zst` / `.lz4` suffixes, so
            // it must see the full key (a bare `zst` never matched, which made
            // every compressed legacy segment fail to decompress).
            let json = decompress(&data, detect_from_extension(key))?;
            Source::Legacy(serde_json::from_slice::<Vec<BackupRecord>>(&json)?.into_iter())
        };
        Ok(Self {
            source,
            from: None,
            chunk_bytes: CHUNK_BYTES,
        })
    }

    /// The next records, about 16 MB of memory at a time but at least one.
    /// `None` at the end of the segment.
    pub fn next_chunk(&mut self) -> Result<Option<Vec<BackupRecord>>> {
        let mut records = Vec::new();
        let mut bytes = 0;
        while bytes < self.chunk_bytes {
            let Some(record) = self.next_record()? else {
                break;
            };
            if self.from.is_some_and(|from| record.offset < from) {
                continue;
            }
            bytes += memory_size(&record);
            records.push(record);
        }
        Ok((!records.is_empty()).then_some(records))
    }

    fn next_record(&mut self) -> Result<Option<BackupRecord>> {
        match &mut self.source {
            Source::Binary(reader) => Ok(reader
                .next_record()?
                .map(crate::restore::helpers::binary_to_backup_record)),
            Source::Legacy(records) => Ok(records.next()),
        }
    }
}

fn memory_size(record: &BackupRecord) -> usize {
    let len = |v: &Option<Vec<u8>>| v.as_ref().map_or(0, Vec::len);
    RECORD_OVERHEAD
        + len(&record.key)
        + len(&record.value)
        + record
            .headers
            .iter()
            .map(|h| HEADER_OVERHEAD + h.key.len() + len(&h.value))
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CompressionType;
    use crate::manifest::RecordHeader;
    use crate::metrics::PerformanceMetrics;
    use crate::segment::format::{BinaryRecord, FOOTER_SIZE, HEADER_SIZE};
    use crate::segment::{SegmentWriter, SegmentWriterConfig};
    use crate::storage::MemoryBackend;
    use std::sync::Arc;

    const CODECS: [CompressionType; 3] = [
        CompressionType::None,
        CompressionType::Zstd,
        CompressionType::Lz4,
    ];

    fn records(n: i64) -> Vec<BackupRecord> {
        (0..n)
            .map(|i| BackupRecord {
                timestamp: 1_000 + i,
                offset: i * 3,
                key: (i % 5 != 0).then(|| format!("key-{i}").into_bytes()),
                value: (i % 7 != 0).then(|| vec![i as u8; (i % 300) as usize]),
                headers: (0..i % 3)
                    .map(|h| RecordHeader {
                        key: "h".into(),
                        value: (h > 0).then(|| b"x".to_vec()),
                    })
                    .collect(),
            })
            .collect()
    }

    async fn write(
        records: &[BackupRecord],
        compression: CompressionType,
    ) -> (Arc<MemoryBackend>, SegmentMetadata) {
        let storage = Arc::new(MemoryBackend::new());
        let mut writer = SegmentWriter::new(
            SegmentWriterConfig {
                compression,
                ..Default::default()
            },
            storage.clone(),
            Arc::new(PerformanceMetrics::new()),
        );
        for r in records {
            writer
                .add_record(BinaryRecord {
                    timestamp: r.timestamp,
                    offset: r.offset,
                    key: r.key.clone().map(Bytes::from),
                    value: r.value.clone().map(Bytes::from),
                    headers: r
                        .headers
                        .iter()
                        .map(|h| (h.key.clone(), h.value.clone().map(Bytes::from)))
                        .collect(),
                })
                .unwrap();
        }
        let segment = writer.flush("s.bin").await.unwrap().unwrap();
        (storage, segment)
    }

    #[tokio::test]
    async fn chunks_hold_every_record_in_order_for_every_codec() {
        let expected = records(5_000);
        for codec in CODECS {
            let (storage, segment) = write(&expected, codec).await;
            // From one record per chunk to all of them in one.
            for chunk_bytes in [1, 10_000, usize::MAX] {
                let mut stream = SegmentStream::open(storage.as_ref(), &segment)
                    .await
                    .unwrap();
                stream.chunk_bytes = chunk_bytes;
                let (mut all, mut chunks) = (Vec::new(), 0);
                while let Some(chunk) = stream.next_chunk().unwrap() {
                    let largest = chunk.iter().map(memory_size).max().unwrap();
                    let size: usize = chunk.iter().map(memory_size).sum();
                    assert!(size < chunk_bytes.saturating_add(largest));
                    chunks += 1;
                    all.extend(chunk);
                }
                assert_eq!(all, expected, "{codec:?} {chunk_bytes}");
                match chunk_bytes {
                    1 => assert_eq!(chunks, 5_000),
                    usize::MAX => assert_eq!(chunks, 1),
                    _ => assert!(chunks > 10),
                }
                assert!(stream.next_chunk().unwrap().is_none(), "stays at the end");
            }
        }
    }

    /// Records larger than the read buffer, and one larger than a chunk.
    #[tokio::test]
    async fn large_records_cross_read_boundaries() {
        let mut expected = records(3);
        for (i, r) in expected.iter_mut().enumerate() {
            r.value = Some(
                (0..700_000 * (i + 1) as u32)
                    .flat_map(|x| x.wrapping_mul(2_654_435_761).to_le_bytes())
                    .collect(),
            );
        }
        for codec in CODECS {
            let (storage, segment) = write(&expected, codec).await;
            let mut stream = SegmentStream::open(storage.as_ref(), &segment)
                .await
                .unwrap();
            stream.chunk_bytes = 1_000_000;
            for r in &expected {
                assert!(stream.next_chunk().unwrap().unwrap() == [r.clone()]);
            }
            assert!(stream.next_chunk().unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn records_of_an_earlier_folder_are_left_out() {
        let (storage, mut segment) = write(&records(100), CompressionType::Zstd).await;
        segment.restore_from_offset = Some(150);
        let mut stream = SegmentStream::open(storage.as_ref(), &segment)
            .await
            .unwrap();
        stream.chunk_bytes = 1;
        assert_eq!(stream.next_chunk().unwrap().unwrap()[0].offset, 150);
        // All of them: the end, not an empty chunk.
        segment.restore_from_offset = Some(1_000);
        let mut stream = SegmentStream::open(storage.as_ref(), &segment)
            .await
            .unwrap();
        assert!(stream.next_chunk().unwrap().is_none());
    }

    /// Rebuild a segment around a changed payload, with a valid checksum.
    fn with_payload(segment: &[u8], payload: &[u8]) -> Bytes {
        let mut out = segment[..HEADER_SIZE].to_vec();
        out.extend_from_slice(payload);
        let crc = crate::segment::format::crc32(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(b"BKAE");
        out.into()
    }

    fn read_all(data: Bytes) -> Result<usize> {
        let mut stream = SegmentStream::from_bytes("s.bin", data)?;
        let mut n = 0;
        while let Some(chunk) = stream.next_chunk()? {
            n += chunk.len();
        }
        Ok(n)
    }

    /// Damage must be an error, never a segment that ends early.
    #[tokio::test]
    async fn damaged_segments_fail_instead_of_ending_early() {
        for codec in CODECS {
            let (storage, segment) = write(&records(2_000), codec).await;
            let data = storage.get(&segment.key).await.unwrap();
            assert_eq!(read_all(data.clone()).unwrap(), 2_000);
            let payload = &data[HEADER_SIZE..data.len() - FOOTER_SIZE];

            // A flipped bit fails the checksum before a record is returned.
            let mut flipped = data.to_vec();
            flipped[HEADER_SIZE + 40] ^= 1;
            assert!(SegmentStream::from_bytes("s.bin", flipped.into()).is_err());

            // A cut payload whose checksum matches.
            let cut = with_payload(&data, &payload[..payload.len() / 2]);
            assert!(read_all(cut).is_err(), "{codec:?}: cut payload");
        }
        // A payload that ends exactly between two records.
        let (storage, segment) = write(&records(2), CompressionType::None).await;
        let data = storage.get(&segment.key).await.unwrap();
        let first = u32::from_le_bytes(data[HEADER_SIZE..HEADER_SIZE + 4].try_into().unwrap());
        let cut = with_payload(&data, &data[HEADER_SIZE..HEADER_SIZE + 4 + first as usize]);
        assert!(read_all(cut).is_err());
    }
}
