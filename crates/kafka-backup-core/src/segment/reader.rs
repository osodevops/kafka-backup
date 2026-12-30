//! Segment reader for reading binary segments.

use std::io::{Cursor, Read};

use bytes::{Bytes, BytesMut};
use tracing::debug;

use super::format::{BinaryRecord, SegmentHeader, FOOTER_SIZE, HEADER_SIZE, MAGIC_END};
use crate::compression;
use crate::config::CompressionType;
use crate::{Error, Result};

/// How much a streaming reader decompresses at a time.
const READ_SIZE: usize = 256 * 1024;

/// Segment reader for reading binary format segments
pub struct SegmentReader {
    header: SegmentHeader,
    payload: Payload,
    records_read: u64,
}

/// The record data of a segment.
enum Payload {
    /// All of it in memory.
    Buffered { data: Bytes, position: usize },
    /// Decompressed as it is read.
    Zstd {
        compressed: Bytes,
        decoder: zstd::Decoder<'static, Cursor<Bytes>>,
        /// Decompressed and not yet read.
        buffer: BytesMut,
    },
}

impl Payload {
    fn buffered(data: Bytes) -> Self {
        Self::Buffered { data, position: 0 }
    }

    fn zstd(compressed: Bytes) -> Result<Self> {
        let decoder = zstd::Decoder::with_buffer(Cursor::new(compressed.clone()))
            .map_err(|e| Error::Compression(format!("Failed to create zstd decoder: {e}")))?;
        Ok(Self::Zstd {
            compressed,
            decoder,
            buffer: BytesMut::new(),
        })
    }

    /// Bytes that can be read, filled up to at least `len` unless the data
    /// ends before.
    fn available(&mut self, len: usize) -> Result<usize> {
        match self {
            Self::Buffered { data, position } => Ok(data.len() - *position),
            Self::Zstd {
                decoder, buffer, ..
            } => {
                while buffer.len() < len {
                    let filled = buffer.len();
                    buffer.resize(filled + READ_SIZE, 0);
                    let read = decoder.read(&mut buffer[filled..]);
                    buffer.truncate(filled + read.as_ref().copied().unwrap_or(0));
                    let read = read.map_err(|e| {
                        Error::Compression(format!("Failed to decompress zstd data: {e}"))
                    })?;
                    if read == 0 {
                        break;
                    }
                }
                Ok(buffer.len())
            }
        }
    }

    /// Take `len` bytes that [`Self::available`] has reported.
    fn take(&mut self, len: usize) -> Bytes {
        match self {
            Self::Buffered { data, position } => {
                let start = *position;
                *position += len;
                data.slice(start..start + len)
            }
            Self::Zstd { buffer, .. } => buffer.split_to(len).freeze(),
        }
    }

    fn rewind(&mut self) {
        match self {
            Self::Buffered { position, .. } => *position = 0,
            Self::Zstd { compressed, .. } => {
                *self = Self::zstd(compressed.clone())
                    .expect("a zstd decoder was created for this segment before");
            }
        }
    }
}

impl SegmentReader {
    /// Open a segment from raw bytes, verifying its checksum and
    /// decompressing all of it.
    pub fn open(data: Bytes) -> Result<Self> {
        let (header, compressed) = Self::verify(data)?;
        let decompressed = compression::decompress(&compressed, header.compression)?;
        debug!(
            "Opened segment: {} records, offsets {}-{}, {} bytes decompressed",
            header.record_count,
            header.start_offset,
            header.end_offset,
            decompressed.len()
        );
        Ok(Self {
            header,
            payload: Payload::buffered(Bytes::from(decompressed)),
            records_read: 0,
        })
    }

    /// Open a segment from raw bytes, verifying its checksum, and decompress
    /// a zstd segment as it is read. A payload that does not decompress is
    /// reported by [`Self::next_record`], not here.
    pub fn open_streaming(data: Bytes) -> Result<Self> {
        let (header, compressed) = Self::verify(data)?;
        let payload = match header.compression {
            CompressionType::None => Payload::buffered(compressed),
            CompressionType::Zstd => Payload::zstd(compressed)?,
            // Segments hold one lz4 block, which cannot be read in parts.
            CompressionType::Lz4 => Payload::buffered(Bytes::from(compression::decompress(
                &compressed,
                header.compression,
            )?)),
        };
        Ok(Self {
            header,
            payload,
            records_read: 0,
        })
    }

    /// Check a segment's framing and checksum; returns its header and
    /// compressed payload.
    fn verify(data: Bytes) -> Result<(SegmentHeader, Bytes)> {
        if data.len() < HEADER_SIZE + FOOTER_SIZE {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "Segment too small",
            )));
        }

        // Parse header
        let header = SegmentHeader::from_bytes(&data[..HEADER_SIZE])?;

        // Verify footer magic
        let footer_start = data.len() - FOOTER_SIZE;
        if data[footer_start + 4..] != MAGIC_END {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid segment footer magic",
            )));
        }

        // Verify CRC
        let stored_crc =
            u32::from_le_bytes(data[footer_start..footer_start + 4].try_into().unwrap());
        let computed_crc = super::format::crc32(&data[..footer_start]);
        if stored_crc != computed_crc {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "CRC mismatch: stored={}, computed={}",
                    stored_crc, computed_crc
                ),
            )));
        }

        Ok((header, data.slice(HEADER_SIZE..footer_start)))
    }

    /// Get the segment header
    pub fn header(&self) -> &SegmentHeader {
        &self.header
    }

    /// Get total record count
    pub fn record_count(&self) -> u64 {
        self.header.record_count
    }

    /// Get start offset
    pub fn start_offset(&self) -> i64 {
        self.header.start_offset
    }

    /// Get end offset
    pub fn end_offset(&self) -> i64 {
        self.header.end_offset
    }

    /// Get number of records read so far
    pub fn records_read(&self) -> u64 {
        self.records_read
    }

    /// Read the next record
    pub fn next_record(&mut self) -> Result<Option<BinaryRecord>> {
        if self.records_read >= self.header.record_count {
            return Ok(None);
        }

        // Read length prefix. The header says that another record follows, so
        // the data must not end here.
        if self.payload.available(4)? < 4 {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "Segment ends after {} of {} records",
                    self.records_read, self.header.record_count
                ),
            )));
        }
        let prefix = self.payload.take(4);
        let len = u32::from_le_bytes(prefix[..].try_into().unwrap()) as usize;

        if self.payload.available(len)? < len {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "Record data truncated",
            )));
        }

        // Parse record
        let record = BinaryRecord::from_bytes(self.payload.take(len))?;
        self.records_read += 1;

        Ok(Some(record))
    }

    /// Read all remaining records
    pub fn read_all(&mut self) -> Result<Vec<BinaryRecord>> {
        let mut records =
            Vec::with_capacity((self.header.record_count - self.records_read) as usize);
        while let Some(record) = self.next_record()? {
            records.push(record);
        }
        Ok(records)
    }

    /// Reset reader to beginning
    pub fn reset(&mut self) {
        self.payload.rewind();
        self.records_read = 0;
    }
}

impl Iterator for SegmentReader {
    type Item = Result<BinaryRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_record() {
            Ok(Some(record)) => Some(Ok(record)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::PerformanceMetrics;
    use crate::segment::writer::SegmentWriterConfig;
    use crate::segment::SegmentWriter;
    use crate::storage::{FilesystemBackend, StorageBackend};
    use std::sync::Arc;
    use tempfile::TempDir;

    /// `open` decompresses everything (deep validation relies on it), the
    /// streaming reader only when it gets there. Both can start over.
    #[tokio::test]
    async fn eager_and_streaming_readers_agree() {
        let dir = TempDir::new().unwrap();
        let storage = Arc::new(FilesystemBackend::new(dir.path().to_path_buf()));
        let mut writer = SegmentWriter::new(
            SegmentWriterConfig::default(),
            storage.clone(),
            Arc::new(PerformanceMetrics::new()),
        );
        for offset in 0..500 {
            writer
                .add_record(BinaryRecord {
                    timestamp: 1,
                    offset,
                    key: None,
                    value: Some(Bytes::from(vec![offset as u8; 100])),
                    headers: vec![],
                })
                .unwrap();
        }
        writer.flush("s.bin").await.unwrap();
        let data = storage.get("s.bin").await.unwrap();
        let offsets = |reader: &mut SegmentReader| -> Vec<i64> {
            reader.map(|r| r.unwrap().offset).collect()
        };
        for mut reader in [
            SegmentReader::open(data.clone()).unwrap(),
            SegmentReader::open_streaming(data.clone()).unwrap(),
        ] {
            assert_eq!(offsets(&mut reader), (0..500).collect::<Vec<_>>());
            reader.reset();
            assert_eq!(offsets(&mut reader).len(), 500);
        }

        // Not zstd data, with a valid checksum.
        let mut broken = data[..HEADER_SIZE].to_vec();
        broken.extend_from_slice(&[7; 64]);
        broken.extend_from_slice(&super::super::format::crc32(&broken).to_le_bytes());
        broken.extend_from_slice(&MAGIC_END);
        let broken = Bytes::from(broken);
        assert!(SegmentReader::open(broken.clone()).is_err());
        let mut reader = SegmentReader::open_streaming(broken).unwrap();
        assert!(reader.next_record().is_err());
    }

    #[tokio::test]
    async fn test_segment_roundtrip() {
        let temp_dir = TempDir::new().unwrap();
        let storage = Arc::new(FilesystemBackend::new(temp_dir.path().to_path_buf()));
        let metrics = Arc::new(PerformanceMetrics::new());
        let config = SegmentWriterConfig::default();

        let mut writer = SegmentWriter::new(config, storage.clone(), metrics);

        // Write records
        let original_records: Vec<_> = (0..50)
            .map(|i| BinaryRecord {
                timestamp: 1000 + i,
                offset: i,
                key: Some(Bytes::from(format!("key-{}", i))),
                value: Some(Bytes::from(format!("value-{}", i))),
                headers: vec![("h1".to_string(), Some(Bytes::from("v1")))],
            })
            .collect();

        for record in &original_records {
            writer.add_record(record.clone()).unwrap();
        }

        writer.flush("test.bin").await.unwrap();

        // Read back
        let data = storage.get("test.bin").await.unwrap();
        let mut reader = SegmentReader::open(data).unwrap();

        assert_eq!(reader.record_count(), 50);
        assert_eq!(reader.start_offset(), 0);
        assert_eq!(reader.end_offset(), 49);

        let read_records = reader.read_all().unwrap();
        assert_eq!(read_records.len(), 50);

        for (orig, read) in original_records.iter().zip(read_records.iter()) {
            assert_eq!(orig.offset, read.offset);
            assert_eq!(orig.timestamp, read.timestamp);
            assert_eq!(orig.key, read.key);
            assert_eq!(orig.value, read.value);
        }
    }
}
