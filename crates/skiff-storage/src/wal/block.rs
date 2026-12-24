use std::io::Read;
use std::path::Path;

use bytes::Bytes;
use crc32c::crc32c;
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};

use super::format::{MIN_RECORD_BYTES, read_u32};
use super::history::INDEX_STRIDE;
use crate::Error;

pub(super) const MAGIC: &[u8; 4] = b"SKL1";
pub(super) const HEADER_BYTES: usize = 24;
pub(super) const MAX_EXPANDED_BYTES: usize = 256 * 1024;

pub(super) struct Header {
    pub stored: u32,
    pub expanded: u32,
    pub entries: u32,
    pub checksum: u32,
}

impl Header {
    pub fn decode(path: &Path, offset: u64, bytes: &[u8; HEADER_BYTES]) -> Result<Self, Error> {
        let header = Self {
            stored: read_u32(&bytes[4..8]),
            expanded: read_u32(&bytes[8..12]),
            entries: read_u32(&bytes[12..16]),
            checksum: read_u32(&bytes[16..20]),
        };
        if &bytes[..4] != MAGIC
            || crc32c(&bytes[..20]) != read_u32(&bytes[20..])
            || header.stored == 0
            || header.stored as usize + HEADER_BYTES >= header.expanded as usize
            || header.expanded as usize > MAX_EXPANDED_BYTES
            || header.entries == 0
            || u64::from(header.entries) > INDEX_STRIDE
            || header.entries as usize * MIN_RECORD_BYTES > header.expanded as usize
        {
            return Err(Error::corruption(
                path,
                offset,
                "invalid LZ4 WAL block header",
            ));
        }
        Ok(header)
    }

    pub fn encode(&self) -> [u8; HEADER_BYTES] {
        let mut bytes = [0; HEADER_BYTES];
        bytes[..4].copy_from_slice(MAGIC);
        bytes[4..8].copy_from_slice(&self.stored.to_be_bytes());
        bytes[8..12].copy_from_slice(&self.expanded.to_be_bytes());
        bytes[12..16].copy_from_slice(&self.entries.to_be_bytes());
        bytes[16..20].copy_from_slice(&self.checksum.to_be_bytes());
        let checksum = crc32c(&bytes[..20]);
        bytes[20..].copy_from_slice(&checksum.to_be_bytes());
        bytes
    }

    pub fn end(&self, offset: u64, limit: u64, path: &Path) -> Result<u64, Error> {
        offset
            .checked_add(HEADER_BYTES as u64 + u64::from(self.stored))
            .filter(|&end| end <= limit)
            .ok_or_else(|| Error::corruption(path, offset, "LZ4 block exceeds segment prefix"))
    }
}

#[derive(Default)]
pub(super) struct CompressionScratch {
    output: Vec<u8>,
    small: Option<CompressTable>,
    large: Option<CompressTable>,
}

pub(super) fn append(
    plain: &[u8],
    entries: u32,
    output: &mut Vec<u8>,
    scratch: &mut CompressionScratch,
) {
    if entries >= 2 {
        let table = if plain.len() < usize::from(u16::MAX) {
            scratch.small.get_or_insert_with(CompressTable::small)
        } else {
            scratch.large.get_or_insert_with(CompressTable::large)
        };
        let required = get_maximum_output_size(plain.len());
        if scratch.output.len() < required {
            scratch.output.resize(required, 0);
        }
        let stored = compress_into_with_table(plain, &mut scratch.output, table)
            .expect("WAL compression scratch fits");
        if stored + HEADER_BYTES < plain.len() {
            let encoded = &scratch.output[..stored];
            let header = Header {
                stored: u32::try_from(stored).expect("bounded block"),
                expanded: u32::try_from(plain.len()).expect("bounded block"),
                entries,
                checksum: crc32c(encoded),
            };
            output.extend_from_slice(&header.encode());
            output.extend_from_slice(encoded);
            return;
        }
    }
    output.extend_from_slice(plain);
}

pub(super) fn read(
    file: &mut impl Read,
    path: &Path,
    offset: u64,
    header: &Header,
) -> Result<Bytes, Error> {
    let mut stored = vec![0; header.stored as usize];
    file.read_exact(&mut stored)?;
    if crc32c(&stored) != header.checksum {
        return Err(Error::corruption(
            path,
            offset,
            "bad LZ4 WAL block checksum",
        ));
    }
    let mut expanded = vec![0; header.expanded as usize];
    let decoded = decompress_into(&stored, &mut expanded)
        .map_err(|_| Error::corruption(path, offset, "invalid LZ4 WAL block"))?;
    if decoded != expanded.len() {
        return Err(Error::corruption(
            path,
            offset,
            "wrong LZ4 WAL block length",
        ));
    }
    Ok(expanded.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lz4_flex::block::compress;

    #[test]
    fn reused_tables_preserve_blocks_across_the_table_size_boundary() {
        let mut scratch = CompressionScratch::default();
        let mut blocks = Vec::new();
        for (len, byte) in [(65_534, 1), (65_535, 2), (1024, 3), (65_536, 4)] {
            let plain = vec![byte; len];
            let start = blocks.len();
            append(&plain, 2, &mut blocks, &mut scratch);
            assert_eq!(&blocks[start + HEADER_BYTES..], compress(&plain));
        }
    }
}
