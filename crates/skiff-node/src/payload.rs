use bytes::{Buf, BufMut, Bytes, BytesMut};
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress, get_maximum_output_size,
};
use skiff_core::{Entry, LogIndex};

use crate::runtime::{Application, ContiguousApplication, RuntimeError};

const MAGIC: &[u8; 3] = b"SP1";
const RAW: u8 = 0;
const LZ4: u8 = 1;
const HEADER_BYTES: usize = 8;
const LENGTH_BYTES: usize = 2;
pub(crate) const MIN_PAYLOAD_BYTES: usize = HEADER_BYTES + LENGTH_BYTES;
const MAX_EXPANDED_BYTES: usize = 8 * 1024;

pub(crate) struct SinglePacker {
    raw: BytesMut,
    compressed: BytesMut,
    table: CompressTable,
}

impl SinglePacker {
    pub(crate) fn new() -> Self {
        Self {
            raw: BytesMut::new(),
            compressed: BytesMut::new(),
            table: CompressTable::small(),
        }
    }

    /// Copy the caller's command once into a raw candidate. Compress directly
    /// into a second candidate and reuse the allocation that loses.
    pub(crate) fn pack(&mut self, command: &[u8]) -> Bytes {
        let expanded = LENGTH_BYTES + command.len();
        self.raw.clear();
        self.raw.reserve(HEADER_BYTES + expanded);
        self.raw.extend_from_slice(&command_header(RAW, expanded));
        self.raw
            .put_u16(u16::try_from(command.len()).expect("bounded command"));
        self.raw.extend_from_slice(command);

        self.compressed
            .resize(HEADER_BYTES + get_maximum_output_size(expanded), 0);
        let size = compress_into_with_table(
            &self.raw[HEADER_BYTES..],
            &mut self.compressed[HEADER_BYTES..],
            &mut self.table,
        )
        .expect("scratch fits the command");
        if size < expanded {
            self.compressed[..HEADER_BYTES].copy_from_slice(&command_header(LZ4, expanded));
            self.compressed.truncate(HEADER_BYTES + size);
            std::mem::take(&mut self.compressed).freeze()
        } else {
            std::mem::take(&mut self.raw).freeze()
        }
    }
}

pub(crate) const fn max_command_bytes(max_payload: usize) -> usize {
    let limit = max_payload.saturating_sub(HEADER_BYTES + LENGTH_BYTES);
    if limit < MAX_EXPANDED_BYTES - LENGTH_BYTES {
        limit
    } else {
        MAX_EXPANDED_BYTES - LENGTH_BYTES
    }
}

struct Header {
    count: usize,
    expanded: usize,
}

/// Decode one command, borrowing the body directly for a raw block.
pub(crate) fn with_command<R>(
    block: &[u8],
    apply: impl FnOnce(&[u8]) -> R,
) -> Result<R, RuntimeError> {
    let invalid = || RuntimeError::new("invalid single-command payload block");
    let header = Header::read(block)
        .filter(|header| header.count == 1)
        .ok_or_else(invalid)?;
    let body = &block[HEADER_BYTES..];
    let expanded;
    let mut body = if block[3] == LZ4 {
        expanded = decompress(body, header.expanded).map_err(|_| invalid())?;
        expanded.as_slice()
    } else {
        body
    };
    if body.len() != header.expanded
        || usize::from(body.try_get_u16().map_err(|_| invalid())?) != body.len()
    {
        return Err(invalid());
    }
    Ok(apply(body))
}

impl Header {
    fn user_bytes(&self) -> u64 {
        (self.expanded - self.count * LENGTH_BYTES) as u64
    }

    fn read(block: &[u8]) -> Option<Self> {
        let [
            b'S',
            b'P',
            b'1',
            codec,
            count_hi,
            count_lo,
            size_hi,
            size_lo,
            body @ ..,
        ] = block
        else {
            return None;
        };
        let count = usize::from(u16::from_be_bytes([*count_hi, *count_lo]));
        let expanded = usize::from(u16::from_be_bytes([*size_hi, *size_lo]));
        let valid_body = match *codec {
            RAW => body.len() == expanded,
            LZ4 => !body.is_empty() && body.len() < expanded,
            _ => false,
        };
        (count != 0
            && count * LENGTH_BYTES <= expanded
            && expanded <= MAX_EXPANDED_BYTES
            && valid_body)
            .then_some(Self { count, expanded })
    }
}

fn command_header(codec: u8, expanded: usize) -> [u8; HEADER_BYTES] {
    let mut header = [0; HEADER_BYTES];
    header[..MAGIC.len()].copy_from_slice(MAGIC);
    header[3] = codec;
    header[5] = 1;
    header[6..].copy_from_slice(
        &u16::try_from(expanded)
            .expect("bounded block")
            .to_be_bytes(),
    );
    header
}

#[derive(Default)]
pub(crate) struct BlockApplication {
    contiguous: ContiguousApplication,
    commands: u64,
    bytes: u64,
}

impl BlockApplication {
    pub(crate) fn applied_index(&self) -> LogIndex {
        self.contiguous.applied_index()
    }

    pub(crate) const fn applied_totals(&self) -> (u64, u64) {
        (self.commands, self.bytes)
    }
}

impl Application for BlockApplication {
    type Error = RuntimeError;

    fn accepts(&self, command: &[u8]) -> bool {
        Header::read(command).is_some()
    }

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        let mut commands = self.commands;
        let mut bytes = self.bytes;
        for entry in entries {
            let header = Header::read(&entry.command)
                .ok_or_else(|| RuntimeError::new("invalid committed payload block"))?;
            commands = commands.saturating_add(header.count as u64);
            bytes = bytes.saturating_add(header.user_bytes());
        }
        let applied = self.contiguous.apply(entries)?;
        self.commands = commands;
        self.bytes = bytes;
        Ok(applied)
    }

    fn command_progress(&self) -> Option<(u64, u64)> {
        Some(self.applied_totals())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use skiff_core::Message;
    use skiff_transport::protocol::{APPEND_OVERHEAD_BYTES, AppendBatch, decode_packet_into};

    use super::*;

    #[test]
    fn rejects_raw_blocks_with_invalid_command_boundaries() {
        assert!(with_command(b"SP1\0\0\x01\0\x03\0\x02x", |_| ()).is_err());
        assert!(with_command(b"SP1\0\0\x01\0\x03\0\0x", |_| ()).is_err());
    }

    #[test]
    fn single_command_packing_preserves_layout_and_borrows_raw_bytes() {
        let mut packer = SinglePacker::new();
        let raw = packer.pack(b"raw");
        assert_eq!(raw[3], RAW);
        with_command(&raw, |command| {
            assert_eq!(command, b"raw");
            assert_eq!(
                command.as_ptr(),
                raw[HEADER_BYTES + LENGTH_BYTES..].as_ptr()
            );
        })
        .unwrap();

        let original = [b'z'; 256];
        let compressed = packer.pack(&original);
        assert_eq!(compressed[3], LZ4);
        with_command(&compressed, |command| assert_eq!(command, original)).unwrap();
    }

    #[test]
    fn standalone_counts_legacy_multi_command_entries() {
        let legacy = Bytes::from_static(b"SP1\0\0\x02\0\x06\0\x01a\0\x01b");
        assert!(with_command(&legacy, |_| ()).is_err());
        let mut app = BlockApplication::default();
        assert!(app.accepts(&legacy));
        app.apply(&[Entry {
            index: 1,
            term: 1,
            command: legacy,
        }])
        .unwrap();
        assert_eq!(app.applied_totals(), (2, 2));
    }

    #[test]
    fn blocks_fit_the_mtu_and_survive_plain_wire_and_application() {
        let frame_limit = 1_422;
        let max_command = max_command_bytes(frame_limit - APPEND_OVERHEAD_BYTES);
        let compressible = (0..64).map(|n| Bytes::from(vec![n; 256]));
        let mut rng = 1_u32;
        let noisy = (0..64).map(|_| {
            Bytes::from(
                (0..256)
                    .map(|_| {
                        rng ^= rng << 13;
                        rng ^= rng >> 17;
                        rng ^= rng << 5;
                        rng.to_le_bytes()[0]
                    })
                    .collect::<Vec<_>>(),
            )
        });
        let commands = compressible.chain(noisy).collect::<Vec<_>>();
        let mut app = BlockApplication::default();
        let mut packer = SinglePacker::new();
        for (previous, command) in (0..).zip(commands) {
            assert!(command.len() <= max_command);
            let block = packer.pack(&command);
            let append = Message::AppendEntries {
                term: 1,
                prev_log_index: previous,
                prev_log_term: u64::from(previous != 0),
                leader_commit: 0,
                entry: Some(Entry {
                    index: previous + 1,
                    term: 1,
                    command: block.clone(),
                }),
            };
            let (frame, _) = AppendBatch::with_frame_limit(append, frame_limit)
                .unwrap()
                .finish();
            assert!(frame.len() <= frame_limit);
            let Message::AppendEntries {
                entry: Some(entry), ..
            } = decode_packet_into(frame, &mut VecDeque::new()).unwrap()
            else {
                panic!("expected one append");
            };
            assert_eq!(entry.command, block);
            with_command(&entry.command, |decoded| assert_eq!(decoded, command)).unwrap();
            app.apply(&[entry]).unwrap();
        }
        assert_eq!(app.applied_totals(), (128, 32_768));
        assert!(!app.accepts(b"legacy command"));
    }
}
