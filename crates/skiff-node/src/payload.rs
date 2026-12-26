use std::io;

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

pub(crate) fn unpack(block: &[u8]) -> Result<Vec<Bytes>, RuntimeError> {
    let invalid = || RuntimeError::new("invalid payload block");
    let header = Header::read(block).ok_or_else(invalid)?;
    let encoded = &block[HEADER_BYTES..];
    let mut body = if block[3] == LZ4 {
        Bytes::from(decompress(encoded, header.expanded).map_err(|_| invalid())?)
    } else {
        Bytes::copy_from_slice(encoded)
    };
    if body.len() != header.expanded {
        return Err(invalid());
    }
    let mut commands = Vec::with_capacity(header.count);
    for _ in 0..header.count {
        let len = usize::from(body.try_get_u16().map_err(|_| invalid())?);
        if body.len() < len {
            return Err(invalid());
        }
        commands.push(body.split_to(len));
    }
    if !body.is_empty() {
        return Err(invalid());
    }
    Ok(commands)
}

pub(crate) fn block_user_bytes(block: &Bytes) -> u64 {
    Header::read(block)
        .expect("locally packed block")
        .user_bytes()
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

/// Packs already available commands into MTU-sized Raft payloads. The raw
/// fallback uses the same envelope, with no second compression layer.
pub(crate) fn pack(
    commands: impl IntoIterator<Item = Bytes>,
    max_payload: usize,
) -> io::Result<Vec<Bytes>> {
    let mut commands = commands.into_iter().peekable();
    if commands.peek().is_none() {
        return Ok(Vec::new());
    }
    BlockPacker::new(max_payload).pack(commands)
}

struct BlockPacker {
    room: usize,
    max_command: usize,
    plain: BytesMut,
    offsets: Vec<usize>,
    scratch: Vec<u8>,
    table: CompressTable,
    estimated: usize,
}

impl BlockPacker {
    fn new(max_payload: usize) -> Self {
        let room = max_payload.saturating_sub(HEADER_BYTES);
        Self {
            room,
            max_command: max_command_bytes(max_payload),
            plain: BytesMut::with_capacity(MAX_EXPANDED_BYTES),
            offsets: Vec::new(),
            scratch: vec![0; get_maximum_output_size(MAX_EXPANDED_BYTES)],
            table: CompressTable::small(),
            estimated: room.saturating_mul(2),
        }
    }

    fn pack(
        mut self,
        mut commands: std::iter::Peekable<impl Iterator<Item = Bytes>>,
    ) -> io::Result<Vec<Bytes>> {
        let mut blocks = Vec::new();
        while commands.peek().is_some() {
            self.plain.clear();
            self.offsets.clear();
            self.offsets.push(0);
            while let Some(command) = commands.peek() {
                let len = command.len();
                if self.room < LENGTH_BYTES || len > self.max_command {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "command exceeds payload limit",
                    ));
                }
                if self.plain.len() + LENGTH_BYTES + len > MAX_EXPANDED_BYTES {
                    break;
                }
                self.plain
                    .put_u16(u16::try_from(len).expect("command fits the block"));
                self.plain
                    .extend_from_slice(&commands.next().expect("peeked command"));
                self.offsets.push(self.plain.len());
            }
            self.finish_blocks(&mut blocks);
        }
        Ok(blocks)
    }

    fn finish_blocks(&mut self, blocks: &mut Vec<Bytes>) {
        let Self {
            room,
            plain,
            offsets,
            scratch,
            table,
            estimated,
            ..
        } = self;
        let room = *room;
        let mut start = 0;
        while start + 1 < offsets.len() {
            let offset = offsets[start];
            let fit = |budget| {
                start + offsets[start + 1..].partition_point(|&end| end - offset <= budget)
            };
            let raw_end = fit(room);
            // Start with a bounded ratio probe, refine it for subsequent blocks,
            // and never repeatedly compress an incompressible tail.
            let mut end = fit((*estimated).max(room)).max(raw_end);
            let mut measure = |end| {
                let input = &plain[offset..offsets[end]];
                let encoded = compress_into_with_table(input, scratch, table)
                    .expect("scratch fits the largest block");
                (input.len(), encoded)
            };
            let (mut expanded, mut encoded) = measure(end);
            *estimated = expanded * room / encoded;
            if encoded > room && end > raw_end {
                end = fit(*estimated).min(end - 1).max(raw_end);
                (expanded, encoded) = measure(end);
            }
            let (codec, end, body) = if encoded <= room && encoded < expanded {
                (LZ4, end, &scratch[..encoded])
            } else {
                (RAW, raw_end, &plain[offset..offsets[raw_end]])
            };
            let mut block = BytesMut::with_capacity(HEADER_BYTES + body.len());
            block.extend_from_slice(MAGIC);
            block.put_u8(codec);
            block.put_u16(u16::try_from(end - start).expect("bounded command count"));
            block.put_u16(u16::try_from(offsets[end] - offsets[start]).expect("bounded block"));
            block.extend_from_slice(body);
            blocks.push(block.freeze());
            start = end;
        }
    }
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
        assert!(unpack(b"SP1\0\0\x01\0\x03\0\x02x").is_err());
        assert!(unpack(b"SP1\0\0\x01\0\x03\0\0x").is_err());
    }

    #[test]
    fn blocks_fit_the_mtu_and_survive_plain_wire_and_application() {
        let frame_limit = 1_422;
        let limit = frame_limit - APPEND_OVERHEAD_BYTES;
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
        let blocks = pack(commands.iter().cloned(), limit).unwrap();
        assert!(blocks.iter().any(|block| block[3] == LZ4));
        assert!(blocks.iter().any(|block| block[3] == RAW));

        let mut app = BlockApplication::default();
        let mut decoded = Vec::new();
        for (previous, block) in (0..).zip(blocks) {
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
            decoded.extend(unpack(&block).unwrap());
            app.apply(&[entry]).unwrap();
        }
        assert_eq!(decoded, commands);
        assert_eq!(app.applied_totals(), (128, 32_768));
        assert!(!app.accepts(b"legacy command"));
    }
}
