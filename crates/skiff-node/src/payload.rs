use bytes::{BufMut, Bytes, BytesMut};
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};

const RAW: u8 = 0;
const LZ4: u8 = 1;
pub(crate) const RAW_HEADER_BYTES: usize = 1;
const LZ4_HEADER_BYTES: usize = 1 + size_of::<u16>();
const MAX_EXPANDED_BYTES: usize = 8 * 1024;

pub(crate) struct CommandEncoder {
    scratch: Vec<u8>,
    table: CompressTable,
}

impl CommandEncoder {
    pub(crate) fn new() -> Self {
        Self {
            scratch: Vec::new(),
            table: CompressTable::small(),
        }
    }

    /// Compress directly from the caller's slice, then copy only the winning
    /// representation into an owned buffer.
    pub(crate) fn encode(&mut self, command: &[u8]) -> Bytes {
        if command.len() >= LZ4_HEADER_BYTES {
            let needed = get_maximum_output_size(command.len());
            self.scratch.resize(self.scratch.len().max(needed), 0);
            let size = compress_into_with_table(command, &mut self.scratch, &mut self.table)
                .expect("scratch fits the command");
            if LZ4_HEADER_BYTES + size < RAW_HEADER_BYTES + command.len() {
                let mut block = BytesMut::with_capacity(LZ4_HEADER_BYTES + size);
                block.put_u8(LZ4);
                block.put_u16(u16::try_from(command.len()).expect("bounded command"));
                block.extend_from_slice(&self.scratch[..size]);
                return block.freeze();
            }
        }
        let mut block = BytesMut::with_capacity(RAW_HEADER_BYTES + command.len());
        block.put_u8(RAW);
        block.extend_from_slice(command);
        block.freeze()
    }
}

pub(crate) const fn max_command_bytes(max_payload: usize) -> usize {
    let limit = max_payload.saturating_sub(RAW_HEADER_BYTES);
    if limit < MAX_EXPANDED_BYTES {
        limit
    } else {
        MAX_EXPANDED_BYTES
    }
}

/// Borrow a raw command or expand one compressed block into reusable scratch.
pub(crate) fn command_bytes<'a>(block: &'a [u8], scratch: &'a mut Vec<u8>) -> Option<&'a [u8]> {
    match block {
        [RAW, body @ ..] if body.len() <= MAX_EXPANDED_BYTES => Some(body),
        [LZ4, size_hi, size_lo, body @ ..] => {
            let size = usize::from(u16::from_be_bytes([*size_hi, *size_lo]));
            if size > MAX_EXPANDED_BYTES
                || body.is_empty()
                || block.len() >= RAW_HEADER_BYTES + size
            {
                return None;
            }
            scratch.resize(scratch.len().max(size), 0);
            let command = &mut scratch[..size];
            (decompress_into(body, command).ok()? == size).then_some(command)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use skiff_core::{Entry, Message};
    use skiff_transport::protocol::{APPEND_OVERHEAD_BYTES, AppendBatch, decode_packet_into};

    use super::*;

    #[test]
    fn rejects_missing_or_invalid_payload_headers() {
        let mut scratch = Vec::new();
        for block in [&b""[..], b"\x01", b"\x01\xff\xffx", b"\x01\0\x03x"] {
            assert!(command_bytes(block, &mut scratch).is_none());
        }
        assert_eq!(command_bytes(&[RAW], &mut scratch), Some(&[][..]));
    }

    #[test]
    fn command_encoding_preserves_layout_and_borrows_raw_bytes() {
        let mut encoder = CommandEncoder::new();
        let mut scratch = Vec::new();
        let raw = encoder.encode(b"raw");
        assert_eq!(raw[0], RAW);
        let command = command_bytes(&raw, &mut scratch).unwrap();
        assert_eq!(command, b"raw");
        assert_eq!(command.as_ptr(), raw[RAW_HEADER_BYTES..].as_ptr());
        assert_eq!(scratch.capacity(), 0);

        let original = [b'z'; 256];
        let compressed = encoder.encode(&original);
        assert_eq!(compressed[0], LZ4);
        assert!(compressed.len() < RAW_HEADER_BYTES + original.len());
        assert_eq!(command_bytes(&compressed, &mut scratch).unwrap(), original);
        let storage = scratch.as_ptr();
        let command = command_bytes(&compressed, &mut scratch).unwrap();
        assert_eq!(command, original);
        assert_eq!(command.as_ptr(), storage);
    }

    #[test]
    fn embedded_commands_reject_legacy_multi_command_blocks() {
        let legacy = Bytes::from_static(b"SP1\0\0\x02\0\x06\0\x01a\0\x01b");
        assert!(command_bytes(&legacy, &mut Vec::new()).is_none());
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
        let mut encoder = CommandEncoder::new();
        let mut scratch = Vec::new();
        for (previous, command) in (0..).zip(commands) {
            assert!(command.len() <= max_command);
            let block = encoder.encode(&command);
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
            } = decode_packet_into(frame, Some(frame_limit), &mut VecDeque::new()).unwrap()
            else {
                panic!("expected one append");
            };
            assert_eq!(entry.command, block);
            assert_eq!(
                command_bytes(&entry.command, &mut scratch).unwrap(),
                command
            );
        }
    }
}
