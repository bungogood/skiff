use crate::runtime::RuntimeError;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};

const MAGIC: &[u8; 3] = b"SP1";
const RAW: u8 = 0;
const LZ4: u8 = 1;
const HEADER_BYTES: usize = 8;
const LENGTH_BYTES: usize = 2;
pub(crate) const MIN_PAYLOAD_BYTES: usize = HEADER_BYTES + LENGTH_BYTES;
const MAX_EXPANDED_BYTES: usize = 8 * 1024;

pub(crate) struct CommandEncoder {
    raw: BytesMut,
    compressed: BytesMut,
    table: CompressTable,
}

impl CommandEncoder {
    pub(crate) fn new() -> Self {
        Self {
            raw: BytesMut::new(),
            compressed: BytesMut::new(),
            table: CompressTable::small(),
        }
    }

    /// Copy the caller's command once into a raw candidate. Compress directly
    /// into a second candidate and reuse the allocation that loses.
    pub(crate) fn encode(&mut self, command: &[u8]) -> Bytes {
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

/// Borrow a raw command or expand one compressed block into reusable scratch.
pub(crate) fn with_command<R>(
    block: &[u8],
    scratch: &mut Vec<u8>,
    apply: impl FnOnce(&[u8]) -> R,
) -> Result<R, RuntimeError> {
    let invalid = || RuntimeError::new("invalid single-command payload block");
    let [b'S', b'P', b'1', codec, 0, 1, size_hi, size_lo, body @ ..] = block else {
        return Err(invalid());
    };
    let size = usize::from(u16::from_be_bytes([*size_hi, *size_lo]));
    if !(LENGTH_BYTES..=MAX_EXPANDED_BYTES).contains(&size) {
        return Err(invalid());
    }
    let mut body = match *codec {
        RAW if body.len() == size => body,
        LZ4 if !body.is_empty() && body.len() < size => {
            scratch.resize(size, 0);
            if decompress_into(body, scratch).map_err(|_| invalid())? != size {
                return Err(invalid());
            }
            scratch.as_slice()
        }
        _ => return Err(invalid()),
    };
    if body.len() != size || usize::from(body.try_get_u16().map_err(|_| invalid())?) != body.len() {
        return Err(invalid());
    }
    Ok(apply(body))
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

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use skiff_core::{Entry, Message};
    use skiff_transport::protocol::{APPEND_OVERHEAD_BYTES, AppendBatch, decode_packet_into};

    use super::*;

    #[test]
    fn rejects_raw_blocks_with_invalid_command_boundaries() {
        let mut scratch = Vec::new();
        assert!(with_command(b"SP1\0\0\x01\0\x03\0\x02x", &mut scratch, |_| ()).is_err());
        assert!(with_command(b"SP1\0\0\x01\0\x03\0\0x", &mut scratch, |_| ()).is_err());
    }

    #[test]
    fn command_encoding_preserves_layout_and_borrows_raw_bytes() {
        let mut encoder = CommandEncoder::new();
        let mut scratch = Vec::new();
        let raw = encoder.encode(b"raw");
        assert_eq!(raw[3], RAW);
        with_command(&raw, &mut scratch, |command| {
            assert_eq!(command, b"raw");
            assert_eq!(
                command.as_ptr(),
                raw[HEADER_BYTES + LENGTH_BYTES..].as_ptr()
            );
        })
        .unwrap();
        assert_eq!(scratch.capacity(), 0);

        let original = [b'z'; 256];
        let compressed = encoder.encode(&original);
        assert_eq!(compressed[3], LZ4);
        with_command(&compressed, &mut scratch, |command| {
            assert_eq!(command, original);
        })
        .unwrap();
        let storage = scratch.as_ptr();
        with_command(&compressed, &mut scratch, |command| {
            assert_eq!(command, original);
            assert_eq!(command.as_ptr(), storage.wrapping_add(LENGTH_BYTES));
        })
        .unwrap();
    }

    #[test]
    fn embedded_commands_reject_legacy_multi_command_blocks() {
        let legacy = Bytes::from_static(b"SP1\0\0\x02\0\x06\0\x01a\0\x01b");
        assert!(with_command(&legacy, &mut Vec::new(), |_| ()).is_err());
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
            } = decode_packet_into(frame, &mut VecDeque::new()).unwrap()
            else {
                panic!("expected one append");
            };
            assert_eq!(entry.command, block);
            with_command(&entry.command, &mut scratch, |decoded| {
                assert_eq!(decoded, command);
            })
            .unwrap();
        }
    }
}
