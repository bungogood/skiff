use std::ops::Range;

use bytes::{Buf, BufMut};
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};

use super::{
    AppendBatch, CRC_BYTES, Error, INDEX_BYTES, LENGTH_BYTES, MAX_DATAGRAM_BYTES, TAG_BYTES,
    batch_header_len, finish_frame, set_batch_count,
};
use crate::Frame;

pub(super) const FLAG: u8 = 0x80;
pub(super) const EXPANSION: usize = 6;
pub(super) const MAX_EXPANDED_BYTES: usize = EXPANSION * MAX_DATAGRAM_BYTES;
const MIN_SAVINGS: usize = 32;

#[derive(Clone, Copy, Eq, PartialEq)]
enum Compression {
    Probe,
    Estimate { plain: usize, encoded: usize },
    Skip,
}

pub(super) fn pack(batch: &AppendBatch) -> Vec<(Frame, usize)> {
    let first = &batch.first;
    let header_len = batch_header_len(first.term != batch.term);
    let (header, commands) = batch.bytes.split_at(header_len);
    let offsets = command_offsets(batch, commands);
    let count = usize::from(batch.count);
    let plain_room = batch.frame_limit - CRC_BYTES - header_len;
    let compress_room = plain_room - LENGTH_BYTES;
    let (mut output, mut compression) = if commands.len() >= MIN_SAVINGS + LENGTH_BYTES {
        (
            vec![0; get_maximum_output_size(commands.len())],
            Compression::Probe,
        )
    } else {
        (Vec::new(), Compression::Skip)
    };
    let mut table = None;
    let mut packets = Vec::new();
    let mut start = 0;
    while start < count {
        let plain_end = fitting_end(&offsets, start, count, plain_room).max(start + 1);
        let encoded = if compression != Compression::Skip && count - start >= 2 {
            compressed_prefix(
                commands,
                &offsets,
                start..count,
                compress_room,
                &mut output,
                table.get_or_insert_with(CompressTable::default),
                &mut compression,
            )
        } else {
            None
        };
        let (end, payload) = encoded.map_or(
            (plain_end, &commands[offsets[start]..offsets[plain_end]]),
            |(end, size)| (end, &output[..size]),
        );
        let previous = batch.prev_log_index + start as u64;
        let previous_term = if start == 0 {
            batch.prev_log_term
        } else {
            first.term
        };
        let size = end - start;
        let frame = if size == 1 {
            let length_prefix = usize::from(batch.variable_lengths) * LENGTH_BYTES;
            batch.single_frame(previous, previous_term, &payload[length_prefix..])
        } else {
            let mut bytes =
                Vec::with_capacity(header_len + payload.len() + LENGTH_BYTES + CRC_BYTES);
            bytes.extend_from_slice(header);
            bytes[TAG_BYTES + INDEX_BYTES..TAG_BYTES + 2 * INDEX_BYTES]
                .copy_from_slice(&previous.to_be_bytes());
            bytes[TAG_BYTES + 2 * INDEX_BYTES..TAG_BYTES + 3 * INDEX_BYTES]
                .copy_from_slice(&previous_term.to_be_bytes());
            set_batch_count(
                &mut bytes,
                u16::try_from(size).expect("bounded batch count"),
            );
            if encoded.is_some() {
                bytes[TAG_BYTES - 1] |= FLAG;
                bytes.put_u16(
                    u16::try_from(offsets[end] - offsets[start]).expect("bounded expansion"),
                );
            }
            bytes.extend_from_slice(payload);
            finish_frame(bytes)
        };
        debug_assert!(frame.len() <= batch.frame_limit);
        packets.push((frame, size));
        start = end;
    }
    packets
}

fn command_offsets(batch: &AppendBatch, commands: &[u8]) -> Vec<usize> {
    let count = usize::from(batch.count);
    if !batch.variable_lengths {
        return (0..=count)
            .map(|index| index * batch.first.command.len())
            .collect();
    }
    let mut offsets = Vec::with_capacity(count + 1);
    let mut remaining = commands;
    offsets.push(0);
    for _ in 0..count {
        let len = usize::from(remaining.get_u16());
        remaining.advance(len);
        offsets.push(commands.len() - remaining.len());
    }
    offsets
}

fn fitting_end(offsets: &[usize], start: usize, end: usize, room: usize) -> usize {
    let limit = offsets[start] + room;
    start + offsets[start + 1..=end].partition_point(|&position| position <= limit)
}

fn compressed_prefix(
    commands: &[u8],
    offsets: &[usize],
    entries: Range<usize>,
    room: usize,
    scratch: &mut [u8],
    table: &mut CompressTable,
    compression: &mut Compression,
) -> Option<(usize, usize)> {
    let Range { start, mut end } = entries;
    // Estimate from the last packet instead of recompressing the whole
    // remaining run for each packet. Bound retries when the ratio changes.
    if let Compression::Estimate { plain, encoded } = *compression {
        end = fitting_end(offsets, start, end, plain * room / encoded);
    }
    for _ in 0..3 {
        if end - start < 2 {
            break;
        }
        let payload = &commands[offsets[start]..offsets[end]];
        let size = compress_into_with_table(payload, scratch, table).ok()?;
        if size + LENGTH_BYTES + MIN_SAVINGS > payload.len() {
            *compression = Compression::Skip;
            break;
        }
        *compression = Compression::Estimate {
            plain: payload.len(),
            encoded: size,
        };
        if size <= room {
            return Some((end, size));
        }
        let estimate = payload.len() * room / size;
        end = fitting_end(offsets, start, end - 1, estimate);
    }
    None
}

pub(super) fn unpack(bytes: &[u8], inherited: bool) -> Result<Frame, Error> {
    let header_len = batch_header_len(inherited);
    if bytes.len() < header_len + LENGTH_BYTES {
        return Err(Error::InvalidLength);
    }
    let (header, mut compressed) = bytes.split_at(header_len);
    let expanded = usize::from(compressed.get_u16());
    if expanded == 0 || header_len + expanded + CRC_BYTES > MAX_EXPANDED_BYTES {
        return Err(Error::InvalidLength);
    }
    let mut plain = Vec::with_capacity(header_len + expanded);
    plain.extend_from_slice(header);
    plain.resize(header_len + expanded, 0);
    let decoded =
        decompress_into(compressed, &mut plain[header_len..]).map_err(|_| Error::InvalidFields)?;
    if decoded != expanded {
        return Err(Error::InvalidLength);
    }
    Ok(plain.into())
}
