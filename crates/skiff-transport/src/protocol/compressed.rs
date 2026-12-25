use std::ops::Range;

use bytes::{Buf, BufMut};
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};
use skiff_core::Message;

use super::{
    AppendBatch, AppendScratch, BATCH_OVERHEAD, CRC_BYTES, DATA_APPEND, Error, INDEX_BYTES,
    LENGTH_BYTES, MAX_DATAGRAM_BYTES, TAG_BYTES, encode_header, finish_frame, set_batch_count,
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

pub(super) fn pack(batch: &AppendBatch, scratch: &mut AppendScratch) -> Vec<(Frame, usize)> {
    let Message::AppendEntries {
        term,
        prev_log_index,
        prev_log_term,
        leader_commit,
        entry: Some(first),
        ..
    } = &batch.first
    else {
        unreachable!("an append batch contains data");
    };
    let header_len = BATCH_OVERHEAD - CRC_BYTES + usize::from(first.term != *term) * INDEX_BYTES;
    let (header, commands) = batch.bytes.split_at(header_len);
    let AppendScratch {
        output,
        offsets,
        table,
    } = scratch;
    command_offsets(batch, commands, first.command.len(), offsets);
    let count = usize::from(batch.count);
    let plain_room = batch.frame_limit - CRC_BYTES - header_len;
    let compress_room = plain_room - LENGTH_BYTES;
    let mut compression = if commands.len() >= MIN_SAVINGS + LENGTH_BYTES {
        Compression::Probe
    } else {
        Compression::Skip
    };
    if compression != Compression::Skip {
        let required = get_maximum_output_size(commands.len());
        if output.len() < required {
            output.resize(required, 0);
        }
    }
    let mut packets = Vec::new();
    let mut start = 0;
    while start < count {
        let plain_end = fitting_end(offsets, start, count, plain_room).max(start + 1);
        let encoded = if compression != Compression::Skip && count - start >= 2 {
            compressed_prefix(
                commands,
                offsets,
                start..count,
                compress_room,
                output,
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
        let previous = prev_log_index + start as u64;
        let previous_term = if start == 0 {
            *prev_log_term
        } else {
            first.term
        };
        let size = end - start;
        let mut bytes = Vec::with_capacity(header_len + payload.len() + LENGTH_BYTES + CRC_BYTES);
        if size == 1 {
            encode_header(&mut bytes, DATA_APPEND, *term, batch.domain);
            bytes.put_u64(previous);
            bytes.put_u64(previous_term);
            bytes.put_u64(*leader_commit);
            bytes.put_u64(first.term);
            let length_prefix = usize::from(batch.variable_lengths) * LENGTH_BYTES;
            bytes.extend_from_slice(&payload[length_prefix..]);
        } else {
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
        }
        debug_assert!(bytes.len() + CRC_BYTES <= batch.frame_limit);
        packets.push((finish_frame(bytes), size));
        start = end;
    }
    packets
}

fn command_offsets(
    batch: &AppendBatch,
    commands: &[u8],
    fixed_len: usize,
    offsets: &mut Vec<usize>,
) {
    let count = usize::from(batch.count);
    offsets.clear();
    if !batch.variable_lengths {
        offsets.extend((0..=count).map(|index| index * fixed_len));
        return;
    }
    offsets.reserve(count + 1);
    let mut remaining = commands;
    offsets.push(0);
    for _ in 0..count {
        let len = usize::from(remaining.get_u16());
        remaining.advance(len);
        offsets.push(commands.len() - remaining.len());
    }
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
    let header_len = BATCH_OVERHEAD - CRC_BYTES + usize::from(inherited) * INDEX_BYTES;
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
