use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crc32c::crc32c;

use super::block;
use super::format::{
    HEADER_SLOT_BYTES, SEGMENT_HEADER_BYTES, SEGMENT_HEADER_LEN, SegmentHeader,
    decode_segment_header, encode_header_slot,
};
use super::segment;
use crate::{
    Error,
    fs::{preallocate, sync_directory},
};

const INTENT: &str = "truncate.pending";
const PREP: &str = "truncate.prep";
const REPLACEMENT: &str = "truncate.segment.prep";
const REPLACEMENT_TAG: &[u8; 4] = b"SKCP";

pub(super) fn plan(
    directory: &Path,
    id: u64,
    write_offset: u64,
    keep: u64,
) -> Result<SegmentHeader, Error> {
    let path = segment::path(directory, id);
    let header = segment::read_header(&mut File::open(&path)?, &path)?;
    if header.id != id
        || header.first_index == 0
        || keep < header.first_index - 1
        || keep > header.durable_index
        || !(SEGMENT_HEADER_BYTES..=header.write_offset).contains(&write_offset)
    {
        return Err(Error::corruption(
            &path,
            write_offset,
            "invalid truncation boundary",
        ));
    }
    Ok(SegmentHeader {
        durable_index: keep,
        write_offset,
        batch_start: write_offset,
        batch_crc: 0,
        generation: header
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::corruption(&path, 0, "segment header generation is exhausted"))?,
        ..header
    })
}

pub(super) fn publish(directory: &Path, header: SegmentHeader) -> Result<File, Error> {
    write_intent(directory, header, false)?;
    finish(directory, header, false)
}

/// Stages a new physical segment before publishing the cut. No live sector is
/// overwritten: restart can finish the rename or still read the old segment.
pub(super) fn publish_block_cut(
    directory: &Path,
    header: SegmentHeader,
    offset: u64,
    keep: u32,
) -> Result<File, Error> {
    stage_block_cut(directory, header, offset, keep)?;
    write_intent(directory, header, true)?;
    finish(directory, header, true)
}

fn stage_block_cut(
    directory: &Path,
    header: SegmentHeader,
    offset: u64,
    keep: u32,
) -> Result<(), Error> {
    let path = segment::path(directory, header.id);
    let mut source = File::open(&path)?;
    source.seek(SeekFrom::Start(offset))?;
    let mut bytes = [0; block::HEADER_BYTES];
    source.read_exact(&mut bytes)?;
    let mut block_header = block::Header::decode(&path, offset, &bytes)?;
    if !header.blocks
        || keep == 0
        || keep >= block_header.entries
        || block_header.end(offset, header.write_offset, &path)? != header.write_offset
    {
        return Err(Error::corruption(
            &path,
            offset,
            "invalid interior LZ4 block cut",
        ));
    }
    block_header.entries = keep;
    let mut replacement = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(directory.join(REPLACEMENT))?;
    preallocate(&replacement, header.capacity)?;
    let slot = header.generation % 2 * HEADER_SLOT_BYTES as u64;
    replacement.seek(SeekFrom::Start(slot))?;
    replacement.write_all(&encode_header_slot(header))?;
    source.seek(SeekFrom::Start(SEGMENT_HEADER_BYTES))?;
    replacement.seek(SeekFrom::Start(SEGMENT_HEADER_BYTES))?;
    let body = header.write_offset - SEGMENT_HEADER_BYTES;
    if io::copy(&mut source.take(body), &mut replacement)? != body {
        return Err(Error::corruption(
            &path,
            offset,
            "truncated source during block cut",
        ));
    }
    replacement.seek(SeekFrom::Start(offset))?;
    replacement.write_all(&block_header.encode())?;
    replacement.sync_all()?;
    Ok(())
}

fn write_intent(directory: &Path, header: SegmentHeader, replacement: bool) -> Result<(), Error> {
    let prep = directory.join(PREP);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&prep)?;
    let mut bytes = encode_header_slot(header);
    if replacement {
        bytes[80..84].copy_from_slice(REPLACEMENT_TAG);
        let checksum = crc32c(&bytes[..84]);
        bytes[84..88].copy_from_slice(&checksum.to_be_bytes());
    }
    file.write_all(&bytes)?;
    file.sync_all()?;
    fs::rename(prep, directory.join(INTENT))?;
    sync_directory(directory)?;
    Ok(())
}

pub(super) fn resume(directory: &Path) -> Result<(), Error> {
    let path = directory.join(INTENT);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return match fs::remove_file(directory.join(REPLACEMENT)) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error.into()),
            };
        }
        Err(error) => return Err(error.into()),
    };
    if file.metadata()?.len() != HEADER_SLOT_BYTES as u64 {
        return Err(Error::corruption(
            &path,
            0,
            "invalid truncation intent length",
        ));
    }
    let mut bytes = [0; SEGMENT_HEADER_LEN];
    file.read_exact(&mut bytes[..HEADER_SLOT_BYTES])?;
    let header = decode_segment_header(&path, &bytes)?;
    let replacement = if bytes[80..88].iter().all(|&byte| byte == 0) {
        false
    } else if header.blocks
        && &bytes[80..84] == REPLACEMENT_TAG
        && bytes[84..88] == crc32c(&bytes[..84]).to_be_bytes()
    {
        true
    } else {
        return Err(Error::corruption(
            &path,
            80,
            "invalid segment replacement intent",
        ));
    };
    finish(directory, header, replacement)?;
    Ok(())
}

fn finish(directory: &Path, header: SegmentHeader, replacement: bool) -> Result<File, Error> {
    let file = if replacement {
        replace_segment(directory, header)?
    } else {
        shorten_segment(directory, header)?
    };
    for (id, path) in segment::committed(directory)? {
        if id > header.id {
            fs::remove_file(path)?;
        }
    }
    // The intent stays recoverable until the shortened header and every
    // deletion are durable. No caller may reuse the cut region before this.
    sync_directory(directory)?;
    fs::remove_file(directory.join(INTENT))?;
    sync_directory(directory)?;
    Ok(file)
}

fn replace_segment(directory: &Path, header: SegmentHeader) -> Result<File, Error> {
    let staged = directory.join(REPLACEMENT);
    let target = segment::path(directory, header.id);
    match File::open(&staged) {
        Ok(mut file) => {
            if segment::read_header(&mut file, &staged)? != header {
                return Err(Error::corruption(
                    &staged,
                    0,
                    "replacement does not match truncation intent",
                ));
            }
            fs::rename(&staged, &target)?;
            sync_directory(directory)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut file = segment::reopen(&target)?;
    if segment::read_header(&mut file, &target)? != header {
        return Err(Error::corruption(
            &target,
            0,
            "replacement segment is missing",
        ));
    }
    Ok(file)
}

fn shorten_segment(directory: &Path, header: SegmentHeader) -> Result<File, Error> {
    let path = segment::path(directory, header.id);
    let mut file = segment::reopen(&path)?;
    let old = segment::read_header(&mut file, &path)?;
    let already_cut = header.generation == old.generation;
    let valid_generation = if already_cut {
        header.durable_index == old.durable_index && header.write_offset == old.write_offset
    } else {
        old.generation.checked_add(1) == Some(header.generation)
    };
    if old.id != header.id
        || old.first_index != header.first_index
        || old.capacity != header.capacity
        || old.blocks != header.blocks
        || header.durable_index.saturating_add(1) < header.first_index
        || header.durable_index > old.durable_index
        || header.write_offset < SEGMENT_HEADER_BYTES
        || header.write_offset > old.write_offset
        || !valid_generation
    {
        return Err(Error::corruption(
            &path,
            0,
            "truncation intent does not match segment",
        ));
    }
    if !already_cut {
        let offset = header.generation % 2 * HEADER_SLOT_BYTES as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&encode_header_slot(header))?;
    }
    file.sync_data()?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use skiff_core::Entry;
    use tempfile::tempdir;

    use crate::{Config, FileStorage, Storage, WalCompression, wal_record_bytes};

    use super::*;

    #[test]
    fn reopens_an_interrupted_interior_block_cut_at_each_publication_step() {
        let entries: Vec<_> = (1..=600)
            .map(|index| Entry {
                index,
                term: 1,
                command: vec![3; 1024].into(),
            })
            .collect();
        let config = Config {
            segment_bytes: 16 * 1024,
            ..Config::default()
        };
        for state in 0..=2 {
            let directory = tempdir().unwrap();
            let path = directory.path();
            let mut storage =
                FileStorage::open_with_compression(path, config, WalCompression::Lz4).unwrap();
            storage.append_log(&entries).unwrap();
            storage.sync_log().unwrap();
            drop(storage);
            assert!(segment::committed(path).unwrap().len() > 1);
            let mut file = File::open(segment::path(path, 0)).unwrap();
            file.seek(SeekFrom::Start(SEGMENT_HEADER_BYTES)).unwrap();
            let mut bytes = [0; block::HEADER_BYTES];
            file.read_exact(&mut bytes).unwrap();
            let block = block::Header::decode(path, SEGMENT_HEADER_BYTES, &bytes).unwrap();
            let end = SEGMENT_HEADER_BYTES + block::HEADER_BYTES as u64 + u64::from(block.stored);
            let header = plan(path, 0, end, 3).unwrap();

            stage_block_cut(path, header, SEGMENT_HEADER_BYTES, 3).unwrap();
            if state >= 1 {
                write_intent(path, header, true).unwrap();
            }
            if state == 2 {
                replace_segment(path, header).unwrap();
            }

            let mut storage =
                FileStorage::open_with_compression(path, config, WalCompression::Lz4).unwrap();
            let kept = if state == 0 { entries.len() } else { 3 };
            assert_eq!(storage.recovered_state().unwrap().log, entries[..kept]);
            assert!(!path.join(INTENT).exists());
            assert!(!path.join(REPLACEMENT).exists());
            let replacement = Entry {
                index: 4,
                term: 2,
                command: vec![7; 100].into(),
            };
            if state == 0 {
                storage.replace_log_suffix(&replacement).unwrap();
            } else {
                storage
                    .append_log(std::slice::from_ref(&replacement))
                    .unwrap();
                storage.sync_log().unwrap();
            }
            drop(storage);
            let storage = FileStorage::open(path, config).unwrap();
            assert_eq!(
                storage.recovered_state().unwrap().log,
                [entries[..3].to_vec(), vec![replacement]].concat()
            );
        }
    }

    #[test]
    fn reopens_after_an_interrupted_cut_before_and_after_the_header_write() {
        let config = Config {
            segment_bytes: 16 * 1024,
            prepare_at_percent: 50,
        };
        let entries: Vec<_> = (1..=9)
            .map(|index| Entry {
                index,
                term: 1,
                command: vec![0; 3000].into(),
            })
            .collect();
        for already_shortened in [false, true] {
            let directory = tempdir().unwrap();
            let path = directory.path();
            {
                let mut storage = FileStorage::open(path, config).unwrap();
                storage.append_log(&entries).unwrap();
                storage.sync_log().unwrap();
            }
            let kept = &entries[..2];
            let offset = SEGMENT_HEADER_BYTES + 2 * u64::from(wal_record_bytes(3000).unwrap());
            let header = plan(path, 0, offset, 2).unwrap();
            write_intent(path, header, false).unwrap();
            if already_shortened {
                shorten_segment(path, header).unwrap();
                fs::remove_file(segment::path(path, header.id + 1)).unwrap();
                sync_directory(path).unwrap();
            }
            let replacement = Entry {
                index: 3,
                term: 2,
                command: vec![7; 100].into(),
            };
            {
                let mut storage = FileStorage::open(path, config).unwrap();
                assert_eq!(storage.recovered_state().unwrap().log, kept);
                assert!(!path.join(INTENT).exists());
                storage
                    .append_log(std::slice::from_ref(&replacement))
                    .unwrap();
                storage.sync_log().unwrap();
            }
            let storage = FileStorage::open(path, config).unwrap();
            assert_eq!(
                storage.recovered_state().unwrap().log,
                [kept, &[replacement]].concat()
            );
        }
    }
}
