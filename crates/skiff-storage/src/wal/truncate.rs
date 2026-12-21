use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use skiff_core::Entry;

use crate::{Error, fs::sync_directory};

use super::format::{
    HEADER_SLOT_BYTES, SEGMENT_HEADER_BYTES, SEGMENT_HEADER_LEN, SegmentHeader,
    decode_segment_header, encode_header_slot, record_len,
};
use super::segment;

const INTENT: &str = "truncate.pending";
const PREP: &str = "truncate.prep";

pub(super) fn plan(directory: &Path, retained: &[Entry]) -> Result<SegmentHeader, Error> {
    let keep = retained.last().map_or(0, |entry| entry.index);
    let mut segments = segment::committed(directory)?;
    segments.sort_unstable_by_key(|(id, _)| *id);
    for (id, path) in segments.into_iter().rev() {
        let header = segment::read_header(&mut File::open(&path)?, &path)?;
        if header.id != id {
            return Err(Error::corruption(
                &path,
                0,
                "segment ID does not match filename",
            ));
        }
        let before_segment = header
            .first_index
            .checked_sub(1)
            .ok_or_else(|| Error::corruption(&path, 0, "segment starts at index zero"))?;
        if before_segment > keep {
            continue;
        }
        let start = usize::try_from(before_segment)
            .map_err(|_| Error::InvalidSuffixReplacement(keep + 1))?;
        let write_offset = retained[start..]
            .iter()
            .try_fold(SEGMENT_HEADER_BYTES, |offset, entry| {
                Ok::<_, Error>(offset + u64::from(record_len(entry)?))
            })?;
        if keep > header.durable_index || write_offset > header.write_offset {
            return Err(Error::corruption(
                &path,
                0,
                "truncation exceeds segment prefix",
            ));
        }
        return Ok(SegmentHeader {
            durable_index: keep,
            write_offset,
            batch_start: write_offset,
            batch_crc: 0,
            generation: header.generation.checked_add(1).ok_or_else(|| {
                Error::corruption(&path, 0, "segment header generation is exhausted")
            })?,
            ..header
        });
    }
    Err(Error::InvalidSuffixReplacement(keep + 1))
}

pub(super) fn publish(directory: &Path, header: SegmentHeader) -> Result<File, Error> {
    write_intent(directory, header)?;
    finish(directory, header)
}

fn write_intent(directory: &Path, header: SegmentHeader) -> Result<(), Error> {
    let prep = directory.join(PREP);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&prep)?;
    file.write_all(&encode_header_slot(header))?;
    file.sync_all()?;
    fs::rename(prep, directory.join(INTENT))?;
    sync_directory(directory)?;
    Ok(())
}

pub(super) fn resume(directory: &Path) -> Result<(), Error> {
    let path = directory.join(INTENT);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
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
    finish(directory, header)?;
    Ok(())
}

fn finish(directory: &Path, header: SegmentHeader) -> Result<File, Error> {
    let file = shorten_segment(directory, header)?;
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
    use tempfile::tempdir;

    use crate::{Config, FileStorage, Storage};

    use super::*;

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
            let header = plan(path, kept).unwrap();
            write_intent(path, header).unwrap();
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
                assert_eq!(storage.recovered_state().log, kept);
                assert!(!path.join(INTENT).exists());
                storage
                    .append_log(std::slice::from_ref(&replacement))
                    .unwrap();
                storage.sync_log().unwrap();
            }
            let storage = FileStorage::open(path, config).unwrap();
            assert_eq!(
                storage.recovered_state().log,
                [kept, &[replacement]].concat()
            );
        }
    }
}
