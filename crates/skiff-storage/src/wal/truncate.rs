use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use super::format::{
    HEADER_SLOT_BYTES, SEGMENT_HEADER_BYTES, SEGMENT_HEADER_LEN, SegmentHeader,
    decode_segment_header, encode_header_slot,
};
use super::{root::Root, segment};
use crate::{
    Error,
    fs::{publish_file, sync_directory},
};

const INTENT: &str = "truncate.pending";
const PREP: &str = "truncate.prep";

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

pub(super) fn publish(
    directory: &Path,
    header: SegmentHeader,
    root: &mut Root,
) -> Result<File, Error> {
    validate_boundary(directory, header, *root)?;
    write_intent(directory, header)?;
    finish(directory, header, &segment::committed(directory)?, root)
}

fn write_intent(directory: &Path, header: SegmentHeader) -> Result<(), Error> {
    Ok(publish_file(
        directory,
        INTENT,
        PREP,
        &encode_header_slot(header),
    )?)
}

pub(super) fn resume(
    directory: &Path,
    root: Option<&mut Root>,
    paths: &[(u64, PathBuf)],
) -> Result<(), Error> {
    let path = directory.join(INTENT);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let root = root.ok_or_else(|| Error::corruption(directory, 0, "WAL root is missing"))?;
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
    if bytes[80..88].iter().any(|&byte| byte != 0) {
        return Err(Error::corruption(&path, 80, "invalid truncation intent"));
    }
    validate_boundary(directory, header, *root)?;
    // Replaying a plain cut can remove unsupported suffix segments before
    // recovery sees them. Check every selected header before changing any.
    if !paths.iter().any(|(id, _)| *id == root.first) {
        return Err(Error::corruption(
            directory,
            0,
            "WAL root's first segment is missing",
        ));
    }
    for (id, path) in paths {
        if (root.first..=root.active).contains(id) {
            segment::read_header(&mut File::open(path)?, path)?;
        }
    }
    finish(directory, header, paths, root)?;
    Ok(())
}

fn validate_boundary(directory: &Path, header: SegmentHeader, root: Root) -> Result<(), Error> {
    if !(root.first..=root.active).contains(&header.id)
        || root
            .snapshot_position()
            .is_some_and(|snapshot| header.durable_index < snapshot.index)
    {
        return Err(Error::corruption(
            &directory.join(INTENT),
            0,
            "truncation crosses the selected WAL boundary",
        ));
    }
    Ok(())
}

fn finish(
    directory: &Path,
    header: SegmentHeader,
    paths: &[(u64, PathBuf)],
    root: &mut Root,
) -> Result<File, Error> {
    let file = shorten_segment(directory, header)?;
    for (id, path) in paths {
        if *id > header.id {
            fs::remove_file(path)?;
        }
    }
    // This sync also persists the deletions. Leave the intent until recovery
    // can see the updated root without it.
    root.active = header.id;
    root.publish(directory)?;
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
        segment::write_header(&mut file, header)?;
    }
    file.sync_data()?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::{Seek, SeekFrom, Write};

    use crc32c::crc32c;
    use skiff_core::Entry;
    use tempfile::tempdir;

    use crate::{Config, FileStorage, SnapshotLog, Storage, wal_record_bytes};

    use super::*;

    #[test]
    fn unsupported_segments_and_intents_fail_without_changing_existing_files() {
        let entries: Vec<_> = (1..=9)
            .map(|index| Entry {
                index,
                term: 1,
                command: vec![3; 3000].into(),
            })
            .collect();
        let config = Config {
            segment_bytes: 16 * 1024,
            ..Config::default()
        };
        // An unsupported cut may have been staged, published, or renamed.
        // A plain pending cut can also be followed by an unsupported suffix.
        for (pending_version, staged) in [
            (None, true),
            (Some(3), true),
            (Some(3), false),
            (Some(2), false),
        ] {
            let directory = tempdir().unwrap();
            let path = directory.path();
            {
                let mut storage = FileStorage::open(path, config).unwrap();
                storage.append_log(&entries).unwrap();
                storage.sync_log().unwrap();
            }
            let offset = SEGMENT_HEADER_BYTES + u64::from(wal_record_bytes(3000).unwrap());
            let cut = plan(path, 0, offset, 1).unwrap();
            let unsupported = segment::path(path, u64::from(pending_version == Some(2)));
            let mut file = segment::reopen(&unsupported).unwrap();
            let header = if pending_version == Some(3) && !staged {
                cut
            } else {
                segment::read_header(&mut file, &unsupported).unwrap()
            };
            let slot = header.generation % 2 * HEADER_SLOT_BYTES as u64;
            file.seek(SeekFrom::Start(slot)).unwrap();
            file.write_all(&unsupported_slot(header)).unwrap();

            if staged {
                let mut image = vec![0; usize::try_from(config.segment_bytes).unwrap()];
                let slot = usize::try_from(cut.generation % 2).unwrap() * HEADER_SLOT_BYTES;
                image[slot..slot + HEADER_SLOT_BYTES].copy_from_slice(&unsupported_slot(cut));
                fs::write(path.join("truncate.segment.prep"), image).unwrap();
            }
            if pending_version == Some(3) {
                let mut intent = unsupported_slot(cut);
                intent[80..84].copy_from_slice(b"SKCP");
                let checksum = crc32c(&intent[..84]);
                intent[84..88].copy_from_slice(&checksum.to_be_bytes());
                fs::write(path.join(INTENT), intent).unwrap();
            } else if pending_version == Some(2) {
                write_intent(path, cut).unwrap();
            }

            let before = snapshot(path);
            assert!(matches!(
                FileStorage::open(path, config),
                Err(Error::Corruption {
                    detail: "unsupported WAL segment version",
                    ..
                })
            ));
            assert_eq!(snapshot(path), before);
        }
    }

    fn unsupported_slot(header: SegmentHeader) -> [u8; HEADER_SLOT_BYTES] {
        let mut slot = encode_header_slot(header);
        slot[8..12].copy_from_slice(&3_u32.to_be_bytes());
        let checksum = crc32c(&slot[..76]);
        slot[76..80].copy_from_slice(&checksum.to_be_bytes());
        slot
    }

    fn snapshot(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        fs::read_dir(directory)
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                let bytes = fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect()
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
                let stager = storage.snapshot_stager().unwrap();
                let image = stager.stage(entries[0].position(), |_| Ok(())).unwrap();
                storage.select_snapshot(image, SnapshotLog::Full).unwrap();
                assert!(matches!(
                    storage.replace_log_suffix(&entries[0]),
                    Err(Error::InvalidSuffixReplacement(1))
                ));
            }
            let kept = &entries[..2];
            let offset = SEGMENT_HEADER_BYTES + 2 * u64::from(wal_record_bytes(3000).unwrap());
            let header = plan(path, 0, offset, 2).unwrap();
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
                assert_eq!(storage.durable_index(), 2);
                assert_eq!(storage.entries(1..3).unwrap(), kept);
                assert!(!path.join(INTENT).exists());
                storage
                    .append_log(std::slice::from_ref(&replacement))
                    .unwrap();
                storage.sync_log().unwrap();
            }
            let storage = FileStorage::open(path, config).unwrap();
            assert_eq!(storage.durable_index(), 3);
            assert_eq!(
                storage.entries(1..4).unwrap(),
                [kept, &[replacement]].concat()
            );
            assert_eq!(
                storage.restore_snapshot(|_| Ok(())).unwrap(),
                Some((entries[0].position(), ()))
            );
        }
    }
}
