use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};

use skiff_core::Entry;
use skiff_storage::{Config, Error, SegmentedWal};
use tempfile::TempDir;

fn config() -> Config {
    Config {
        segment_bytes: 16 * 1024,
        prepare_at_percent: 50,
    }
}

fn entry(index: u64, bytes: usize) -> Entry {
    Entry {
        index,
        term: 7,
        command: vec![u8::try_from(index).unwrap(); bytes].into(),
    }
}

#[test]
fn recovers_synced_entries_in_order() {
    let directory = TempDir::new().unwrap();
    {
        let (mut wal, recovered) = SegmentedWal::open(directory.path(), config()).unwrap();
        assert!(recovered.is_empty());
        wal.append_batch(&[entry(1, 100), entry(2, 200)]).unwrap();
        assert_eq!(wal.sync().unwrap(), 2);
    }

    let (wal, recovered) = SegmentedWal::open(directory.path(), config()).unwrap();
    assert_eq!(recovered, vec![entry(1, 100), entry(2, 200)]);
    assert_eq!(wal.last_index(), 2);
    assert_eq!(wal.durable_index(), 2);
}

#[test]
fn discards_written_but_unsynced_tail() {
    let directory = TempDir::new().unwrap();
    {
        let (mut wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();
        wal.append_batch(&[entry(1, 100), entry(2, 100)]).unwrap();
        assert_eq!(wal.durable_index(), 0);
    }

    let (mut wal, recovered) = SegmentedWal::open(directory.path(), config()).unwrap();
    assert!(recovered.is_empty());
    assert_eq!(wal.last_index(), 0);
    wal.append_batch(&[entry(1, 50)]).unwrap();
    wal.sync().unwrap();
}

#[test]
fn segment_is_preallocated_to_configured_size() {
    let directory = TempDir::new().unwrap();
    let (_wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();
    let path = directory.path().join("segment-00000000000000000000.wal");

    assert_eq!(path.metadata().unwrap().len(), config().segment_bytes);
}

#[test]
fn rotates_small_segments_and_recovers_across_them() {
    let directory = TempDir::new().unwrap();
    let expected: Vec<_> = (1..=12).map(|index| entry(index, 1_500)).collect();
    {
        let (mut wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();
        wal.append_batch(&expected).unwrap();
        wal.sync().unwrap();
        assert!(wal.stats().rotations >= 1);
    }

    let (_, recovered) = SegmentedWal::open(directory.path(), config()).unwrap();
    assert_eq!(recovered, expected);
}

#[test]
fn rejects_non_contiguous_batches() {
    let directory = TempDir::new().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();

    let error = wal.append_batch(&[entry(2, 16)]).unwrap_err();
    assert!(matches!(
        error,
        Error::NonContiguous {
            expected: 1,
            actual: 2
        }
    ));
}

#[test]
fn rejects_oversized_batch_before_appending_its_prefix() {
    let directory = TempDir::new().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();

    let error = wal
        .append_batch(&[entry(1, 16), entry(2, 20 * 1024)])
        .unwrap_err();
    assert!(matches!(error, Error::RecordTooLarge { index: 2 }));
    assert_eq!(wal.last_index(), 0);
    assert_eq!(wal.durable_index(), 0);
}

#[test]
fn rejects_a_second_writer_for_the_same_directory() {
    let directory = TempDir::new().unwrap();
    let (_wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();

    assert!(matches!(
        SegmentedWal::open(directory.path(), config()),
        Err(Error::Locked)
    ));
}

#[test]
fn detects_committed_record_corruption() {
    let directory = TempDir::new().unwrap();
    {
        let (mut wal, _) = SegmentedWal::open(directory.path(), config()).unwrap();
        wal.append_batch(&[entry(1, 100)]).unwrap();
        wal.sync().unwrap();
    }
    let path = directory.path().join("segment-00000000000000000000.wal");
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(4096 + 40)).unwrap();
    file.write_all(&[0xff]).unwrap();
    file.sync_data().unwrap();

    assert!(matches!(
        SegmentedWal::open(directory.path(), config()),
        Err(Error::Corruption { .. })
    ));
}
