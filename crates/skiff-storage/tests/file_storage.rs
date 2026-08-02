use std::fs;

use skiff_core::{Entry, HardState, RecoveredState};
use skiff_storage::{Config, Error, FileStorage, Storage};
use tempfile::TempDir;

fn entry(index: u64) -> Entry {
    Entry {
        index,
        term: 2,
        command: vec![u8::try_from(index).unwrap()].into(),
    }
}

#[test]
fn facade_persists_and_recovers_both_stores() {
    let directory = TempDir::new().unwrap();
    let state = HardState {
        current_term: 2,
        voted_for: Some(1),
    };
    {
        let mut storage = FileStorage::open(directory.path(), Config::default()).unwrap();
        assert_eq!(storage.recovered_state(), RecoveredState::default());
        storage.persist_hard_state(state).unwrap();
        storage.append_log(&[entry(1), entry(2)]).unwrap();
        assert!(storage.recovered_state().log.is_empty());
        assert_eq!(storage.entries(1..3).unwrap(), vec![entry(1), entry(2)]);
        assert_eq!(storage.sync_log().unwrap(), 2);
    }
    assert_eq!(
        fs::read(directory.path().join("storage.manifest")).unwrap(),
        b"SKIFFSTORAGE\x01"
    );

    let storage = FileStorage::open(directory.path(), Config::default()).unwrap();
    assert_eq!(
        storage.recovered_state(),
        RecoveredState {
            hard_state: state,
            log: vec![entry(1), entry(2)],
        }
    );
    assert_eq!(storage.entry(2).unwrap(), Some(entry(2)));
    assert_eq!(storage.term(0).unwrap(), Some(0));
    assert_eq!(storage.term(2).unwrap(), Some(2));
}

#[test]
fn initialized_facade_rejects_deleted_wal_segments() {
    let directory = TempDir::new().unwrap();
    drop(FileStorage::open(directory.path(), Config::default()).unwrap());
    for entry in fs::read_dir(directory.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "wal") {
            fs::remove_file(path).unwrap();
        }
    }

    let error = match FileStorage::open(directory.path(), Config::default()) {
        Ok(_) => panic!("deleted WAL was silently recreated"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        Error::MissingWalSegments { directory: path } if path == directory.path()
    ));
    assert!(
        !directory
            .path()
            .join("segment-00000000000000000000.wal")
            .exists()
    );
}

#[test]
fn facade_discards_an_unsynced_log_suffix_on_reopen() {
    let directory = TempDir::new().unwrap();
    {
        let mut storage = FileStorage::open(directory.path(), Config::default()).unwrap();
        storage.append_log(&[entry(1)]).unwrap();
        storage.sync_log().unwrap();
        storage.append_log(&[entry(2)]).unwrap();
    }

    let storage = FileStorage::open(directory.path(), Config::default()).unwrap();
    assert_eq!(storage.recovered_state().log, vec![entry(1)]);
}
