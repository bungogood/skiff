use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};

use skiff_core::HardState;
use skiff_storage::{Config, Error, HardStateStore, SegmentedWal};
use tempfile::TempDir;

fn state(current_term: u64, voted_for: Option<u32>) -> HardState {
    HardState {
        current_term,
        voted_for,
    }
}

#[test]
fn initializes_and_recovers_the_latest_generation() {
    let directory = TempDir::new().unwrap();
    {
        let mut store = HardStateStore::open(directory.path()).unwrap();
        assert_eq!(store.state(), HardState::default());
        assert_eq!(store.generation(), 0);
        assert_eq!(store.path().metadata().unwrap().len(), 8192);

        store.persist(state(1, Some(2))).unwrap();
        store.persist(state(2, None)).unwrap();
        assert_eq!(store.generation(), 2);
    }

    let store = HardStateStore::open(directory.path()).unwrap();
    assert_eq!(store.state(), state(2, None));
    assert_eq!(store.generation(), 2);
}

#[test]
fn idempotent_persist_does_not_publish_a_generation() {
    let directory = TempDir::new().unwrap();
    let mut store = HardStateStore::open(directory.path()).unwrap();
    store.persist(state(1, Some(2))).unwrap();
    assert_eq!(store.generation(), 1);

    store.persist(state(1, Some(2))).unwrap();
    assert_eq!(store.generation(), 1);
}

#[test]
fn enforces_term_and_same_term_vote_invariants() {
    let directory = TempDir::new().unwrap();
    let mut store = HardStateStore::open(directory.path()).unwrap();
    for invalid in [state(0, Some(2)), state(1, Some(0))] {
        let Err(Error::InvalidHardState(_)) = store.persist(invalid) else {
            panic!("expected an invalid vote to be rejected: {invalid:?}");
        };
    }

    store.persist(state(2, Some(2))).unwrap();
    for invalid in [state(1, Some(2)), state(2, Some(3)), state(2, None)] {
        let Err(Error::InvalidHardState(_)) = store.persist(invalid) else {
            panic!("expected an invalid state transition to be rejected: {invalid:?}");
        };
    }
    assert_eq!(store.state(), state(2, Some(2)));
    assert_eq!(store.generation(), 1);

    store.persist(state(3, None)).unwrap();
    store.persist(state(3, Some(3))).unwrap();
    assert_eq!(store.state(), state(3, Some(3)));
}

#[test]
fn recovers_the_latest_generation_when_one_copy_is_corrupt() {
    let directory = TempDir::new().unwrap();
    {
        let mut store = HardStateStore::open(directory.path()).unwrap();
        store.persist(state(1, Some(2))).unwrap();
        store.persist(state(2, None)).unwrap();
    }
    let path = directory.path().join("hard-state");
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(24)).unwrap();
    file.write_all(&[0xff]).unwrap();
    file.sync_data().unwrap();

    let store = HardStateStore::open(directory.path()).unwrap();
    assert_eq!(store.state(), state(2, None));
    assert_eq!(store.generation(), 2);
}

#[test]
fn ignores_a_partially_written_inactive_slot() {
    let directory = TempDir::new().unwrap();
    {
        let mut store = HardStateStore::open(directory.path()).unwrap();
        store.persist(state(1, Some(2))).unwrap();
    }
    let path = directory.path().join("hard-state");
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(4096 + 16)).unwrap();
    file.write_all(&2_u64.to_be_bytes()).unwrap();
    file.sync_data().unwrap();

    let store = HardStateStore::open(directory.path()).unwrap();
    assert_eq!(store.state(), state(1, Some(2)));
    assert_eq!(store.generation(), 1);
}

#[test]
fn accepts_a_complete_new_generation_if_the_second_copy_was_not_published() {
    let directory = TempDir::new().unwrap();
    let old_slot = {
        let mut store = HardStateStore::open(directory.path()).unwrap();
        store.persist(state(1, Some(2))).unwrap();
        std::fs::read(store.path()).unwrap()[..4096].to_vec()
    };
    {
        let mut store = HardStateStore::open(directory.path()).unwrap();
        store.persist(state(2, None)).unwrap();
    }
    let path = directory.path().join("hard-state");
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&old_slot).unwrap();
    file.sync_data().unwrap();

    let store = HardStateStore::open(directory.path()).unwrap();
    assert_eq!(store.state(), state(2, None));
    assert_eq!(store.generation(), 2);
}

#[test]
fn rejects_a_store_when_both_generations_are_corrupt() {
    let directory = TempDir::new().unwrap();
    {
        let _store = HardStateStore::open(directory.path()).unwrap();
    }
    let path = directory.path().join("hard-state");
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.write_all(&[0xff]).unwrap();
    file.seek(SeekFrom::Start(4096)).unwrap();
    file.write_all(&[0xff]).unwrap();
    file.sync_data().unwrap();

    let Err(Error::Corruption { .. }) = HardStateStore::open(directory.path()) else {
        panic!("expected recovery to reject two corrupt generations");
    };
}

#[test]
fn hard_state_and_wal_hold_the_same_exclusive_lock() {
    let directory = TempDir::new().unwrap();
    let config = Config {
        segment_bytes: 16 * 1024,
        ..Config::default()
    };
    {
        let _wal = SegmentedWal::open(directory.path(), config).unwrap();
        assert!(matches!(
            HardStateStore::open(directory.path()),
            Err(Error::Locked)
        ));
    }
    let _store = HardStateStore::open(directory.path()).unwrap();
    assert!(matches!(
        HardStateStore::open(directory.path()),
        Err(Error::Locked)
    ));
    assert!(matches!(
        SegmentedWal::open(directory.path(), config),
        Err(Error::Locked)
    ));
}
