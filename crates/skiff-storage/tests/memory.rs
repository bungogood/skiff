use skiff_core::{Entry, HardState, RecoveredState};
use skiff_storage::{Error, MemoryStorage, Storage};

fn entry(index: u64) -> Entry {
    Entry {
        index,
        term: 1,
        command: vec![u8::try_from(index).unwrap()].into(),
    }
}

#[test]
fn append_and_sync_have_distinct_durability() {
    let mut storage = MemoryStorage::default();
    storage.append_log(&[entry(1), entry(2)]).unwrap();

    assert_eq!(storage.recovered_state().unwrap().log, [] as [Entry; 0]);
    assert_eq!(storage.entries(1..3).unwrap(), vec![entry(1), entry(2)]);
    assert_eq!(storage.term(2).unwrap(), Some(1));
    assert_eq!(storage.sync_log().unwrap(), 2);
    assert_eq!(
        storage.recovered_state().unwrap().log,
        vec![entry(1), entry(2)]
    );
}

#[test]
fn restart_discards_only_the_unsynced_suffix() {
    let mut storage = MemoryStorage::default();
    storage.append_log(&[entry(1)]).unwrap();
    storage.sync_log().unwrap();
    storage.append_log(&[entry(2)]).unwrap();
    assert_eq!(storage.entries(1..3).unwrap(), [entry(1), entry(2)]);
    assert_eq!(storage.entries(3..3).unwrap(), [] as [Entry; 0]);

    let storage = storage.restart();
    assert_eq!(storage.recovered_state().unwrap().log, vec![entry(1)]);
    assert_eq!(storage.entries(1..2).unwrap(), vec![entry(1)]);
    assert_eq!(storage.entries(2..2).unwrap(), [] as [Entry; 0]);
    assert!(storage.entries(2..3).is_err());
}

#[test]
fn invalid_batch_is_rejected_without_appending_its_prefix() {
    let mut storage = MemoryStorage::default();
    let Err(Error::NonContiguous {
        expected: 2,
        actual: 3,
    }) = storage.append_log(&[entry(1), entry(3)])
    else {
        panic!("expected a gap at index 2");
    };
    assert_eq!(storage.recovered_state().unwrap().log, [] as [Entry; 0]);
    assert_eq!(storage.entry(1).unwrap(), None);
}

#[test]
fn hard_state_matches_file_store_transition_rules() {
    let mut storage = MemoryStorage::default();
    storage
        .persist_hard_state(HardState {
            current_term: 2,
            voted_for: Some(1),
        })
        .unwrap();
    assert_eq!(
        storage.recovered_state().unwrap().hard_state.current_term,
        2
    );

    let Err(Error::InvalidHardState(_)) = storage.persist_hard_state(HardState {
        current_term: 2,
        voted_for: Some(2),
    }) else {
        panic!("expected a same-term vote change to fail");
    };
}

#[test]
fn constructs_from_the_core_recovery_model() {
    let recovered = RecoveredState {
        hard_state: HardState {
            current_term: 1,
            voted_for: Some(2),
        },
        log: vec![entry(1)],
    };

    let storage = MemoryStorage::from_recovered(recovered.clone()).unwrap();
    assert_eq!(storage.recovered_state().unwrap(), recovered);
}
