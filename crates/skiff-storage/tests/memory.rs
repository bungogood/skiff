use skiff_core::{Entry, HardState};
use skiff_storage::{Error, HardStateStorage, LogStore, MemoryStorage};

fn entry(index: u64) -> Entry {
    Entry {
        index,
        term: 1,
        command: vec![u8::try_from(index).unwrap()],
    }
}

#[test]
fn append_and_sync_have_distinct_durability() {
    let mut storage = MemoryStorage::default();
    storage.append_batch(&[entry(1), entry(2)]).unwrap();

    assert_eq!(storage.last_index(), 2);
    assert_eq!(storage.durable_index(), 0);
    assert_eq!(storage.sync().unwrap(), 2);
    assert_eq!(storage.durable_index(), 2);
}

#[test]
fn restart_discards_only_the_unsynced_suffix() {
    let mut storage = MemoryStorage::default();
    storage.append_batch(&[entry(1)]).unwrap();
    storage.sync().unwrap();
    storage.append_batch(&[entry(2)]).unwrap();

    let storage = storage.restart();
    assert_eq!(storage.last_index(), 1);
    assert_eq!(storage.durable_index(), 1);
    assert_eq!(
        storage.entries().cloned().collect::<Vec<_>>(),
        vec![entry(1)]
    );
}

#[test]
fn invalid_batch_is_rejected_without_appending_its_prefix() {
    let mut storage = MemoryStorage::default();
    assert!(matches!(
        storage.append_batch(&[entry(1), entry(3)]),
        Err(Error::NonContiguous {
            expected: 2,
            actual: 3
        })
    ));
    assert_eq!(storage.last_index(), 0);
}

#[test]
fn hard_state_matches_file_store_transition_rules() {
    let mut storage = MemoryStorage::default();
    storage
        .persist(HardState {
            current_term: 2,
            voted_for: Some(1),
        })
        .unwrap();
    assert_eq!(storage.generation(), 1);

    assert!(matches!(
        storage.persist(HardState {
            current_term: 2,
            voted_for: Some(2),
        }),
        Err(Error::InvalidHardState(_))
    ));
}
