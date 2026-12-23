use std::fs;

use skiff_core::{Effect, Entry, Event, HardState, Message, RecoveredState};
use skiff_storage::{Config, Error, FileStorage, PreparedLog, Storage};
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
        assert_eq!(
            storage.recovered_state().unwrap(),
            RecoveredState::default()
        );
        storage.persist_hard_state(state).unwrap();
        storage.append_log(&[entry(1), entry(2)]).unwrap();
        assert!(storage.recovered_state().unwrap().log.is_empty());
        assert!(storage.last_checkpoint_sync_ns().is_none());
        assert_eq!(storage.entries(1..3).unwrap(), vec![entry(1), entry(2)]);
        assert_eq!(storage.sync_log().unwrap(), 2);
        assert!(storage.last_checkpoint_sync_ns().is_some());
    }
    assert_eq!(
        fs::read(directory.path().join("storage.manifest")).unwrap(),
        b"SKIFFSTORAGE\x02"
    );

    let storage = FileStorage::open(directory.path(), Config::default()).unwrap();
    assert_eq!(
        storage.recovered_state().unwrap(),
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
fn initialized_facade_does_not_recreate_deleted_hard_state() {
    let directory = TempDir::new().unwrap();
    drop(FileStorage::open(directory.path(), Config::default()).unwrap());
    let hard_state = directory.path().join("hard-state");
    fs::remove_file(&hard_state).unwrap();

    let Err(Error::Corruption { path, .. }) =
        FileStorage::open(directory.path(), Config::default())
    else {
        panic!("an initialized store must not recover with a reset vote");
    };
    assert_eq!(path, hard_state);
    assert!(!hard_state.exists());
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
    let Error::MissingWalSegments { directory: path } = error else {
        panic!("expected missing WAL segments, got {error}");
    };
    assert_eq!(path, directory.path());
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
    assert_eq!(storage.recovered_state().unwrap().log, vec![entry(1)]);
}

#[test]
fn prepared_groups_recover_with_one_checkpoint_and_across_rotation() {
    let directory = TempDir::new().unwrap();
    let config = Config {
        // Four of these 40-byte records fit in the first segment.
        segment_bytes: 4096 + 4 * 40,
        prepare_at_percent: 75,
    };
    let mut batch = PreparedLog::default();
    {
        let mut storage = FileStorage::open(directory.path(), config).unwrap();
        for indexes in [1..2, 2..4] {
            batch.clear();
            for index in indexes {
                batch.push(entry(index)).unwrap();
            }
            storage.append_prepared_log(&batch).unwrap();
        }
        assert!(storage.recovered_state().unwrap().log.is_empty());
        assert_eq!(storage.sync_log().unwrap(), 3);
    }
    {
        let mut storage = FileStorage::open(directory.path(), config).unwrap();
        assert_eq!(
            storage.recovered_state().unwrap().log,
            (1..=3).map(entry).collect::<Vec<_>>()
        );
        batch.clear();
        for index in 4..=6 {
            batch.push(entry(index)).unwrap();
        }
        storage.append_prepared_log(&batch).unwrap();
        assert_eq!(storage.sync_log().unwrap(), 6);
        batch.clear();
        batch.push(entry(7)).unwrap();
        storage.append_prepared_log(&batch).unwrap();
    }
    let storage = FileStorage::open(directory.path(), config).unwrap();
    assert_eq!(
        storage.recovered_state().unwrap().log,
        (1..=6).map(entry).collect::<Vec<_>>()
    );
}

#[test]
fn replacing_a_suffix_across_segments_preserves_the_prefix_on_reopen() {
    let directory = TempDir::new().unwrap();
    let config = Config {
        segment_bytes: 16 * 1024,
        prepare_at_percent: 50,
    };
    let old: Vec<_> = (1..=10)
        .map(|index| Entry {
            command: vec![55; 3000].into(),
            ..entry(index)
        })
        .collect();
    let replacement = Entry {
        term: 3,
        command: vec![77; 9000].into(),
        ..entry(3)
    };
    let expected = [&old[..2], &[replacement.clone(), entry(4)]].concat();
    {
        let mut storage = FileStorage::open(directory.path(), config).unwrap();
        storage.append_log(&old).unwrap();
        storage.sync_log().unwrap();
        storage.replace_log_suffix(&replacement).unwrap();
        assert_eq!(storage.recovered_state().unwrap().log, expected[..3]);
        storage.append_log(&[entry(4)]).unwrap();
        storage.sync_log().unwrap();
    }
    let storage = FileStorage::open(directory.path(), config).unwrap();
    assert_eq!(storage.recovered_state().unwrap().log, expected);
}

#[test]
fn sparse_reads_follow_rewritten_offsets_and_segment_boundaries() {
    let directory = TempDir::new().unwrap();
    let config = Config {
        segment_bytes: 32 * 1024,
        prepare_at_percent: 75,
    };
    let mut expected: Vec<_> = (1..=1_100)
        .map(|index| Entry {
            index,
            term: 1,
            command: vec![u8::try_from(index % 251).unwrap(); usize::try_from(index % 40).unwrap()]
                .into(),
        })
        .collect();
    let mut storage = FileStorage::open(directory.path(), config).unwrap();
    storage.append_log(&expected).unwrap();
    assert_eq!(storage.entries(254..786).unwrap(), expected[253..785]);
    storage.sync_log().unwrap();
    let replacement = Entry {
        index: 513,
        term: 2,
        command: vec![7; 321].into(),
    };
    storage.replace_log_suffix(&replacement).unwrap();
    expected[512] = replacement;
    assert_eq!(storage.recovered_state().unwrap().log, expected[..513]);
    storage.append_log(&expected[513..]).unwrap();
    assert_eq!(storage.entries(507..1_101).unwrap(), expected[506..]);
    storage.sync_log().unwrap();
    drop(storage);

    let reopened = FileStorage::open(directory.path(), config).unwrap();
    assert_eq!(reopened.entries(254..1_101).unwrap(), expected[253..]);
}

#[test]
fn recovery_replays_cold_entries_in_batches_and_can_replace_a_cold_suffix() {
    let directory = TempDir::new().unwrap();
    let config = Config {
        segment_bytes: 32 * 1024,
        prepare_at_percent: 75,
    };
    let mut storage = FileStorage::open(directory.path(), config).unwrap();
    let state = HardState {
        current_term: 2,
        voted_for: None,
    };
    storage.persist_hard_state(state).unwrap();
    let entries: Vec<_> = (1..=3_000)
        .map(|index| Entry {
            index,
            term: 1,
            command: vec![7; 32].into(),
        })
        .collect();
    storage.append_log(&entries).unwrap();
    storage.sync_log().unwrap();
    drop(storage);
    let mut storage = FileStorage::open(directory.path(), config).unwrap();
    let mut node = storage.recover_node(2, [1, 3]).unwrap();
    assert_eq!(node.log(), &entries[2_999..]);
    assert!(node.take_history_read_stats().pages_loaded > 0);
    assert_eq!(node.take_history_read_stats().pages_loaded, 0);

    let announce = |previous, term, commit| Event::Received {
        from: 1,
        message: Message::AppendEntries {
            term: 2,
            prev_log_index: previous,
            prev_log_term: term,
            leader_commit: commit,
            entry: None,
        },
    };
    let apply = |effects: Vec<Effect>| {
        effects
            .into_iter()
            .find_map(|effect| {
                if let Effect::Apply(entries) = effect {
                    Some(entries)
                } else {
                    None
                }
            })
            .expect("commit produces application work")
    };
    let mut effects = node.step(announce(3_000, 1, 2_500));
    for batch in [0..1_024, 1_024..2_048, 2_048..2_500] {
        let start = batch.start;
        let end = batch.end;
        assert_eq!(apply(effects), entries[batch]);
        assert_eq!(node.applied_index(), start as u64);
        effects = node.step(Event::ApplicationCompleted(end as u64));
    }
    assert!(effects.is_empty());
    assert!(node.take_history_read_stats().pages_loaded > 0);

    let replacement = Entry {
        index: 2_600,
        term: 2,
        command: vec![8; 79].into(),
    };
    let effects = node.step(Event::Received {
        from: 1,
        message: Message::AppendEntries {
            term: 2,
            prev_log_index: 2_599,
            prev_log_term: 1,
            leader_commit: 2_500,
            entry: Some(replacement.clone()),
        },
    });
    let revision = effects
        .into_iter()
        .find_map(|effect| {
            if let Effect::ReplaceLogSuffix { revision, entry } = effect {
                assert_eq!(entry, replacement);
                Some(revision)
            } else {
                None
            }
        })
        .expect("conflicting cold entry can be replaced");
    storage.replace_log_suffix(&replacement).unwrap();
    node.step(Event::LogSuffixReplaced(revision));
    assert_eq!(node.log(), std::slice::from_ref(&replacement));
    let effects = node.step(announce(2_600, 2, 2_600));
    assert_eq!(
        apply(effects),
        [&entries[2_500..2_599], &[replacement]].concat()
    );
    fs::remove_file(directory.path().join("segment-00000000000000000000.wal")).unwrap();
    let effects = node.step(announce(1, 1, 0));
    let [Effect::HistoryReadFailed(_)] = effects.as_slice() else {
        panic!("an unreadable cold entry must not produce a reply or a write");
    };
}
