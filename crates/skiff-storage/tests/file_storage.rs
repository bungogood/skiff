use std::fs;
use std::os::unix::fs::FileExt;

use skiff_core::{
    Effect, Entry, Event, HardState, Message, Node, RecoveredState, RecoveryError, Write,
};
use skiff_storage::{Config, Error, FileStorage, Storage, VoterStorage, wal_record_bytes};
use tempfile::TempDir;

const SMALL_WAL: Config = Config {
    segment_bytes: 16 * 1024,
    prepare_at_percent: 75,
};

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
        let mut storage = FileStorage::open(directory.path(), SMALL_WAL).unwrap();
        assert_eq!(storage.hard_state(), HardState::default());
        storage.persist_hard_state(state).unwrap();
        storage.append_log(&[entry(1), entry(2)]).unwrap();
        assert_eq!(storage.durable_index(), 0);
        assert!(storage.last_checkpoint_sync_ns().is_none());
        assert_eq!(storage.entries(1..3).unwrap(), vec![entry(1), entry(2)]);
        assert_eq!(storage.sync_log().unwrap(), 2);
        assert!(storage.last_checkpoint_sync_ns().is_some());
    }
    assert_eq!(
        fs::read(directory.path().join("storage.manifest")).unwrap(),
        b"SKIFFSTORAGE\x07"
    );

    let storage = FileStorage::open(directory.path(), SMALL_WAL).unwrap();
    assert_eq!(storage.hard_state(), state);
    assert_eq!(storage.durable_index(), 2);
    assert_eq!(storage.entries(1..3).unwrap(), [entry(1), entry(2)]);
}

#[test]
fn initialized_facade_does_not_recreate_deleted_hard_state() {
    let directory = TempDir::new().unwrap();
    drop(FileStorage::open(directory.path(), SMALL_WAL).unwrap());
    let hard_state = directory.path().join("hard-state");
    fs::remove_file(&hard_state).unwrap();

    let Err(Error::Corruption { path, .. }) = FileStorage::open(directory.path(), SMALL_WAL) else {
        panic!("an initialized store must not recover with a reset vote");
    };
    assert_eq!(path, hard_state);
    assert!(!hard_state.exists());
}

#[test]
fn initialized_facade_rejects_deleted_wal_segments() {
    let directory = TempDir::new().unwrap();
    drop(FileStorage::open(directory.path(), SMALL_WAL).unwrap());
    for entry in fs::read_dir(directory.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "wal") {
            fs::remove_file(path).unwrap();
        }
    }

    let Err(error) = FileStorage::open(directory.path(), SMALL_WAL) else {
        panic!("deleted WAL was silently recreated");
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
fn voter_reopen_requires_bootstrap_and_matching_identity() {
    use VoterStorage::{Bootstrap, Reopen};

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("applications/kv");
    let open = |id, peers, app, mode| {
        FileStorage::open_voter(&path, SMALL_WAL, id, peers, app, 1452, mode)
    };

    assert!(open(1, [2, 3], "kv", Reopen).is_err());
    assert!(!path.exists());
    drop(open(1, [2, 3], "kv", Bootstrap).unwrap());
    assert!(open(1, [2, 3], "kv", Bootstrap).is_err());
    assert!(open(2, [1, 3], "kv", Reopen).is_err());
    assert!(open(1, [2, 4], "kv", Reopen).is_err());
    assert!(open(1, [2, 3], "other", Reopen).is_err());
    assert!(matches!(
        FileStorage::open_voter(&path, SMALL_WAL, 1, [2, 3], "kv", 512, Reopen),
        Err(Error::Corruption { detail, .. }) if detail.contains("cluster frame budget")
    ));
    drop(open(1, [3, 2], "kv", Reopen).unwrap());

    let root = path.join("wal.root");
    let mut corrupted = fs::read(&root).unwrap();
    *corrupted.last_mut().unwrap() ^= 1;
    fs::write(&root, corrupted).unwrap();
    assert!(matches!(
        open(1, [2, 3], "kv", Reopen),
        Err(Error::Corruption {
            detail: "invalid WAL root",
            ..
        })
    ));
    fs::remove_file(&root).unwrap();
    assert!(open(1, [2, 3], "kv", Reopen).is_err());
    assert!(!root.exists());
}

#[test]
fn voter_rejects_a_missing_newest_wal_segment() {
    let directory = TempDir::new().unwrap();
    let path = directory.path();
    let config = Config {
        segment_bytes: 4096 + 4 * 40,
        ..SMALL_WAL
    };
    let open = |mode| FileStorage::open_voter(path, config, 1, [2, 3], "kv", 1452, mode);
    let (mut storage, _) = open(VoterStorage::Bootstrap).unwrap();
    storage
        .persist_hard_state(HardState {
            current_term: 2,
            voted_for: Some(1),
        })
        .unwrap();
    let entries: Vec<_> = (1..=7).map(entry).collect();
    storage.append_log(&entries).unwrap();
    assert_eq!(storage.sync_log().unwrap(), 7);
    drop(storage);

    let missing = path.join("segment-00000000000000000001.wal");
    let saved = path.join("saved");
    fs::rename(&missing, &saved).unwrap();
    assert!(matches!(
        open(VoterStorage::Reopen),
        Err(Error::Corruption {
            detail: "WAL root's active segment is missing",
            ..
        })
    ));
    fs::rename(&saved, &missing).unwrap();
    let (storage, _) = open(VoterStorage::Reopen).unwrap();
    assert_eq!(storage.durable_index(), entries.len() as u64);
    assert_eq!(
        storage.entries(1..storage.durable_index() + 1).unwrap(),
        entries
    );
}

#[test]
fn log_batches_recover_with_one_checkpoint_and_across_rotation() {
    let directory = TempDir::new().unwrap();
    let config = Config {
        // Four of these 40-byte records fit in the first segment.
        segment_bytes: 4096 + 4 * 40,
        prepare_at_percent: 75,
    };
    let entries: Vec<_> = (1..=7).map(entry).collect();
    {
        let mut storage = FileStorage::open(directory.path(), config).unwrap();
        storage.append_log(&entries[..1]).unwrap();
        storage.append_log(&entries[1..3]).unwrap();
        assert_eq!(storage.durable_index(), 0);
        assert_eq!(storage.sync_log().unwrap(), 3);
    }
    {
        let mut storage = FileStorage::open(directory.path(), config).unwrap();
        assert_eq!(storage.durable_index(), 3);
        assert_eq!(storage.entries(1..4).unwrap(), entries[..3]);
        storage.append_log(&entries[3..6]).unwrap();
        assert_eq!(storage.sync_log().unwrap(), 6);
        storage.append_log(&entries[6..]).unwrap();
    }
    let storage = FileStorage::open(directory.path(), config).unwrap();
    assert_eq!(storage.durable_index(), 6);
    assert_eq!(storage.entries(1..7).unwrap(), entries[..6]);
}

#[test]
fn raft_validation_uses_only_the_physically_selected_checkpoint() {
    for torn in [false, true] {
        let directory = TempDir::new().unwrap();
        {
            let mut storage = FileStorage::open(directory.path(), SMALL_WAL).unwrap();
            storage
                .persist_hard_state(HardState {
                    current_term: 2,
                    voted_for: None,
                })
                .unwrap();
            storage.append_log(&[entry(1)]).unwrap();
            storage.sync_log().unwrap();
            let future = Entry {
                term: 3,
                ..entry(2)
            };
            storage.append_log(&[future, entry(3)]).unwrap();
            storage.sync_log().unwrap();
        }
        if torn {
            // Damage entry three, after the scan already saw entry two's invalid term.
            let file = fs::OpenOptions::new()
                .write(true)
                .open(directory.path().join("segment-00000000000000000000.wal"))
                .unwrap();
            let offset = 4096 + 2 * u64::from(wal_record_bytes(1).unwrap());
            assert_eq!(file.write_at(&[0], offset).unwrap(), 1);
            file.sync_data().unwrap();
            let (storage, node) =
                FileStorage::open_node(directory.path(), SMALL_WAL, 1, [2, 3]).unwrap();
            assert_eq!(node.log(), &[entry(1)]);
            assert_eq!(node.durable_index(), 1);
            assert_eq!(storage.durable_index(), 1);
            assert_eq!(storage.entries(1..2).unwrap(), [entry(1)]);
            assert_eq!(node.take_history_read_stats().pages_loaded, 0);
        } else {
            // Valid checksum bytes must not make the future term acceptable,
            // or cause fallback to an older, semantically valid checkpoint.
            let segment = directory.path().join("segment-00000000000000000000.wal");
            let before = fs::read(&segment).unwrap();
            let Err(Error::Recovery(RecoveryError::EntryTermAfterHardState {
                index: 2,
                entry_term: 3,
                current_term: 2,
            })) = FileStorage::open_node(directory.path(), SMALL_WAL, 1, [2, 3])
            else {
                panic!("a valid checkpoint with an invalid Raft term must fail recovery");
            };
            assert_eq!(fs::read(segment).unwrap(), before);
        }
    }
}

#[test]
fn recovery_rejects_decreasing_terms_across_segments() {
    let directory = TempDir::new().unwrap();
    let hard_state = HardState {
        current_term: 2,
        voted_for: None,
    };
    let log = vec![
        Entry {
            index: 1,
            term: 2,
            command: vec![0; 8192].into(),
        },
        Entry {
            index: 2,
            term: 1,
            command: vec![0; 8192].into(),
        },
    ];
    let expected = RecoveryError::EntryTermRegressed {
        index: 2,
        entry_term: 1,
        previous_term: 2,
    };
    let mut storage = FileStorage::open(directory.path(), SMALL_WAL).unwrap();
    storage.persist_hard_state(hard_state).unwrap();
    storage.append_log(&log).unwrap();
    storage.sync_log().unwrap();
    drop(storage);

    assert_eq!(
        Node::recover(1, [2, 3], RecoveredState { hard_state, log }).unwrap_err(),
        expected,
    );
    let Err(Error::Recovery(actual)) =
        FileStorage::open_node(directory.path(), SMALL_WAL, 1, [2, 3])
    else {
        panic!("recovery accepted a decreasing entry term");
    };
    assert_eq!(actual, expected);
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
        assert_eq!(storage.durable_index(), 3);
        assert_eq!(storage.entries(1..4).unwrap(), expected[..3]);
        storage.append_log(&[entry(4)]).unwrap();
        storage.sync_log().unwrap();
    }
    let storage = FileStorage::open(directory.path(), config).unwrap();
    assert_eq!(storage.durable_index(), 4);
    assert_eq!(storage.entries(1..5).unwrap(), expected);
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
    assert_eq!(storage.durable_index(), 513);
    assert_eq!(storage.entries(1..514).unwrap(), expected[..513]);
    storage.append_log(&expected[513..]).unwrap();
    assert_eq!(storage.entries(507..1_101).unwrap(), expected[506..]);
    storage.sync_log().unwrap();
    drop(storage);

    let reopened = FileStorage::open(directory.path(), config).unwrap();
    assert_eq!(reopened.entries(254..1_101).unwrap(), expected[253..]);
}

#[test]
fn cold_replication_limits_the_first_window_without_reading_distant_pages() {
    let directory = TempDir::new().unwrap();
    let mut storage = FileStorage::open(directory.path(), SMALL_WAL).unwrap();
    storage
        .persist_hard_state(HardState {
            current_term: 1,
            voted_for: None,
        })
        .unwrap();
    let entries: Vec<_> = (1..=3_000)
        .map(|index| Entry {
            index,
            term: 1,
            command: vec![7; 32 + (index % 11) as usize].into(),
        })
        .collect();
    storage.append_log(&entries).unwrap();
    storage.sync_log().unwrap();
    drop(storage);
    let (mut storage, node) =
        FileStorage::open_node(directory.path(), SMALL_WAL, 1, [2, 3]).unwrap();
    let budget: u64 = entries[..3].iter().map(Entry::replication_bytes).sum();
    let mut node = node
        .with_replication_window(3_000.try_into().unwrap())
        .with_replication_window_bytes(budget.try_into().unwrap());
    let [Effect::Persist(Write::HardState(state))] = node.step(Event::Campaign)[..] else {
        panic!("campaign must persist the new term and vote");
    };
    storage.persist_hard_state(state).unwrap();
    node.step(Event::HardStatePersisted(state));
    node.step(Event::Received {
        from: 2,
        message: Message::VoteResponse {
            term: state.current_term,
            granted: true,
        },
    });
    let _ = node.take_history_read_stats();

    let sent = node.step(Event::Received {
        from: 2,
        message: Message::AppendResponse {
            term: state.current_term,
            accepted: false,
            match_index: 0,
            retry_index: 1,
        },
    });
    let indexes: Vec<_> = sent
        .into_iter()
        .filter_map(|effect| {
            if let Effect::SendAppend {
                route: skiff_core::AppendRoute::Peer(2),
                message:
                    Message::AppendEntries {
                        entry: Some(entry), ..
                    },
            } = effect
            {
                Some(entry.index)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(indexes, [1, 2, 3]);
    assert_eq!(node.take_history_read_stats().pages_loaded, 1);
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
    let (mut storage, mut node) =
        FileStorage::open_node(directory.path(), config, 2, [1, 3]).unwrap();
    assert_eq!(node.log(), &entries[2_999..]);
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
    let mut effects = node.step(announce(3_000, 1, 2_500));
    let mut scratch = Vec::new();
    for batch in [0..1_024, 1_024..2_048, 2_048..2_500] {
        let start = batch.start;
        let end = batch.end;
        let (after, through) = apply_range(effects);
        assert_eq!((after, through), (start as u64, end as u64));
        assert_eq!(
            node.application_entries(after, through, &mut scratch)
                .unwrap(),
            &entries[batch]
        );
        assert_eq!(node.applied_index(), start as u64);
        assert_eq!(
            node.step(Event::ApplicationCompleted(end as u64)),
            [] as [Effect; 0]
        );
        effects = node.step(Event::ResumeApplication);
    }
    assert_eq!(effects, [] as [Effect; 0]);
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
            if let Effect::Persist(Write::ReplaceSuffix(revision, entry)) = effect {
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
    let (after, through) = apply_range(node.step(announce(2_600, 2, 2_600)));
    assert_eq!((after, through), (2_500, 2_600));
    let applied = node
        .application_entries(after, through, &mut scratch)
        .unwrap();
    assert_eq!(&applied[..99], &entries[2_500..2_599]);
    assert_eq!(&applied[99..], std::slice::from_ref(&replacement));
    fs::remove_file(directory.path().join("segment-00000000000000000000.wal")).unwrap();
    let effects = node.step(announce(1, 1, 0));
    let [Effect::HistoryReadFailed(_)] = effects.as_slice() else {
        panic!("an unreadable cold entry must not produce a reply or a write");
    };
}

fn apply_range(effects: Vec<Effect>) -> (u64, u64) {
    effects
        .into_iter()
        .find_map(|effect| match effect {
            Effect::Apply { after, through } => Some((after, through)),
            _ => None,
        })
        .expect("commit produces application work")
}
