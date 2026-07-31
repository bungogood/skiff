use skiff_core::{Effect, Entry, Event, Follower, Message};

fn entry(index: u64) -> Entry {
    Entry {
        index,
        term: 1,
        command: vec![u8::try_from(index).unwrap(); 32],
    }
}

fn append(entries: Vec<Entry>, leader_commit: u64) -> Message {
    let prev_log_index = entries.first().map_or(0, |entry| entry.index - 1);
    Message::AppendRequest {
        leader_id: 1,
        term: 1,
        prev_log_index,
        prev_log_term: u64::from(prev_log_index != 0),
        leader_commit,
        entries,
    }
}

#[test]
fn follower_never_acknowledges_before_durability() {
    let mut follower = Follower::new(2);
    let effects = follower.step(Event::Message(append(vec![entry(1)], 0)));
    assert_eq!(effects, vec![Effect::Persist(vec![entry(1)])]);

    let effects = follower.step(Event::Durable(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Send {
            message: Message::AppendResponse {
                match_index: 1,
                accepted: true,
                ..
            },
            ..
        }]
    ));
}

#[test]
fn durable_commit_applies_entries_once_in_order() {
    let mut follower = Follower::new(2);
    follower.step(Event::Message(append(
        vec![entry(1), entry(2), entry(3)],
        3,
    )));

    let effects = follower.step(Event::Durable(3));
    assert!(matches!(
        effects.last(),
        Some(Effect::Apply(entries)) if entries == &vec![entry(1), entry(2), entry(3)]
    ));
    assert_eq!(follower.commit_index(), 3);
    assert_eq!(follower.applied_index(), 3);

    assert!(follower.step(Event::Durable(3)).is_empty());
}

#[test]
fn predecessor_gap_is_rejected_deterministically() {
    let mut follower = Follower::new(2);
    let effects = follower.step(Event::Message(Message::AppendRequest {
        leader_id: 1,
        term: 1,
        prev_log_index: 4,
        prev_log_term: 1,
        leader_commit: 0,
        entries: vec![entry(5)],
    }));

    assert!(matches!(
        effects.as_slice(),
        [Effect::Send {
            message: Message::AppendResponse {
                accepted: false,
                next_index: 1,
                ..
            },
            ..
        }]
    ));
}

#[test]
fn retransmission_of_durable_entry_is_idempotent() {
    let mut follower = Follower::new(2);
    follower.step(Event::Message(append(vec![entry(1)], 0)));
    follower.step(Event::Durable(1));

    let effects = follower.step(Event::Message(append(vec![entry(1)], 1)));
    assert_eq!(effects.len(), 2);
    assert!(matches!(effects[0], Effect::Send { .. }));
    assert!(matches!(&effects[1], Effect::Apply(entries) if entries == &vec![entry(1)]));
}

#[test]
fn conflicting_retained_entry_is_rejected_without_truncation() {
    let mut follower = Follower::new(2);
    follower.step(Event::Message(append(vec![entry(1)], 0)));
    follower.step(Event::Durable(1));
    let conflict = Entry {
        index: 1,
        term: 2,
        command: b"different".to_vec(),
    };

    let effects = follower.step(Event::Message(Message::AppendRequest {
        leader_id: 3,
        term: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: vec![conflict],
    }));

    assert!(matches!(
        effects.as_slice(),
        [Effect::Send {
            message: Message::AppendResponse {
                accepted: false,
                next_index: 1,
                ..
            },
            ..
        }]
    ));
    assert_eq!(follower.last_log_index(), 1);
    assert_eq!(follower.durable_index(), 1);
}

#[test]
fn shorter_new_leader_match_cannot_commit_old_durable_suffix() {
    let mut follower = Follower::new(2);
    follower.step(Event::Message(append((1..=10).map(entry).collect(), 0)));
    follower.step(Event::Durable(10));

    let effects = follower.step(Event::Message(Message::AppendRequest {
        leader_id: 3,
        term: 2,
        prev_log_index: 5,
        prev_log_term: 1,
        leader_commit: 10,
        entries: Vec::new(),
    }));

    assert!(matches!(
        effects.as_slice(),
        [Effect::Send {
            message: Message::AppendResponse {
                match_index: 5,
                accepted: true,
                ..
            },
            ..
        }, Effect::Apply(entries)] if entries == &(1..=5).map(entry).collect::<Vec<_>>()
    ));
    assert_eq!(follower.commit_index(), 5);
    assert_eq!(follower.applied_index(), 5);
}

#[test]
fn delayed_ack_reports_only_its_request_prefix() {
    let mut follower = Follower::new(2);
    follower.step(Event::Message(append(vec![entry(1)], 0)));
    follower.step(Event::Message(append(vec![entry(2)], 0)));

    let effects = follower.step(Event::Durable(2));
    let matches: Vec<_> = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Send {
                message: Message::AppendResponse { match_index, .. },
                ..
            } => Some(*match_index),
            _ => None,
        })
        .collect();
    assert_eq!(matches, vec![1, 2]);
}

#[test]
fn duplicate_before_durability_does_not_duplicate_pending_ack() {
    let mut follower = Follower::new(2);
    let request = append(vec![entry(1)], 0);
    assert!(matches!(
        follower.step(Event::Message(request.clone())).as_slice(),
        [Effect::Persist(_)]
    ));
    assert!(follower.step(Event::Message(request)).is_empty());

    let effects = follower.step(Event::Durable(1));
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect, Effect::Send { .. }))
            .count(),
        1
    );
}
