use skiff_core::LeaderProgress;

fn new_progress() -> LeaderProgress {
    LeaderProgress::new(1, 2, [2, 3]).expect("valid three-voter cluster")
}

#[test]
fn leader_commits_after_one_follower_is_durable() {
    let mut progress = new_progress();
    assert!(progress.record_durable(1, 2, 10));
    assert!(progress.record_durable(2, 2, 10));

    assert_eq!(progress.advance_commit(|_| Some(2)), 10);
    assert_eq!(progress.durable_index(3), Some(0));
}

#[test]
fn leader_does_not_commit_without_a_durable_majority() {
    let mut progress = new_progress();
    assert!(progress.record_durable(2, 2, 10));
    assert!(progress.record_durable(3, 2, 10));

    assert_eq!(progress.advance_commit(|_| Some(2)), 10);

    let mut progress = new_progress();
    assert!(progress.record_durable(1, 2, 10));
    assert_eq!(progress.advance_commit(|_| Some(2)), 0);
}

#[test]
fn leader_only_advances_commit_through_a_current_term_entry() {
    let mut progress = new_progress();
    for node_id in [1, 2] {
        assert!(progress.record_durable(node_id, 2, 10));
    }
    assert_eq!(progress.advance_commit(|_| Some(1)), 0);

    for node_id in [1, 2] {
        assert!(progress.record_durable(node_id, 2, 11));
    }
    assert_eq!(
        progress.advance_commit(|index| Some(if index == 11 { 2 } else { 1 })),
        11
    );
}

#[test]
fn stale_and_unknown_responses_cannot_advance_progress() {
    let mut progress = new_progress();
    assert!(!progress.record_durable(2, 1, 10));
    assert!(!progress.record_durable(4, 2, 10));
    assert!(progress.record_durable(1, 2, 10));

    assert_eq!(progress.advance_commit(|_| Some(2)), 0);
    assert_eq!(progress.durable_index(2), Some(0));
}
