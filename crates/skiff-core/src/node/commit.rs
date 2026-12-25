use crate::{LogIndex, Term};

pub(super) fn leader_commit_candidate(
    local_durable: LogIndex,
    quorum_durable: LogIndex,
) -> LogIndex {
    // A remote majority can finish before the leader's writer.
    local_durable.min(quorum_durable)
}

pub(super) fn leader_commit_index(
    previous: LogIndex,
    candidate: LogIndex,
    candidate_term: Option<Term>,
    current_term: Term,
) -> LogIndex {
    if let Some(term) = candidate_term
        && term == current_term
    {
        return previous.max(candidate);
    }
    previous
}

pub(super) fn follower_commit_index(
    previous: LogIndex,
    requested: LogIndex,
    durable: LogIndex,
    matched: LogIndex,
) -> LogIndex {
    let candidate = requested.min(durable).min(matched);
    previous.max(candidate)
}
