use crate::{Effect, Entry, Event, LogIndex, Message, NodeId, Term};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PendingAck {
    leader_id: NodeId,
    through: LogIndex,
}

#[derive(Debug)]
pub struct Follower {
    id: NodeId,
    current_term: Term,
    log: Vec<Entry>,
    durable_index: LogIndex,
    commit_index: LogIndex,
    applied_index: LogIndex,
    requested_commit: LogIndex,
    matched_leader: Option<(NodeId, Term)>,
    matched_index: LogIndex,
    pending_acks: Vec<PendingAck>,
}

impl Follower {
    #[must_use]
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            current_term: 0,
            log: Vec::new(),
            durable_index: 0,
            commit_index: 0,
            applied_index: 0,
            requested_commit: 0,
            matched_leader: None,
            matched_index: 0,
            pending_acks: Vec::new(),
        }
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.durable_index
    }

    #[must_use]
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    #[must_use]
    pub fn applied_index(&self) -> LogIndex {
        self.applied_index
    }

    #[must_use]
    pub fn last_log_index(&self) -> LogIndex {
        self.log.last().map_or(0, |entry| entry.index)
    }

    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        match event {
            Event::Message(message) => self.handle_message(message),
            Event::Durable(index) => self.handle_durable(index),
        }
    }

    fn handle_message(&mut self, message: Message) -> Vec<Effect> {
        let Message::AppendRequest {
            leader_id,
            term,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entries,
        } = message
        else {
            return Vec::new();
        };

        if term < self.current_term {
            return vec![self.response(leader_id, false, 0, self.last_log_index() + 1)];
        }
        self.current_term = term;
        if self.term_at(prev_log_index) != Some(prev_log_term) {
            return vec![self.response(leader_id, false, 0, self.last_log_index() + 1)];
        }
        if !entries_are_contiguous(prev_log_index, &entries) {
            return vec![self.response(leader_id, false, 0, self.last_log_index() + 1)];
        }

        if let Some(conflict) = entries.iter().find(|incoming| {
            self.entry_at(incoming.index)
                .is_some_and(|retained| retained != *incoming)
        }) {
            return vec![self.response(leader_id, false, 0, conflict.index)];
        }
        let first_new = entries
            .iter()
            .position(|incoming| incoming.index > self.last_log_index())
            .unwrap_or(entries.len());
        let new_entries = entries[first_new..].to_vec();
        self.log.extend(new_entries.iter().cloned());

        let through = entries.last().map_or(prev_log_index, |entry| entry.index);
        let leader = (leader_id, term);
        if self.matched_leader == Some(leader) {
            self.matched_index = self.matched_index.max(through);
            self.requested_commit = self.requested_commit.max(leader_commit);
        } else {
            self.matched_leader = Some(leader);
            self.matched_index = through;
            self.requested_commit = leader_commit;
        }
        if through <= self.durable_index {
            let mut effects = vec![self.response(leader_id, true, through, through + 1)];
            effects.extend(self.advance_commit());
            return effects;
        }

        let pending = PendingAck { leader_id, through };
        if !self.pending_acks.contains(&pending) {
            self.pending_acks.push(pending);
        }
        if new_entries.is_empty() {
            Vec::new()
        } else {
            vec![Effect::Persist(new_entries)]
        }
    }

    fn handle_durable(&mut self, index: LogIndex) -> Vec<Effect> {
        assert!(
            index >= self.durable_index,
            "durable index cannot move backwards"
        );
        assert!(
            index <= self.last_log_index(),
            "storage completed beyond the log"
        );
        self.durable_index = index;

        let mut effects = Vec::new();
        let mut waiting = Vec::with_capacity(self.pending_acks.len());
        for ack in std::mem::take(&mut self.pending_acks) {
            if ack.through <= self.durable_index {
                effects.push(self.response(ack.leader_id, true, ack.through, ack.through + 1));
            } else {
                waiting.push(ack);
            }
        }
        self.pending_acks = waiting;
        effects.extend(self.advance_commit());
        effects
    }

    fn advance_commit(&mut self) -> Vec<Effect> {
        let new_commit = self
            .requested_commit
            .min(self.durable_index)
            .min(self.matched_index);
        if new_commit <= self.commit_index {
            return Vec::new();
        }
        self.commit_index = new_commit;
        let start = usize::try_from(self.applied_index).expect("log index fits usize");
        let end = usize::try_from(self.commit_index).expect("log index fits usize");
        let entries = self.log[start..end].to_vec();
        self.applied_index = self.commit_index;
        vec![Effect::Apply(entries)]
    }

    fn response(
        &self,
        leader_id: NodeId,
        accepted: bool,
        match_index: LogIndex,
        next_index: LogIndex,
    ) -> Effect {
        Effect::Send {
            recipient: leader_id,
            message: Message::AppendResponse {
                follower_id: self.id,
                term: self.current_term,
                match_index,
                accepted,
                next_index,
            },
        }
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.log
            .get(usize::try_from(index - 1).ok()?)
            .map(|entry| entry.term)
    }

    fn entry_at(&self, index: LogIndex) -> Option<&Entry> {
        if index == 0 {
            return None;
        }
        self.log.get(usize::try_from(index - 1).ok()?)
    }
}

fn entries_are_contiguous(prev_log_index: LogIndex, entries: &[Entry]) -> bool {
    entries
        .iter()
        .enumerate()
        .all(|(offset, entry)| entry.index == prev_log_index + offset as u64 + 1)
}
