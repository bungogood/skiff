use crate::{LogPosition, LogRevision, NodeId, Role, Term};

use super::{Node, log::Anchor};

/// A snapshot activation authorized at a quiescent log boundary.
#[derive(Clone, Copy, Debug)]
pub struct SnapshotPlan {
    node: NodeId,
    term: Term,
    previous_revision: LogRevision,
    anchor: Anchor,
    keep_suffix: bool,
    leader: Option<NodeId>,
    revision: LogRevision,
}

impl SnapshotPlan {
    #[must_use]
    pub const fn keep_suffix(self) -> bool {
        self.keep_suffix
    }
}

impl Node {
    pub(super) fn accepts_snapshot(
        &self,
        leader: NodeId,
        term: Term,
        position: LogPosition,
    ) -> bool {
        self.role() == Role::Follower
            && self.leader_id() == Some(leader)
            && term == self.hard_state.current_term
            && (1..=term).contains(&position.term)
            && position.index > self.commit_index()
            && position.index < u64::MAX
    }

    /// Plan local reclamation after the application image has been staged.
    #[must_use]
    pub fn plan_local_snapshot(&self, position: LogPosition) -> Option<SnapshotPlan> {
        if self.pending_write.is_some()
            || position.index <= self.retained_floor().index
            || position.index > self.applied_index()
            || position.index == u64::MAX
            || self.log.term_at(position.index) != Some(position.term)
        {
            return None;
        }
        Some(SnapshotPlan {
            node: self.id,
            term: self.hard_state.current_term,
            previous_revision: self.log.revision,
            anchor: Anchor {
                position,
                byte_end: self.log.byte_end(position.index),
            },
            keep_suffix: true,
            leader: None,
            revision: self.log.revision,
        })
    }

    /// Check freshness again after transfer and detached application decode.
    #[must_use]
    pub fn plan_snapshot_install(
        &self,
        leader: NodeId,
        term: Term,
        position: LogPosition,
    ) -> Option<SnapshotPlan> {
        if self.pending_write.is_some()
            || self.applied_index() != self.apply_requested_index()
            || self.durable_index() != self.last_log_index()
            || !self.accepts_snapshot(leader, term, position)
        {
            return None;
        }
        let keep_suffix = self.log.term_at(position.index) == Some(position.term);
        let byte_end = if keep_suffix {
            self.log.byte_end(position.index)
        } else {
            0
        };
        if self.log.history_error.borrow().is_some() {
            return None;
        }
        Some(SnapshotPlan {
            node: self.id,
            term,
            previous_revision: self.log.revision,
            anchor: Anchor { position, byte_end },
            keep_suffix,
            leader: Some(leader),
            revision: self.log.revision.next()?,
        })
    }

    /// Activate a durably selected image while processing is paused.
    ///
    /// The caller must pause event processing between planning and activation,
    /// and install the decoded application state before resuming.
    ///
    /// # Panics
    ///
    /// May panic if the plan no longer describes this node's log.
    pub fn activate_snapshot(&mut self, plan: SnapshotPlan) {
        let index = plan.anchor.position.index;
        assert_eq!(
            (plan.node, plan.term, plan.previous_revision),
            (self.id, self.hard_state.current_term, self.log.revision),
            "snapshot plan belongs to another log revision"
        );
        assert!(
            index > self.retained_floor().index,
            "snapshot must advance the boundary"
        );
        let log = &mut self.log;
        if !plan.keep_suffix {
            log.entries.clear();
            log.byte_ends.clear();
            log.replication_index = index;
            log.durable_index = index;
            log.hot_base = index;
            log.hot_base_bytes = plan.anchor.byte_end;
        } else if index > log.hot_base {
            let discard =
                usize::try_from(index - log.hot_base).expect("snapshot falls in hot tail");
            log.entries.drain(..discard);
            log.byte_ends.drain(..discard);
            log.hot_base = index;
            log.hot_base_bytes = plan.anchor.byte_end;
        }
        log.anchor = plan.anchor;
        if let Some(leader) = plan.leader {
            log.revision = plan.revision;
            log.commit_index = index;
            log.apply_requested_index = index;
            log.applied_index = index;
            self.follow(leader);
        } else {
            self.reset_compacted_repairs(index);
        }
    }
}
