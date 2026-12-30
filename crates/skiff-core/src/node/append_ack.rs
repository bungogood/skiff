use crate::{Effect, LogIndex, LogRevision, Message, NodeId, Role, Term};

use super::Node;

/// An append whose predecessor and entry passed the follower's log checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct MatchedAppend {
    pub(super) leader: NodeId,
    pub(super) term: Term,
    pub(super) revision: LogRevision,
    pub(super) through: LogIndex,
}

pub(super) fn newly_durable_match(
    matched: MatchedAppend,
    previous: LogIndex,
    durable: LogIndex,
) -> Option<MatchedAppend> {
    // Every prefix of the validated match belongs to this leader.
    let through = matched.through.min(durable);
    if through > previous {
        Some(MatchedAppend { through, ..matched })
    } else {
        None
    }
}

#[derive(Clone, Copy)]
pub(super) struct AckContext {
    role: Role,
    leader: Option<NodeId>,
    term: Term,
    revision: LogRevision,
    durable: LogIndex,
}

pub(super) enum AppendAck {
    Wait,
    Discard,
    Send(Effect),
}

/// The only constructor of a successful append response in core.
#[inline]
pub(super) fn append_ack(matched: MatchedAppend, context: AckContext) -> AppendAck {
    let (Role::Follower, Some(leader)) = (context.role, context.leader) else {
        return AppendAck::Discard;
    };
    if leader == matched.leader
        && context.term == matched.term
        && context.revision == matched.revision
    {
        if matched.through > context.durable {
            return AppendAck::Wait;
        }
        AppendAck::Send(Effect::Send {
            recipient: matched.leader,
            message: Message::AppendResponse {
                term: context.term,
                accepted: true,
                match_index: matched.through,
                retry_index: matched.through.saturating_add(1),
            },
        })
    } else {
        AppendAck::Discard
    }
}

impl Node {
    pub(super) fn ack_context(&self) -> AckContext {
        AckContext {
            role: self.role(),
            leader: self.leader_id(),
            term: self.hard_state.current_term,
            revision: self.log.revision,
            durable: self.log.durable_index,
        }
    }
}
