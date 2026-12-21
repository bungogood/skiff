use crate::{Effect, LogIndex, Message, NodeId, Role, Term};

use super::Node;

/// An append whose predecessor and entry passed the follower's log checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct MatchedAppend {
    pub(super) leader: NodeId,
    pub(super) term: Term,
    pub(super) through: LogIndex,
}

#[derive(Clone, Copy)]
pub(super) struct AckContext {
    role: Role,
    leader: Option<NodeId>,
    term: Term,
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
    if matched.through > context.durable {
        return AppendAck::Wait;
    }
    let Some(leader) = context.leader else {
        return AppendAck::Discard;
    };
    let Role::Follower = context.role else {
        return AppendAck::Discard;
    };
    if leader != matched.leader || context.term != matched.term {
        return AppendAck::Discard;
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
}

impl Node {
    pub(super) fn ack_context(&self) -> AckContext {
        AckContext {
            role: self.role(),
            leader: self.leader_id(),
            term: self.hard_state.current_term,
            durable: self.log.durable_index,
        }
    }
}
