use crate::LogIndex;

pub(super) fn advance_received(previous: LogIndex, sent: LogIndex, through: LogIndex) -> LogIndex {
    if through > sent {
        return previous;
    }
    previous.max(through)
}

pub(super) fn retry_after(durable: LogIndex, received: LogIndex, fresh: bool) -> LogIndex {
    if fresh {
        durable.max(received)
    } else {
        durable
    }
}
