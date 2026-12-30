#[cfg(test)]
use std::collections::VecDeque;
use std::time::Instant;

use skiff_core::Effect;
use skiff_transport::DatagramTransport;

use crate::snapshot::Offer;

use super::inbound::AppendReply;
use super::{Application, Persistence, Runtime, RuntimeError};

impl<T: DatagramTransport, S: Persistence, A: Application> Runtime<T, S, A> {
    #[cfg(test)]
    pub(super) fn execute_effects(
        &mut self,
        effects: VecDeque<Effect>,
    ) -> Result<(), RuntimeError> {
        self.effects = effects;
        self.queue_effects(None)?;
        self.flush_outbound()
    }

    pub(super) fn queue_effects(
        &mut self,
        mut receive_reply: Option<&mut Option<AppendReply>>,
    ) -> Result<(), RuntimeError> {
        while let Some(effect) = self.effects.pop_front() {
            match effect {
                Effect::HistoryReadFailed(error) => {
                    return Err(RuntimeError::new(format!(
                        "durable log read failed: {error}"
                    )));
                }
                Effect::CheckAppendPrefix { first, through } => {
                    self.history
                        .as_ref()
                        .ok_or_else(|| {
                            RuntimeError::new("follower prefix check needs a WAL reader")
                        })?
                        .request_prefix(first, through)?;
                }
                Effect::Persist(write) => {
                    if let Some(reply) = receive_reply.as_deref_mut() {
                        self.flush_append_reply(reply)?;
                    }
                    if let Some(completion) = self.storage.submit(write)? {
                        self.step(completion.report(&self.telemetry));
                    }
                }
                Effect::PersistAppends {
                    revision,
                    after,
                    through,
                } => {
                    let entries = self
                        .node
                        .hot_entries(after, through)
                        .expect("staged appends remain hot");
                    if let Some(completion) = self.storage.append(revision, entries)? {
                        self.step(completion.report(&self.telemetry));
                    }
                }
                Effect::Send { recipient, message } => {
                    if let Some(reply) = receive_reply.as_deref_mut() {
                        self.queue_receive_reply(reply, recipient, message)?;
                    } else {
                        self.queue_control(recipient, &message)?;
                    }
                }
                Effect::SnapshotRequired {
                    recipient,
                    term,
                    position,
                } => self.offer_snapshot(recipient, Offer { term, position })?,
                Effect::ReceiveSnapshot {
                    leader,
                    term,
                    position,
                } => {
                    if let Some(transfer) = &mut self.snapshots {
                        transfer.fetch(leader, Offer { term, position });
                    }
                }
                Effect::SendAppend(append) => {
                    if let Some(reply) = receive_reply.as_deref_mut() {
                        self.flush_append_reply(reply)?;
                    }
                    self.queue_append_range(append)?;
                }
                Effect::ResetTimer(timer) => {
                    self.timers.reset(timer, self.node.id(), Instant::now());
                }
                Effect::Apply { after, through } => self.apply_range(after, through)?,
            }
        }
        Ok(())
    }
}
