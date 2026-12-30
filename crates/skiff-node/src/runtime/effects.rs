#[cfg(test)]
use std::collections::VecDeque;
use std::time::Instant;

use skiff_core::{Effect, Message};
use skiff_transport::DatagramTransport;

use crate::snapshot::Offer;

use super::inbound::AppendReply;
use super::outbound::AppendPackets;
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
        receive_reply: Option<&mut Option<AppendReply>>,
    ) -> Result<(), RuntimeError> {
        // Only the recipient buffers survive an effect batch, including a turn
        // that contains multiple decoded messages or synchronous completions.
        let mut packets = std::mem::take(&mut self.outbound.packets);
        self.packetize_effects(receive_reply, &mut packets)?;
        self.outbound.packets = packets;
        Ok(())
    }

    fn packetize_effects(
        &mut self,
        mut receive_reply: Option<&mut Option<AppendReply>>,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        while let Some(effect) = self.effects.pop_front() {
            match &effect {
                Effect::SendAppend {
                    message: Message::AppendEntries { entry: Some(_), .. },
                    ..
                } => {}
                _ => self.finish_append_packet(packets)?,
            }
            let write = match effect {
                Effect::HistoryReadFailed(error) => {
                    return Err(RuntimeError::new(format!(
                        "durable log read failed: {error}"
                    )));
                }
                Effect::Persist(write) => write,
                Effect::ReadColdAppend(append) => {
                    let history = self.history.as_mut().ok_or_else(|| {
                        RuntimeError::new("cold append requires a history worker")
                    })?;
                    if !history.enqueue_repair(append) {
                        self.telemetry.rejected_input("cold_repair_backpressure", 1);
                    }
                    continue;
                }
                Effect::Send { recipient, message } => {
                    let message = if let Some(reply) = receive_reply.as_deref_mut() {
                        let Some(message) = self.defer_append_reply(reply, recipient, message)?
                        else {
                            continue;
                        };
                        message
                    } else {
                        message
                    };
                    self.queue_control(recipient, &message)?;
                    continue;
                }
                Effect::SnapshotRequired {
                    recipient,
                    term,
                    position,
                } => {
                    self.offer_snapshot(recipient, Offer { term, position })?;
                    continue;
                }
                Effect::ReceiveSnapshot {
                    leader,
                    term,
                    position,
                } => {
                    if let Some(transfer) = &mut self.snapshots {
                        transfer.fetch(leader, Offer { term, position });
                    }
                    continue;
                }
                Effect::SendAppend { route, message } => {
                    if let Some(reply) = receive_reply.as_deref_mut() {
                        self.flush_append_reply(reply)?;
                    }
                    self.queue_routed_append(route, message, packets)?;
                    continue;
                }
                Effect::ResetTimer(timer) => {
                    self.timers.reset(timer, self.node.id(), Instant::now());
                    continue;
                }
                Effect::Apply { after, through } => {
                    self.apply_range(after, through)?;
                    continue;
                }
            };
            if write.is_barrier()
                && let Some(reply) = receive_reply.as_deref_mut()
            {
                self.flush_append_reply(reply)?;
            }
            if let Some(completion) = self.storage.submit(write)? {
                self.step(completion.report(&self.telemetry));
            }
        }
        self.finish_append_packet(packets)
    }
}
