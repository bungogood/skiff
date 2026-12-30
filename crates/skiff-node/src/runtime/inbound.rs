use std::collections::VecDeque;

use skiff_core::{Event, Message, NodeId};
use skiff_transport::protocol;
use skiff_transport::{DatagramTransport, Frame, ReceivedDatagram};

use super::{Application, Persistence, Runtime, RuntimeError};

pub(super) const RECEIVE_BATCH: usize = 64;
const RECEIVE_WORK: usize = 256;
pub(super) type AppendReply = (NodeId, Message);

#[derive(Default)]
pub(super) struct Inbound {
    pub(super) datagrams: VecDeque<ReceivedDatagram>,
    pub(super) deferred_appends: VecDeque<ReceivedDatagram>,
    pub(super) appends: VecDeque<Message>,
    append_source: NodeId,
}

impl Inbound {
    pub(super) fn clear(&mut self) {
        self.datagrams.clear();
        self.deferred_appends.clear();
        self.appends.clear();
    }
}

impl<T: DatagramTransport, S: Persistence, A: Application> Runtime<T, S, A> {
    pub(super) fn receive(&mut self) -> Result<bool, RuntimeError> {
        let polled_socket = self.storage.control_ready()
            && self.inbound.datagrams.is_empty()
            && (!self.storage.ready()
                || self.inbound.appends.is_empty() && self.inbound.deferred_appends.is_empty());
        let oversized = if polled_socket {
            self.poll_inbound()?
        } else {
            0
        };
        let full = self.inbound.datagrams.len() + oversized >= RECEIVE_BATCH;
        let mut saw_append = false;
        let mut saw_gap = false;
        let mut processed = 0;
        let mut reply = None;
        while self.storage.control_ready() && processed < RECEIVE_WORK {
            let append_ready = self.storage.ready();
            if append_ready && self.node.resume_append_into(&mut self.effects) {
                processed += 1;
                saw_append = true;
                self.queue_effects(Some(&mut reply))?;
                continue;
            }
            if append_ready && let Some(message) = self.inbound.appends.pop_front() {
                processed += 1;
                saw_append = true;
                self.receive_message(self.inbound.append_source, message, &mut reply)?;
                continue;
            }
            let deferred = if append_ready {
                self.inbound.deferred_appends.pop_front()
            } else {
                None
            };
            let Some(datagram) = deferred.or_else(|| self.inbound.datagrams.pop_front()) else {
                break;
            };
            processed += 1;
            let Some(&from) = self.sources.get(&datagram.source) else {
                self.telemetry.rejected_input("unknown_source", 1);
                continue;
            };
            let mut preempts = false;
            if !append_ready && let Some(term) = protocol::append_data_term(&datagram.bytes) {
                if term <= self.node.hard_state().current_term {
                    // Keep only one batch of data waiting for append credit.
                    if self.inbound.deferred_appends.len() < RECEIVE_BATCH {
                        self.inbound.deferred_appends.push_back(datagram);
                    } else {
                        self.telemetry.rejected_input("append_backpressure", 1);
                    }
                    continue;
                }
                // Its first effect can only advance hard state. Treat that
                // as control work; append admission still waits for the WAL.
                preempts = true;
            }
            let mut next_term_tail = VecDeque::new();
            let Some(message) =
                self.decode_inbound(datagram.bytes, append_ready, &mut next_term_tail)
            else {
                continue;
            };
            if append_ready {
                self.inbound.append_source = from;
            }
            if let Message::AppendEntries { .. } = message {
                saw_append = true;
            }
            if let Message::AppendGap { .. } = message {
                saw_gap = true;
            }
            if self.receive_message(from, message, &mut reply)? && preempts {
                // Only a validated new-term batch can displace saved data.
                self.inbound.deferred_appends.clear();
                self.inbound.appends = next_term_tail;
                self.inbound.append_source = from;
            }
        }
        self.storage.flush()?;
        if saw_append {
            self.step(Event::ReportAppendProgress);
            self.queue_effects(Some(&mut reply))?;
        }
        if saw_gap {
            self.step(Event::FlushRepairs);
            self.queue_effects(Some(&mut reply))?;
        }
        self.flush_append_reply(&mut reply)?;
        self.flush_outbound()?;
        // A turn that drained a saved tail did not check the socket. Poll
        // again before waiting on storage, which UDP arrivals cannot wake.
        let drained_saved_work = !polled_socket && self.inbound.datagrams.is_empty();
        Ok(full || processed == RECEIVE_WORK || drained_saved_work)
    }

    fn decode_inbound(
        &mut self,
        frame: Frame,
        append_ready: bool,
        unconfirmed_tail: &mut VecDeque<Message>,
    ) -> Option<Message> {
        // Under backpressure, keep the saved tail until a new term is admitted.
        let tail = if append_ready {
            &mut self.inbound.appends
        } else {
            unconfirmed_tail
        };
        match protocol::decode_packet_into(frame, Some(self.append_frame_bytes), tail) {
            Ok(message) => Some(message),
            Err(error) => {
                let reason = if matches!(error, protocol::Error::FrameBudgetMismatch { .. }) {
                    "cluster_frame_budget_mismatch"
                } else {
                    "malformed_frame"
                };
                self.telemetry.rejected_input(reason, 1);
                None
            }
        }
    }

    fn poll_inbound(&mut self) -> Result<usize, RuntimeError> {
        let oversized = self
            .transport
            .try_receive(RECEIVE_BATCH, &mut self.inbound.datagrams)
            .map_err(|error| RuntimeError::caused_by("receive", error))?;
        if oversized != 0 {
            self.telemetry
                .rejected_input("truncated_frame", oversized as u64);
        }
        Ok(oversized)
    }

    fn receive_message(
        &mut self,
        from: NodeId,
        message: Message,
        reply: &mut Option<AppendReply>,
    ) -> Result<bool, RuntimeError> {
        if let Message::AppendEntries {
            entry: Some(entry), ..
        } = &message
            && !self.application.accepts(&entry.command)
        {
            self.telemetry.rejected_input("invalid_append_payload", 1);
            return Ok(false);
        }
        self.step(Event::Received { from, message });
        self.queue_effects(Some(reply))?;
        Ok(true)
    }

    pub(super) fn defer_append_reply(
        &mut self,
        reply: &mut Option<AppendReply>,
        recipient: NodeId,
        message: Message,
    ) -> Result<Option<Message>, RuntimeError> {
        let Message::AppendResponse {
            term,
            accepted,
            match_index,
            ..
        } = &message
        else {
            self.flush_append_reply(reply)?;
            return Ok(Some(message));
        };
        if let Some((peer, previous @ Message::AppendResponse { .. })) = reply
            && *peer == recipient
        {
            // Replays can produce one reply per entry. Keep identical replies
            // once and retain the highest already-durable success in this term.
            if *previous == message {
                return Ok(None);
            }
            if let Message::AppendResponse {
                term: previous_term,
                accepted: true,
                match_index: previous_match,
                ..
            } = previous
                && *accepted
                && *previous_term == *term
            {
                if match_index > previous_match {
                    *previous = message;
                }
                return Ok(None);
            }
        }
        self.flush_append_reply(reply)?;
        *reply = Some((recipient, message));
        Ok(None)
    }

    pub(super) fn flush_append_reply(
        &mut self,
        reply: &mut Option<AppendReply>,
    ) -> Result<(), RuntimeError> {
        if let Some((recipient, message)) = reply.take() {
            self.queue_control(recipient, &message)?;
        }
        Ok(())
    }
}
