use std::collections::VecDeque;

use skiff_core::{Event, Message, NodeId};
use skiff_transport::protocol::{self, AppendMessages};
use skiff_transport::{DatagramTransport, Frame, ReceivedDatagram};

use super::persistence::record_bytes;
use super::{Application, Persistence, Runtime, RuntimeError};

pub(super) const RECEIVE_BATCH: usize = 64;
const RECEIVE_WORK: usize = 256;
pub(super) type AppendReply = (NodeId, Message);

#[derive(Default)]
pub(super) struct Inbound {
    pub(super) datagrams: VecDeque<ReceivedDatagram>,
    pub(super) deferred_appends: VecDeque<ReceivedDatagram>,
    pub(super) appends: Option<(NodeId, AppendMessages)>,
}

impl Inbound {
    pub(super) fn clear(&mut self) {
        self.datagrams.clear();
        self.deferred_appends.clear();
        self.appends = None;
    }
}

impl<T: DatagramTransport, S: Persistence, A: Application> Runtime<T, S, A> {
    pub(super) fn receive(&mut self) -> Result<bool, RuntimeError> {
        let polled_socket = self.storage.control_ready()
            && self.inbound.datagrams.is_empty()
            && (!self.storage.ready()
                || self.inbound.appends.is_none() && self.inbound.deferred_appends.is_empty());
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
            if append_ready && let Some((from, mut tail)) = self.inbound.appends.take() {
                let message = tail.next().expect("saved tail is nonempty");
                processed += 1;
                saw_append = true;
                self.receive_message(from, message, Some(&mut tail), &mut processed, &mut reply)?;
                self.inbound.appends = (!tail.is_empty()).then_some((from, tail));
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
            let blocked_append_term = if append_ready {
                None
            } else {
                protocol::append_data_term(&datagram.bytes)
            };
            if blocked_append_term.is_some_and(|term| term <= self.node.hard_state().current_term) {
                // Keep only one batch of data waiting for append credit.
                if self.inbound.deferred_appends.len() < RECEIVE_BATCH {
                    self.inbound.deferred_appends.push_back(datagram);
                } else {
                    self.telemetry.rejected_input("append_backpressure", 1);
                }
                continue;
            }
            let Some((message, mut tail)) = self.decode_inbound(datagram.bytes) else {
                continue;
            };
            if let Message::AppendEntries { .. } = message {
                saw_append = true;
            }
            if let Message::AppendGap { .. } = message {
                saw_gap = true;
            }
            let admitted =
                self.receive_message(from, message, tail.as_mut(), &mut processed, &mut reply)?;
            let preempts = admitted && blocked_append_term.is_some();
            if preempts {
                // The term write has priority. Its validated tail can replace
                // stale data but still waits for append credit.
                self.inbound.deferred_appends.clear();
            }
            if append_ready || preempts {
                self.inbound.appends = tail
                    .filter(|tail| !tail.is_empty())
                    .map(|tail| (from, tail));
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

    fn decode_inbound(&self, frame: Frame) -> Option<(Message, Option<AppendMessages>)> {
        match protocol::decode_frame(frame, Some(self.append_frame_bytes)) {
            Ok(decoded) => Some(decoded),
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
        mut tail: Option<&mut AppendMessages>,
        processed: &mut usize,
        reply: &mut Option<AppendReply>,
    ) -> Result<bool, RuntimeError> {
        let serving_term = self.serving_term();
        let mut accepts = |entry: &skiff_core::Entry| {
            let accepted = self.application.accepts(&entry.command);
            if !accepted {
                self.telemetry.rejected_input("invalid_append_payload", 1);
            }
            accepted
        };
        let mut headroom = None;
        if let Message::AppendEntries {
            entry: Some(entry), ..
        } = &message
        {
            if !accepts(entry) {
                return Ok(false);
            }
            if tail.is_some() && self.storage.ready() {
                headroom = self
                    .storage
                    .append_headroom()
                    .checked_sub(record_bytes(entry.command.len()));
            }
        }
        let mut rest = std::iter::from_fn(|| {
            let available = headroom?;
            if *processed == RECEIVE_WORK {
                return None;
            }
            let entry = tail.as_mut()?.next_entry()?;
            *processed += 1;
            if !accepts(&entry) {
                return None;
            }
            headroom = available.checked_sub(record_bytes(entry.command.len()));
            Some(entry)
        });
        self.node.step_with_appends(
            Event::Received { from, message },
            &mut rest,
            &mut self.effects,
        );
        self.after_step(serving_term);
        self.queue_effects(Some(reply))?;
        Ok(true)
    }

    pub(super) fn queue_receive_reply(
        &mut self,
        reply: &mut Option<AppendReply>,
        recipient: NodeId,
        message: Message,
    ) -> Result<(), RuntimeError> {
        let Message::AppendResponse {
            term,
            accepted,
            match_index,
            ..
        } = &message
        else {
            self.flush_append_reply(reply)?;
            return self.queue_control(recipient, &message);
        };
        if let Some((peer, previous)) = reply
            && *peer == recipient
        {
            // Replays can produce one reply per entry. Keep identical replies
            // once and retain the highest already-durable success in this term.
            if *previous == message {
                return Ok(());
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
                return Ok(());
            }
        }
        self.flush_append_reply(reply)?;
        *reply = Some((recipient, message));
        Ok(())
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
