use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::time::Instant;

use skiff_core::{
    AppendRange, AppendRoute, Effect, Entry, LogIndex, LogPosition, Message, Node, NodeId, Term,
};
use skiff_transport::protocol::{self, MAX_DATAGRAM_BYTES};
use skiff_transport::{Datagram, DatagramTransport, Error as TransportError, Frame, SendProgress};

use crate::telemetry::Telemetry;

use super::{Application, Persistence, Runtime, RuntimeError};

pub(super) const MAX_OUTBOUND_BYTES: usize = 1024 * 1024;
pub(super) const SEND_BATCH: usize = 64;
pub(super) const CONTROL_RESERVE: usize =
    Outbound::queued_bytes(SEND_BATCH * MAX_DATAGRAM_BYTES, SEND_BATCH);
pub(super) struct Outbound {
    pub(super) destination: SocketAddr,
    pub(super) frame: Frame,
    pub(super) kind: OutboundKind,
    queued_at: Option<Instant>,
    pub(super) append_range: Option<SentRange>,
}

#[derive(Clone, Copy)]
pub(super) struct SentRange {
    term: Term,
    first: LogIndex,
    through: LogIndex,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum OutboundKind {
    Append,
    GapRepair,
    MulticastLive,
    Heartbeat,
    Control,
}

impl Outbound {
    // Charge every queued destination, even if encoding shares its frame.
    pub(super) const fn queued_bytes(frame_bytes: usize, frames: usize) -> usize {
        frame_bytes.saturating_add(frames.saturating_mul(size_of::<Self>()))
    }
}

#[derive(Default)]
pub(super) struct OutboundQueue {
    targets: Vec<SocketAddr>,
    pub(super) frames: VecDeque<Outbound>,
    pub(super) bytes: usize,
    pub(super) urgent: usize,
}

impl OutboundQueue {
    pub(super) fn clear(&mut self) {
        self.frames.clear();
        self.bytes = 0;
        self.urgent = 0;
    }

    pub(super) fn charge(&self) -> usize {
        Outbound::queued_bytes(self.bytes, self.frames.len())
    }
}

fn record_handoff<'a>(
    progress: SendProgress,
    frames: impl Iterator<Item = &'a Outbound>,
    node: &mut Node,
    sources: &BTreeMap<SocketAddr, NodeId>,
    telemetry: &Telemetry,
    multicast: bool,
) -> usize {
    let mtu_exceeded = progress == SendProgress::MtuExceeded;
    let dropped = mtu_exceeded || matches!(progress, SendProgress::Dropped(_));
    let sent = matches!(progress, SendProgress::Sent(_));
    let observe = telemetry.enabled() && !dropped;
    let mut retired_bytes = 0;
    let (mut live_bytes, mut gap_bytes, mut udp_repair_bytes) = (0, 0, 0);
    let mut oldest = None::<Instant>;
    for outbound in frames {
        let bytes = outbound.frame.len();
        retired_bytes += bytes;
        if mtu_exceeded {
            telemetry.send_mtu_exceeded(outbound.destination);
        }
        if observe && let Some(queued_at) = outbound.queued_at {
            oldest = Some(oldest.map_or(queued_at, |time| time.min(queued_at)));
        }
        if observe && sent {
            match outbound.kind {
                OutboundKind::MulticastLive => live_bytes += bytes,
                OutboundKind::Append | OutboundKind::GapRepair
                    if multicast && !outbound.destination.ip().is_multicast() =>
                {
                    udp_repair_bytes += bytes;
                }
                OutboundKind::GapRepair if outbound.destination.ip().is_multicast() => {
                    gap_bytes += bytes;
                }
                _ => {}
            }
        }
        if let Some(range) = outbound.append_range {
            if outbound.kind == OutboundKind::MulticastLive {
                if sent || dropped {
                    node.live_send_resolved(range.term, range.through);
                }
            } else if sent {
                let peer = sources.get(&outbound.destination).copied();
                node.repair_handed_off(range.term, peer, range.first, range.through);
            }
        }
    }
    telemetry.multicast_bytes_sent(live_bytes, gap_bytes, udp_repair_bytes);
    if let Some(queued_at) = oldest {
        telemetry.oldest_sent_frame_age(queued_at.elapsed());
    }
    if dropped {
        telemetry.transport_drop(progress.count());
    } else {
        telemetry.handoff(progress.count(), retired_bytes);
    }
    retired_bytes
}

impl<T: DatagramTransport, S: Persistence, A: Application> Runtime<T, S, A> {
    pub(super) fn queue_control(
        &mut self,
        recipient: NodeId,
        message: &Message,
    ) -> Result<(), RuntimeError> {
        self.enqueue_packet(
            self.peer_address(recipient)?,
            protocol::encode_with_frame_limit(message, self.append_frame_bytes)?,
            OutboundKind::Control,
            None,
        )
    }

    pub(super) fn queue_append_range(&mut self, append: AppendRange) -> Result<(), RuntimeError> {
        if !self.node.accepts_append(append) {
            return Ok(());
        }
        if append.previous_term.is_none()
            || append.through > append.after
                && self
                    .node
                    .hot_entries(append.after, append.through)
                    .is_none()
        {
            let history = self
                .history
                .as_mut()
                .ok_or_else(|| RuntimeError::new("cold append requires a history worker"))?;
            if !history.enqueue_repair(append) {
                self.telemetry.rejected_input("cold_repair_backpressure", 1);
            }
            return Ok(());
        }
        self.queue_append_frames(append, None)
    }

    pub(super) fn send_cold_append(
        &mut self,
        mut append: AppendRange,
        entries: &[Entry],
    ) -> Result<(), RuntimeError> {
        let entries = if append.previous_term.is_none() {
            let (previous, entries) = entries
                .split_first()
                .ok_or_else(|| RuntimeError::new("missing cold append predecessor"))?;
            append.previous_term = Some(previous.term);
            entries
        } else {
            entries
        };
        let end = entries.last().map_or(append.after, |entry| entry.index);
        if end > append.after || append.through == append.after {
            self.queue_append_frames(
                AppendRange {
                    through: end,
                    ..append
                },
                Some(entries),
            )?;
        }
        if end < append.through {
            if let Some(last) = entries.last() {
                append.after = last.index;
                append.previous_term = Some(last.term);
            }
            self.queue_append_range(append)?;
        }
        self.flush_outbound()
    }

    fn queue_append_frames(
        &mut self,
        append: AppendRange,
        mut archived: Option<&[Entry]>,
    ) -> Result<(), RuntimeError> {
        let mut targets = std::mem::take(&mut self.outbound.targets);
        let kind = self.append_targets(append, archived.is_none(), &mut targets)?;
        let mut previous = LogPosition {
            index: append.after,
            term: append
                .previous_term
                .expect("append predecessor is available"),
        };
        if append.after == append.through {
            let heartbeat = Message::AppendEntries {
                term: append.term,
                prev_log_index: previous.index,
                prev_log_term: previous.term,
                leader_commit: append.leader_commit,
                entry: None,
            };
            let frame = protocol::encode_with_frame_limit(&heartbeat, self.append_frame_bytes)?;
            self.route_packet(&targets, frame, OutboundKind::Heartbeat, None)?;
        }
        while previous.index < append.through {
            let entries = archived.unwrap_or_else(|| {
                self.node
                    .hot_entries(previous.index, append.through)
                    .expect("hot range was validated")
            });
            let (frame, count) = protocol::encode_append_prefix(
                append.term,
                previous,
                append.leader_commit,
                entries,
                self.append_frame_bytes,
            )?;
            let range = (self.multicast_group.is_some()
                && matches!(kind, OutboundKind::MulticastLive | OutboundKind::GapRepair))
            .then_some(SentRange {
                term: append.term,
                first: previous.index + 1,
                through: entries[count - 1].index,
            });
            previous = entries[count - 1].position();
            archived = archived.map(|entries| &entries[count..]);
            self.route_packet(&targets, frame, kind, range)?;
        }
        targets.clear();
        self.outbound.targets = targets;
        Ok(())
    }

    fn append_targets(
        &mut self,
        append: AppendRange,
        share_with_next_peer: bool,
        targets: &mut Vec<SocketAddr>,
    ) -> Result<OutboundKind, RuntimeError> {
        let (first, kind) = match append.route {
            AppendRoute::Peer(peer) => (self.peer_address(peer)?, OutboundKind::Append),
            AppendRoute::MulticastLive => (self.group_address()?, OutboundKind::MulticastLive),
            AppendRoute::GapRepair(Some(peer)) => {
                (self.peer_address(peer)?, OutboundKind::GapRepair)
            }
            AppendRoute::GapRepair(None) => (self.group_address()?, OutboundKind::GapRepair),
        };
        targets.push(first);
        // Only combine hot peer sends. A history completion belongs to its
        // original route; separately queued cold reads remain independent.
        if share_with_next_peer && matches!(append.route, AppendRoute::Peer(_)) {
            while let Some(Effect::SendAppend(next)) = self.effects.front() {
                let AppendRoute::Peer(peer) = next.route else {
                    break;
                };
                if (AppendRange {
                    route: append.route,
                    ..*next
                }) != append
                {
                    break;
                }
                targets.push(self.peer_address(peer)?);
                self.effects.pop_front();
            }
        }
        Ok(kind)
    }

    fn route_packet(
        &mut self,
        targets: &[SocketAddr],
        frame: Frame,
        kind: OutboundKind,
        range: Option<SentRange>,
    ) -> Result<(), RuntimeError> {
        // Share the encoding across peers, moving it into the final slot.
        let (&last, others) = targets.split_last().expect("packet has a destination");
        for &target in others {
            self.enqueue_packet(target, frame.clone(), kind, range)?;
        }
        self.enqueue_packet(last, frame, kind, range)
    }

    fn peer_address(&self, recipient: NodeId) -> Result<SocketAddr, RuntimeError> {
        self.peers
            .get(&recipient)
            .copied()
            .ok_or_else(|| RuntimeError::new(format!("effect targeted unknown peer {recipient}")))
    }

    fn group_address(&self) -> Result<SocketAddr, RuntimeError> {
        self.multicast_group
            .ok_or_else(|| RuntimeError::new("outbound multicast has no group"))
    }

    pub(super) fn flush_outbound(&mut self) -> Result<(), RuntimeError> {
        let multicast = self.multicast_group.is_some();
        while !self.outbound.frames.is_empty() {
            let count = self.outbound.frames.len().min(SEND_BATCH);
            let mut datagrams = self.outbound.frames.range(..count).map(|item| Datagram {
                destination: item.destination,
                bytes: &item.frame,
            });
            let mut batch = [datagrams.next().expect("outbound batch is nonempty"); SEND_BATCH];
            for (slot, datagram) in batch[1..count].iter_mut().zip(datagrams) {
                *slot = datagram;
            }
            let mut retired = 0;
            let mut retired_bytes = 0;
            let result = loop {
                if retired == count {
                    break Ok(());
                }
                let progress = match self.transport.try_send(&batch[retired..count]) {
                    Err(TransportError::WouldBlock) => break Ok(()),
                    Ok(progress) if progress.count() == 0 => break Ok(()),
                    Ok(progress) if progress.count() <= count - retired => progress,
                    Ok(_) => {
                        break Err(RuntimeError::new(
                            "transport returned an invalid send count",
                        ));
                    }
                    Err(error) => break Err(RuntimeError::new(format!("send failed: {error}"))),
                };
                let end = retired + progress.count();
                retired_bytes += record_handoff(
                    progress,
                    self.outbound.frames.range(retired..end),
                    &mut self.node,
                    &self.sources,
                    &self.telemetry,
                    multicast,
                );
                retired = end;
            };
            self.outbound.frames.drain(..retired);
            self.outbound.urgent = self.outbound.urgent.saturating_sub(retired);
            self.outbound.bytes = self
                .outbound
                .bytes
                .checked_sub(retired_bytes)
                .expect("outbound byte accounting remains consistent");
            result?;
            if retired < count {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn enqueue_packet(
        &mut self,
        destination: SocketAddr,
        frame: Frame,
        kind: OutboundKind,
        append_range: Option<SentRange>,
    ) -> Result<(), RuntimeError> {
        let urgent = matches!(kind, OutboundKind::Control | OutboundKind::Heartbeat);
        let max_bytes = if urgent {
            MAX_OUTBOUND_BYTES
        } else {
            MAX_OUTBOUND_BYTES - CONTROL_RESERVE
        };
        let replace = if kind == OutboundKind::Heartbeat {
            (0..self.outbound.urgent).rev().find(|&index| {
                let packet = &self.outbound.frames[index];
                packet.destination == destination && packet.kind == OutboundKind::Heartbeat
            })
        } else {
            None
        };
        let charge = |runtime: &Self| {
            let old_bytes = replace.map_or(0, |index| runtime.outbound.frames[index].frame.len());
            let next_bytes = (runtime.outbound.bytes - old_bytes).saturating_add(frame.len());
            let frames = runtime.outbound.frames.len() + usize::from(replace.is_none());
            (next_bytes, Outbound::queued_bytes(next_bytes, frames))
        };
        let (mut next_bytes, mut queued_bytes) = charge(self);
        // Large effects may cross the limit even on a writable socket.
        if queued_bytes > max_bytes && replace.is_none() {
            self.flush_outbound()?;
            (next_bytes, queued_bytes) = charge(self);
        }
        if queued_bytes > max_bytes && (replace.is_none() || next_bytes > self.outbound.bytes) {
            self.telemetry.outbound_queue_drop();
            // Keep the live watermark moving so the dropped packet is repairable.
            if kind == OutboundKind::MulticastLive
                && let Some(range) = append_range
            {
                self.node.live_send_resolved(range.term, range.through);
            }
            return Ok(());
        }

        let outbound = Outbound {
            destination,
            frame,
            kind,
            queued_at: self.telemetry.enabled().then(Instant::now),
            append_range,
        };
        if let Some(index) = replace {
            let existing = &mut self.outbound.frames[index];
            existing.frame = outbound.frame;
            existing.queued_at = outbound.queued_at;
        } else if urgent {
            self.outbound.frames.insert(self.outbound.urgent, outbound);
            self.outbound.urgent += 1;
        } else {
            self.outbound.frames.push_back(outbound);
        }
        self.outbound.bytes = next_bytes;
        Ok(())
    }
}
