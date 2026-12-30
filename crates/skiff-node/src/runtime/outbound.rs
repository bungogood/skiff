use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::time::Instant;

use skiff_core::{AppendRoute, ColdAppend, Effect, Entry, LogIndex, Message, Node, NodeId, Term};
use skiff_transport::protocol::{self, AppendBatch, MAX_DATAGRAM_BYTES};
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
    pub(super) append_range: Option<AppendRange>,
}

#[derive(Clone, Copy)]
pub(super) struct AppendRange {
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

#[derive(Clone, Copy, PartialEq)]
enum Destination {
    Peer(NodeId),
    Group,
}

#[derive(Default)]
pub(super) struct AppendPackets {
    pending: Option<(OutboundKind, AppendBatch)>,
    targets: Vec<Destination>,
    next_targets: Vec<Destination>,
}

#[derive(Default)]
pub(super) struct OutboundQueue {
    pub(super) packets: AppendPackets,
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

    fn queue_unicast(
        &mut self,
        recipient: NodeId,
        message: Message,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        let Message::AppendEntries { entry, .. } = &message else {
            return Err(RuntimeError::new("append route requires AppendEntries"));
        };
        packets.next_targets.push(Destination::Peer(recipient));
        while let Some(Effect::SendAppend {
            route: AppendRoute::Peer(recipient),
            message: next,
        }) = self.effects.front()
        {
            if next != &message {
                break;
            }
            packets.next_targets.push(Destination::Peer(*recipient));
            self.effects.pop_front();
        }
        if entry.is_none() {
            self.route_packet(
                &packets.next_targets,
                protocol::encode_with_frame_limit(&message, self.append_frame_bytes)?,
                OutboundKind::Heartbeat,
                None,
            )?;
            packets.next_targets.clear();
            return Ok(());
        }
        self.queue_append(message, OutboundKind::Append, packets)
    }

    fn queue_append(
        &mut self,
        message: Message,
        kind: OutboundKind,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        // Only co-pack consecutive appends with identical routing and semantics.
        if let Some((current, batch)) = &mut packets.pending
            && *current == kind
            && packets.targets == packets.next_targets
            && batch.try_push(&message)
        {
            packets.next_targets.clear();
            return Ok(());
        }
        self.finish_append_packet(packets)?;
        packets.pending = Some((
            kind,
            AppendBatch::with_frame_limit(message, self.append_frame_bytes)?,
        ));
        std::mem::swap(&mut packets.targets, &mut packets.next_targets);
        Ok(())
    }

    pub(super) fn queue_routed_append(
        &mut self,
        route: AppendRoute,
        message: Message,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        let (target, kind) = match route {
            AppendRoute::Peer(peer) => return self.queue_unicast(peer, message, packets),
            AppendRoute::MulticastLive => (Destination::Group, OutboundKind::MulticastLive),
            AppendRoute::GapRepair(peer) => (
                peer.map_or(Destination::Group, Destination::Peer),
                OutboundKind::GapRepair,
            ),
        };
        packets.next_targets.push(target);
        self.queue_append(message, kind, packets)
    }

    pub(super) fn send_cold_append(
        &mut self,
        repair: ColdAppend,
        entries: Vec<Entry>,
    ) -> Result<(), RuntimeError> {
        let mut entries = entries.into_iter();
        let mut previous_term = repair
            .anchor_term
            .or_else(|| entries.next().map(|entry| entry.term))
            .ok_or_else(|| RuntimeError::new("missing cold append predecessor"))?;
        let mut packets = std::mem::take(&mut self.outbound.packets);
        if repair.after == repair.through {
            self.queue_routed_append(
                repair.route,
                Message::AppendEntries {
                    term: repair.term,
                    prev_log_index: repair.after,
                    prev_log_term: previous_term,
                    leader_commit: repair.leader_commit,
                    entry: None,
                },
                &mut packets,
            )?;
        }
        for entry in entries {
            let term = entry.term;
            self.queue_routed_append(
                repair.route,
                Message::AppendEntries {
                    term: repair.term,
                    prev_log_index: entry.index - 1,
                    prev_log_term: previous_term,
                    leader_commit: repair.leader_commit,
                    entry: Some(entry),
                },
                &mut packets,
            )?;
            previous_term = term;
        }
        self.finish_append_packet(&mut packets)?;
        self.outbound.packets = packets;
        self.flush_outbound()
    }

    pub(super) fn finish_append_packet(
        &mut self,
        packets: &mut AppendPackets,
    ) -> Result<(), RuntimeError> {
        let Some((kind, batch)) = packets.pending.take() else {
            return Ok(());
        };
        let (term, first) = batch.start_position();
        let (frame, entries) = batch.finish();
        let range = (self.multicast_group.is_some()
            && matches!(kind, OutboundKind::GapRepair | OutboundKind::MulticastLive))
        .then(|| AppendRange {
            term,
            first,
            through: first + (entries as u64 - 1),
        });
        self.route_packet(&packets.targets, frame, kind, range)?;
        packets.targets.clear();
        Ok(())
    }

    fn route_packet(
        &mut self,
        targets: &[Destination],
        frame: Frame,
        kind: OutboundKind,
        range: Option<AppendRange>,
    ) -> Result<(), RuntimeError> {
        // Share the encoding across peers, moving it into the final slot.
        let (&last, others) = targets.split_last().expect("packet has a destination");
        let address = |runtime: &Self, target| match target {
            Destination::Peer(peer) => runtime.peer_address(peer),
            Destination::Group => Ok(runtime.multicast_group.expect("validated multicast group")),
        };
        for &target in others {
            self.enqueue_packet(address(self, target)?, frame.clone(), kind, range)?;
        }
        self.enqueue_packet(address(self, last)?, frame, kind, range)
    }

    fn peer_address(&self, recipient: NodeId) -> Result<SocketAddr, RuntimeError> {
        self.peers
            .get(&recipient)
            .copied()
            .ok_or_else(|| RuntimeError::new(format!("effect targeted unknown peer {recipient}")))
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
        append_range: Option<AppendRange>,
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
