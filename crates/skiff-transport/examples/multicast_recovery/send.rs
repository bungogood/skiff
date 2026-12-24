use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use skiff_transport::{Datagram, DatagramTransport, Error, TcpTransport, UdpTransport};

use super::wire::{DATA_BYTES, Packet, Report, WINDOW, data_frames, decode, probe};
use super::{Ablation, PEERS, Policy, Profile, wait_limit};

pub const LIVE_PER_TICK: u32 = 8;
pub const DATA_PER_TICK: usize = 24;
const TICK: Duration = Duration::from_millis(1);
const RETRY: Duration = Duration::from_millis(6);
const STALE: Duration = Duration::from_millis(12);
const MERGE_WAIT: Duration = Duration::from_millis(3);
const RECOVERY_LIVE_PER_TICK: u32 = LIVE_PER_TICK / 2;
const NEAR_REPAIR_RESERVE: usize = 8;

#[derive(Clone, Copy)]
struct Attempt {
    index: u32,
    retry_at: Instant,
}

struct Peer {
    address: SocketAddr,
    report: Report,
    reported_at: Option<Instant>,
    next_probe: Instant,
    attempts: [Option<Attempt>; WINDOW as usize],
}

impl Peer {
    fn new(address: SocketAddr, now: Instant) -> Self {
        Self {
            address,
            report: Report {
                limit: WINDOW,
                ..Report::default()
            },
            reported_at: None,
            next_probe: now,
            attempts: [None; WINDOW as usize],
        }
    }

    fn update(&mut self, report: Report, now: Instant, tip: u32) {
        if self.reported_at.is_some() && report.serial <= self.report.serial {
            return;
        }
        if report.prefix < self.report.prefix
            || report.observed < self.report.observed
            || report.prefix > report.observed
            || report.observed > tip
            || report.prefix.checked_add(WINDOW) != Some(report.limit)
            || report.retained & 1 != 0
            || report
                .retained
                .checked_shr(report.observed - report.prefix)
                .unwrap_or(0)
                != 0
        {
            return;
        }
        // Within a receiver incarnation, volatile receipt can only advance.
        let advanced = report.prefix - self.report.prefix;
        let still_retained = self.report.retained.checked_shr(advanced).unwrap_or(0);
        if still_retained & !report.retained != 0 {
            return;
        }
        if report.prefix != self.report.prefix || report.retained != self.report.retained {
            for slot in &mut self.attempts {
                if slot.is_some_and(|attempt| report.contains(attempt.index)) {
                    *slot = None;
                }
            }
        }
        self.report = report;
        self.reported_at = Some(now);
    }

    fn fresh(&self, now: Instant) -> bool {
        self.reported_at
            .is_some_and(|received| now.duration_since(received) <= STALE)
    }

    fn may_retry(&self, index: u32, now: Instant) -> bool {
        self.attempts[index as usize % WINDOW as usize]
            .is_none_or(|attempt| attempt.index != index || now >= attempt.retry_at)
    }

    fn sent_repair(&mut self, index: u32, now: Instant) {
        self.attempts[index as usize % WINDOW as usize] = Some(Attempt {
            index,
            retry_at: now + RETRY,
        });
    }

    fn probe_tip(&self, tip: u32, total: u32, now: Instant, credit_probe: bool) -> Option<u32> {
        if now < self.next_probe || self.report.prefix >= tip {
            return None;
        }
        let visible = tip.min(self.report.limit);
        // A group can stall before EOF if nobody saw the end of their
        // credit window. A fresh but unchanged report still needs a probe.
        let needs_watermark = (tip == total || (credit_probe && tip >= self.report.limit))
            && self.report.observed < visible;
        (needs_watermark || !self.fresh(now)).then_some(visible)
    }
}

#[derive(Clone, Copy)]
struct Data {
    index: u32,
    recipients: u8,
}

impl Data {
    fn directed(self) -> bool {
        self.recipients.is_power_of_two()
    }
}

fn repairs(
    peers: &[Peer; PEERS],
    tip: u32,
    policy: Policy,
    now: Instant,
    budget: usize,
    pending: &mut BTreeMap<u32, Instant>,
) -> Vec<Data> {
    let mut demand = BTreeMap::<u32, u8>::new();
    for (id, peer) in peers.iter().enumerate().filter(|(_, peer)| peer.fresh(now)) {
        let report = peer.report;
        let through = match policy {
            Policy::Selective => tip.min(report.observed),
            Policy::Window => tip,
            Policy::Tcp => unreachable!("TCP does its own transport repair"),
        };
        for index in report.prefix..through.min(report.limit) {
            if (policy == Policy::Window || !report.contains(index)) && peer.may_retry(index, now) {
                *demand.entry(index).or_insert(0) |= 1 << id;
            }
        }
    }
    pending.retain(|index, _| demand.contains_key(index));
    let mut eligible = demand
        .into_iter()
        .filter(|&(index, recipients)| {
            // Allow a second report to arrive if another receiver might
            // share this hole. An already outstanding attempt cannot join.
            let could_merge = policy == Policy::Selective
                && recipients.is_power_of_two()
                && peers.iter().enumerate().any(|(id, peer)| {
                    recipients & (1 << id) == 0
                        && peer.fresh(now)
                        && index < peer.report.limit
                        && !peer.report.contains(index)
                        && peer.may_retry(index, now)
                });
            !could_merge || now.duration_since(*pending.entry(index).or_insert(now)) >= MERGE_WAIT
        })
        .map(|(index, recipients)| Data { index, recipients });
    if policy != Policy::Selective {
        return eligible.take(budget).collect();
    }
    let mut near = Vec::with_capacity(budget.min(NEAR_REPAIR_RESERVE));
    let mut oldest = Vec::with_capacity(budget);
    for item in &mut eligible {
        let can_use_live = peers
            .iter()
            .enumerate()
            .any(|(id, peer)| item.recipients & (1 << id) != 0 && peer.report.limit > tip);
        if can_use_live && near.len() < budget.min(NEAR_REPAIR_RESERVE) {
            near.push(item);
        } else if oldest.len() < budget {
            oldest.push(item);
        }
        if near.len() == budget.min(NEAR_REPAIR_RESERVE) && oldest.len() == budget {
            break;
        }
    }
    near.extend(oldest.into_iter().take(budget - near.len()));
    near
}

fn record_handoff(peers: &mut [Peer; PEERS], accepted: &[Data], now: Instant) {
    for item in accepted {
        for (id, peer) in peers.iter_mut().enumerate() {
            if item.recipients & (1 << id) != 0 {
                peer.sent_repair(item.index, now);
            }
        }
    }
}

fn receive_reports(
    transport: &mut impl DatagramTransport,
    peers: &mut [Peer; PEERS],
    received: &mut VecDeque<skiff_transport::ReceivedDatagram>,
    tip: u32,
) -> Result<(), Error> {
    let now = Instant::now();
    // Control receive work has its own turn budget, even during full drain.
    match transport.try_receive_into(32, DATA_BYTES, received) {
        Ok(()) | Err(Error::WouldBlock) => {}
        Err(error) => return Err(error),
    }
    for frame in received.drain(..).filter(|frame| !frame.truncated) {
        if let Some(Packet::Report(report)) = decode(frame.bytes.as_ref())
            && let Some(peer) = peers.iter_mut().find(|peer| peer.address == frame.source)
        {
            peer.update(report, now, tip);
        }
    }
    Ok(())
}

fn send_data(
    transport: &mut impl DatagramTransport,
    peers: &[Peer; PEERS],
    group: SocketAddr,
    batch: &[Data],
    repair: bool,
) -> Result<usize, Error> {
    if batch.is_empty() {
        return Ok(0);
    }
    let payload = data_frames(batch.iter().map(|item| item.index), repair);
    let frames: Vec<_> = (0..batch.len())
        .map(|slot| {
            payload
                .slice(slot * DATA_BYTES..(slot + 1) * DATA_BYTES)
                .into()
        })
        .collect();
    let datagrams: Vec<_> = batch
        .iter()
        .zip(&frames)
        .map(|(item, bytes)| Datagram {
            destination: if item.directed() {
                peers[item.recipients.trailing_zeros() as usize].address
            } else {
                group
            },
            bytes,
        })
        .collect();
    match transport.try_send(&datagrams) {
        Err(Error::WouldBlock) => Ok(0),
        result => result,
    }
}

#[derive(Default)]
pub struct Run {
    pub live: u32,
    pub live_end: Duration,
    pub end: Duration,
    pub shared_repairs: usize,
    pub directed_repairs: usize,
    pub probes: usize,
    pub sample: Vec<(Instant, u32, u32)>,
}

pub fn run(
    mut transport: UdpTransport,
    group: SocketAddr,
    addresses: [SocketAddr; PEERS],
    policy: Policy,
    profile: Profile,
    total: u32,
    ablation: Ablation,
) -> Result<Run, Error> {
    let started = Instant::now();
    let mut peers = addresses.map(|address| Peer::new(address, started));
    let mut received = VecDeque::new();
    let mut result = Run::default();
    let mut pending = BTreeMap::new();
    while started.elapsed() < wait_limit(total) {
        receive_reports(&mut transport, &mut peers, &mut received, result.live)?;
        let tick = Instant::now();
        result
            .sample
            .push((tick, result.live, peers[0].report.prefix));
        if peers.iter().all(|peer| peer.report.prefix == total) {
            result.end = started.elapsed();
            return Ok(result);
        }

        for peer in &mut peers {
            if let Some(watermark) = peer.probe_tip(
                result.live,
                total,
                tick,
                ablation != Ablation::NoCreditProbe,
            ) {
                let bytes = probe(watermark);
                match transport.try_send(&[Datagram {
                    destination: peer.address,
                    bytes: &bytes,
                }]) {
                    Ok(n) => result.probes += n,
                    Err(Error::WouldBlock) => {}
                    Err(error) => return Err(error),
                }
                peer.next_probe = tick + RETRY;
            }
        }
        let old_tip = result.live;
        let credit = peers
            .iter()
            .map(|peer| peer.report.limit)
            .max()
            .unwrap_or(0);
        let live_budget = match profile {
            Profile::Fixed => LIVE_PER_TICK,
            Profile::Recovery
                if peers
                    .iter()
                    .any(|peer| peer.fresh(tick) && peer.report.limit <= old_tip) =>
            {
                // The receiver cannot use fresh multicast until its oldest
                // hole moves. Give repair more service while its credit is shut.
                RECOVERY_LIVE_PER_TICK
            }
            Profile::Saturated | Profile::Recovery => {
                u32::try_from(DATA_PER_TICK).expect("bounded send budget")
            }
        };
        let live_needed = credit.min(total).saturating_sub(old_tip).min(live_budget);
        let protected_live = live_needed.min(LIVE_PER_TICK) as usize;
        let batch = repairs(
            &peers,
            old_tip,
            policy,
            tick,
            DATA_PER_TICK - protected_live,
            &mut pending,
        );
        let spare = u32::try_from(DATA_PER_TICK - batch.len()).expect("bounded send budget");
        let through = old_tip + live_needed.min(spare);
        let live: Vec<_> = (old_tip..through)
            .map(|index| Data {
                index,
                recipients: (1 << PEERS) - 1,
            })
            .collect();
        let sent = send_data(&mut transport, &peers, group, &live, false)?;
        result.live += u32::try_from(sent).expect("bounded live batch");
        if old_tip < total && result.live == total {
            result.live_end = started.elapsed();
        }

        let accepted = send_data(&mut transport, &peers, group, &batch, true)?;
        let accepted = &batch[..accepted];
        if ablation != Ablation::NoRetryDelay {
            record_handoff(&mut peers, accepted, Instant::now());
        }
        for item in accepted {
            if item.directed() {
                result.directed_repairs += 1;
            } else {
                result.shared_repairs += 1;
            }
        }
        thread::sleep(TICK.saturating_sub(tick.elapsed()));
    }
    Err(timed_out(total, &peers))
}

pub fn run_tcp(
    mut transport: TcpTransport,
    addresses: [SocketAddr; PEERS],
    profile: Profile,
    total: u32,
) -> Result<Run, Error> {
    let started = Instant::now();
    let mut peers = addresses.map(|address| Peer::new(address, started));
    let mut next = [0; PEERS];
    let mut offered: u32 = 0;
    let mut cursor = 0;
    let mut received = VecDeque::new();
    let mut result = Run::default();
    while started.elapsed() < wait_limit(total) {
        let tip = next.into_iter().max().unwrap_or(0);
        receive_reports(&mut transport, &mut peers, &mut received, tip)?;
        let tick = Instant::now();
        result.sample.push((tick, tip, peers[0].report.prefix));
        if peers.iter().all(|peer| peer.report.prefix == total) {
            result.end = started.elapsed();
            return Ok(result);
        }
        offered = match profile {
            Profile::Fixed => offered.saturating_add(LIVE_PER_TICK).min(total),
            Profile::Saturated => total,
            Profile::Recovery => unreachable!("only multicast has a shared credit policy"),
        };
        let mut planned = next;
        let mut next_peer = cursor;
        let mut batch = Vec::with_capacity(DATA_PER_TICK);
        for _ in 0..DATA_PER_TICK {
            // Charge each TCP copy separately. A paused receiver's credit
            // cannot block a writable peer or overfill its TCP userspace FIFO.
            let Some(id) = (0..PEERS)
                .map(|offset| (next_peer + offset) % PEERS)
                .find(|&id| planned[id] < offered.min(peers[id].report.limit))
            else {
                break;
            };
            batch.push(Data {
                index: planned[id],
                recipients: 1 << id,
            });
            planned[id] += 1;
            next_peer = (id + 1) % PEERS;
        }
        let sent = send_data(&mut transport, &peers, addresses[0], &batch, false)?;
        for item in batch.into_iter().take(sent) {
            let id = item.recipients.trailing_zeros() as usize;
            next[id] += 1;
            cursor = (id + 1) % PEERS;
        }
        result.live += u32::try_from(sent).expect("bounded data batch");
        if result.live_end.is_zero() && next.iter().all(|&tip| tip == total) {
            result.live_end = started.elapsed();
        }
        thread::sleep(TICK.saturating_sub(tick.elapsed()));
    }
    Err(timed_out(total, &peers))
}

fn timed_out(total: u32, peers: &[Peer; PEERS]) -> Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!(
            "only reached {:?} of {total}",
            peers.each_ref().map(|peer| peer.report.prefix)
        ),
    )
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_reports_can_hide_a_fully_stalled_window() {
        let now = Instant::now();
        let mut peer = Peer::new(([127, 0, 0, 1], 1).into(), now);
        peer.update(peer.report, now, WINDOW);
        assert_eq!(peer.probe_tip(WINDOW - 1, 1_024, now, true), None);
        assert_eq!(peer.probe_tip(WINDOW, 1_024, now, false), None);
        assert_eq!(peer.probe_tip(WINDOW, 1_024, now, true), Some(WINDOW));
        peer.update(
            Report {
                serial: 1,
                observed: WINDOW,
                ..peer.report
            },
            now,
            WINDOW,
        );
        assert_eq!(peer.probe_tip(WINDOW, 1_024, now, true), None);
    }

    #[test]
    fn near_tip_hole_gets_service_alongside_an_older_backlog() {
        let now = Instant::now();
        let mut peers = std::array::from_fn(|_| Peer::new(([127, 0, 0, 1], 1).into(), now));
        let tip = 2 * WINDOW;
        peers[0].update(
            Report {
                observed: tip,
                limit: WINDOW,
                ..Report::default()
            },
            now,
            tip,
        );
        peers[1].update(
            Report {
                prefix: tip - 2,
                observed: tip,
                limit: tip - 2 + WINDOW,
                retained: 0b10,
                ..Report::default()
            },
            now,
            tip,
        );
        let batch = repairs(&peers, tip, Policy::Selective, now, 2, &mut BTreeMap::new());
        assert_eq!(
            batch.iter().map(|item| item.index).collect::<Vec<_>>(),
            [tip - 2, 0]
        );
        record_handoff(&mut peers, &batch[..1], now);
        assert!(peers[0].may_retry(0, now));
        assert!(!peers[1].may_retry(tip - 2, now));
        peers[1].update(
            Report {
                serial: 1,
                retained: 0,
                ..peers[1].report
            },
            now,
            tip,
        );
        assert_eq!(peers[1].report.retained, 0b10);
        peers[1].update(
            Report {
                serial: 1,
                prefix: tip,
                limit: tip + WINDOW,
                retained: 0,
                ..peers[1].report
            },
            now,
            tip,
        );
        assert!(peers[1].may_retry(tip - 2, now));
    }

    #[test]
    fn selective_repairs_union_holes_and_respect_handoff_deadlines() {
        let now = Instant::now();
        let mut pending = BTreeMap::new();
        let mut peers = std::array::from_fn(|_| Peer::new(([127, 0, 0, 1], 1).into(), now));
        let report = Report {
            observed: 4,
            limit: WINDOW,
            retained: 0b1110,
            ..Report::default()
        };
        peers[0].update(report, now, 4);
        peers[1].update(report, now, 4);
        let repair = repairs(
            &peers,
            4,
            Policy::Selective,
            now,
            DATA_PER_TICK,
            &mut pending,
        );
        assert_eq!(
            repair
                .iter()
                .map(|data| (data.index, data.recipients))
                .collect::<Vec<_>>(),
            [(0, 3)]
        );
        // An earlier directed attempt to peer 0 is outstanding. Peer 1
        // need not wait for it or consume its retry credit.
        peers[0].sent_repair(0, now);
        assert_eq!(
            repairs(&peers, 4, Policy::Selective, now, 1, &mut pending)[0].recipients,
            2
        );
        assert_eq!(
            repairs(&peers, 4, Policy::Selective, now + RETRY, 1, &mut pending)[0].recipients,
            3
        );
        assert!(
            repairs(
                &peers,
                4,
                Policy::Selective,
                now + STALE + RETRY,
                1,
                &mut pending
            )
            .is_empty()
        );
    }

    #[test]
    fn briefly_holds_only_a_hole_another_receiver_might_share() {
        let now = Instant::now();
        let mut pending = BTreeMap::new();
        let mut peers = std::array::from_fn(|_| Peer::new(([127, 0, 0, 1], 1).into(), now));
        let report = Report {
            observed: 2,
            limit: WINDOW,
            retained: 0b10,
            ..Report::default()
        };
        peers[0].update(report, now, 2);
        peers[1].update(
            Report {
                limit: WINDOW,
                ..Report::default()
            },
            now,
            2,
        );
        assert!(repairs(&peers, 2, Policy::Selective, now, 1, &mut pending).is_empty());
        assert_eq!(
            repairs(
                &peers,
                2,
                Policy::Selective,
                now + MERGE_WAIT,
                1,
                &mut pending
            )[0]
            .recipients,
            1
        );
        peers[1].update(
            Report {
                serial: 1,
                ..report
            },
            now + MERGE_WAIT,
            2,
        );
        assert_eq!(
            repairs(
                &peers,
                2,
                Policy::Selective,
                now + MERGE_WAIT,
                1,
                &mut pending
            )[0]
            .recipients,
            3
        );
    }
}
