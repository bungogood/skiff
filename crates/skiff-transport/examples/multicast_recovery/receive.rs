use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use skiff_transport::{Datagram, DatagramTransport, Error, UdpTransport};

use super::wire::{DATA_BYTES, Packet, Report, WINDOW, decode};
use super::{Scenario, wait_limit};

const REPORT_INTERVAL: Duration = Duration::from_millis(2);
const PAUSE: Duration = Duration::from_millis(200);
const FAULT_AT: u32 = 512;

#[derive(Default)]
pub struct Counts {
    pub duplicates: usize,
    pub beyond_credit: usize,
    pub injected_loss: usize,
    pub resumed: Option<Instant>,
}

pub struct Receiver<T> {
    pub live: Option<UdpTransport>,
    pub direct: T,
    pub address: SocketAddr,
}

#[derive(Default)]
struct Window {
    prefix: u32,
    observed: u32,
    retained: u128,
}

impl Window {
    fn receive(&mut self, index: u32, counts: &mut Counts) {
        self.observed = self.observed.max(index + 1);
        if index < self.prefix {
            counts.duplicates += 1;
            return;
        }
        let offset = index - self.prefix;
        if offset >= WINDOW {
            counts.beyond_credit += 1;
            return;
        }
        let bit = 1 << offset;
        if self.retained & bit != 0 {
            counts.duplicates += 1;
        }
        self.retained |= bit;
        let contiguous = self.retained.trailing_ones();
        self.prefix += contiguous;
        self.retained = self.retained.checked_shr(contiguous).unwrap_or(0);
    }
}

impl<T: DatagramTransport> Receiver<T> {
    pub fn run(
        mut self,
        id: usize,
        publisher: SocketAddr,
        scenario: Scenario,
        total: u32,
        stop: &AtomicBool,
    ) -> Result<Counts, Error> {
        let started = Instant::now();
        let mut window = Window::default();
        let mut counts = Counts::default();
        let mut inbound = VecDeque::new();
        let mut next_report = started;
        let mut serial = 0;
        let mut lost_repair = false;
        let mut mute_until = None;

        while !stop.load(Ordering::Relaxed) && started.elapsed() < wait_limit(total) {
            let mut activity = false;
            let sockets = self
                .live
                .iter_mut()
                .map(|socket| socket as &mut dyn DatagramTransport)
                .chain(std::iter::once(
                    &mut self.direct as &mut dyn DatagramTransport,
                ));
            for socket in sockets {
                match socket.try_receive_into(64, DATA_BYTES, &mut inbound) {
                    Ok(()) => activity = true,
                    Err(Error::WouldBlock) => continue,
                    Err(error) => return Err(error),
                }
                for frame in inbound.drain(..) {
                    if frame.source != publisher || frame.truncated {
                        continue;
                    }
                    match decode(frame.bytes.as_ref()) {
                        Some(Packet::Probe(tip)) if tip <= total => {
                            window.observed = window.observed.max(tip);
                            next_report = Instant::now();
                        }
                        Some(Packet::Data { index, repair }) if index < total => {
                            if scenario == Scenario::SharedLoss
                                && index == FAULT_AT
                                && id < 2
                                && (!repair || (id == 0 && !lost_repair))
                            {
                                lost_repair |= repair;
                                counts.injected_loss += 1;
                                continue;
                            }
                            if scenario == Scenario::TailLoss
                                && id == 0
                                && !repair
                                && index == total - 1
                            {
                                counts.injected_loss += 1;
                                continue;
                            }
                            if id == 0 && index >= FAULT_AT {
                                if scenario == Scenario::Pause && counts.resumed.is_none() {
                                    thread::sleep(PAUSE);
                                    counts.resumed = Some(Instant::now());
                                    next_report = Instant::now();
                                }
                                if scenario == Scenario::FeedbackLoss && mute_until.is_none() {
                                    mute_until = Some(Instant::now() + Duration::from_millis(40));
                                }
                            }
                            window.receive(index, &mut counts);
                        }
                        _ => {}
                    }
                }
            }

            let now = Instant::now();
            if now >= next_report && mute_until.is_none_or(|until| now >= until) {
                let frame = Report {
                    serial,
                    prefix: window.prefix,
                    observed: window.observed,
                    limit: window.prefix + WINDOW,
                    retained: window.retained,
                }
                .encode();
                match self.direct.try_send(&[Datagram {
                    destination: publisher,
                    bytes: &frame,
                }]) {
                    Ok(_) | Err(Error::WouldBlock) => {}
                    Err(error) => return Err(error),
                }
                serial += 1;
                next_report = now + REPORT_INTERVAL;
            }
            if !activity {
                thread::sleep(Duration::from_micros(100));
            }
        }
        Ok(counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receiver_retains_reordering_but_never_beyond_credit() {
        let mut window = Window::default();
        let mut counts = Counts::default();
        for index in 1..=WINDOW {
            window.receive(index, &mut counts);
        }
        assert_eq!(counts.beyond_credit, 1);
        assert_eq!(window.prefix, 0);
        window.receive(0, &mut counts);
        assert_eq!(window.prefix, WINDOW);
        assert_eq!(window.retained, 0);
        window.receive(0, &mut counts);
        assert_eq!(counts.duplicates, 1);
    }
}
