use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use skiff_transport::{Datagram, DatagramTransport, Error, Frame, UdpTransport};

use super::wire::{BODY_MARKER, DATA_BYTES, Packet, Report, WINDOW, decode};
use super::{Scenario, wait_limit};

const REPORT_INTERVAL: Duration = Duration::from_millis(2);
const PAUSE: Duration = Duration::from_millis(200);
const FAULT_AT: u32 = 512;

#[derive(Default)]
pub struct Counts {
    pub duplicates: usize,
    pub beyond_credit: usize,
    pub injected_loss: usize,
    pub reports_sent: usize,
    pub final_report_drops: usize,
    pub resumed: Option<Instant>,
}

pub struct Receiver<T> {
    pub live: Option<UdpTransport>,
    pub direct: T,
    pub address: SocketAddr,
}

struct Window {
    prefix: u32,
    observed: u32,
    retained: u128,
    bodies: [Option<Frame>; WINDOW as usize],
}

impl Default for Window {
    fn default() -> Self {
        Self {
            prefix: 0,
            observed: 0,
            retained: 0,
            bodies: std::array::from_fn(|_| None),
        }
    }
}

impl Window {
    fn status(&self) -> Report {
        Report {
            prefix: self.prefix,
            observed: self.observed,
            limit: self.prefix + WINDOW,
            retained: self.retained,
            ..Report::default()
        }
    }

    fn receive(&mut self, index: u32, body: Frame, counts: &mut Counts) -> Result<(), Error> {
        self.observed = self.observed.max(index + 1);
        if index < self.prefix {
            counts.duplicates += 1;
            return Ok(());
        }
        let offset = index - self.prefix;
        if offset >= WINDOW {
            counts.beyond_credit += 1;
            return Ok(());
        }
        let bit = 1 << offset;
        if self.retained & bit != 0 {
            counts.duplicates += 1;
            return Ok(());
        }
        self.bodies[(index % WINDOW) as usize] = Some(body);
        self.retained |= bit;
        let contiguous = self.retained.trailing_ones();
        for index in self.prefix..self.prefix + contiguous {
            let body = self.bodies[(index % WINDOW) as usize]
                .take()
                .expect("retained bitmap has a body");
            if body.as_ref()[BODY_MARKER..] != index.to_le_bytes() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("record {index} has the wrong payload marker"),
                )
                .into());
            }
        }
        self.prefix += contiguous;
        self.retained = self.retained.checked_shr(contiguous).unwrap_or(0);
        Ok(())
    }
}

impl<T: DatagramTransport> Receiver<T> {
    fn send_report(
        &mut self,
        publisher: SocketAddr,
        report: Report,
        counts: &mut Counts,
    ) -> Result<bool, Error> {
        let frame = report.encode();
        match self.direct.try_send(&[Datagram {
            destination: publisher,
            bytes: &frame,
        }]) {
            Ok(n) => {
                counts.reports_sent += n;
                Ok(n == 1)
            }
            Err(Error::WouldBlock) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub fn run(
        mut self,
        id: usize,
        publisher: SocketAddr,
        scenario: Scenario,
        total: u32,
        periodic_reports: bool,
        stop: &AtomicBool,
    ) -> Result<Counts, Error> {
        let started = Instant::now();
        let mut window = Window::default();
        let mut counts = Counts::default();
        let mut inbound = VecDeque::new();
        let mut next_report = started;
        let mut serial = 0;
        let mut last_report = None;
        let mut solicited = false;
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
                            solicited = true;
                        }
                        Some(Packet::Data { index, repair }) if index < total => {
                            if scenario == Scenario::CreditStall && !repair && index < WINDOW {
                                counts.injected_loss += 1;
                                continue;
                            }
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
                            window.receive(index, frame.bytes, &mut counts)?;
                        }
                        _ => {}
                    }
                }
            }

            let now = Instant::now();
            let status = window.status();
            if now >= next_report
                && mute_until.is_none_or(|until| now >= until)
                && (periodic_reports || solicited || last_report != Some(status))
            {
                let drop_report = scenario == Scenario::FinalReportLoss
                    && id == 0
                    && status.prefix == total
                    && counts.final_report_drops == 0;
                // A dropped report looks accepted to the receiver.
                counts.final_report_drops += usize::from(drop_report);
                if drop_report
                    || self.send_report(publisher, Report { serial, ..status }, &mut counts)?
                {
                    last_report = Some(status);
                    solicited = false;
                    serial += 1;
                }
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
    use crate::wire::data_frames;

    fn body(index: u32) -> Frame {
        data_frames(std::iter::once(index), false).into()
    }

    #[test]
    fn receiver_retains_reordering_but_never_beyond_credit() {
        let mut window = Window::default();
        let mut counts = Counts::default();
        for index in 1..=WINDOW {
            window.receive(index, body(index), &mut counts).unwrap();
        }
        assert_eq!(counts.beyond_credit, 1);
        assert_eq!(window.prefix, 0);
        window.receive(0, body(0), &mut counts).unwrap();
        assert_eq!(window.prefix, WINDOW);
        assert_eq!(window.retained, 0);
        window.receive(0, body(0), &mut counts).unwrap();
        assert_eq!(counts.duplicates, 1);
        window
            .receive(WINDOW + 1, body(WINDOW + 2), &mut counts)
            .unwrap();
        assert!(window.receive(WINDOW, body(WINDOW), &mut counts).is_err());
    }
}
