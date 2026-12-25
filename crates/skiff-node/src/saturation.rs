use std::io;
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::payload::{block_user_bytes, max_command_bytes, pack};

const CORPUS_BYTES: usize = 256 * 1024;

#[derive(Clone, Copy, Default, clap::ValueEnum)]
pub(crate) enum BenchmarkCorpus {
    #[default]
    Pseudorandom,
    RepeatedHalf,
}

/// Repeats a bounded, deterministic corpus of opaque SP1 blocks. No command
/// generation or compression is required inside the measured interval.
pub(crate) struct Backlog {
    blocks: Vec<(Bytes, u64)>,
    tail: Vec<(Bytes, u64)>,
    remaining_cycles: Option<u64>,
    rate: Option<NonZeroU64>,
    next: usize,
    duration: Duration,
    started: Option<(Instant, jiff::Timestamp)>,
    bytes: u64,
    closed: bool,
}

impl Backlog {
    pub(crate) fn new(
        duration: Duration,
        command_bytes: usize,
        max_payload: usize,
        rate: Option<NonZeroU64>,
        corpus: BenchmarkCorpus,
    ) -> io::Result<Self> {
        if command_bytes == 0 || command_bytes > max_command_bytes(max_payload) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "synthetic command exceeds payload limit",
            ));
        }
        let unique_bytes = match corpus {
            BenchmarkCorpus::Pseudorandom => command_bytes,
            BenchmarkCorpus::RepeatedHalf => command_bytes.div_ceil(2),
        };
        let mut word = 1u64;
        let commands: Vec<_> = (0..CORPUS_BYTES.div_ceil(command_bytes))
            .map(|_| {
                let mut command = vec![0; command_bytes];
                for chunk in command[..unique_bytes].chunks_mut(8) {
                    word ^= word << 13;
                    word ^= word >> 7;
                    word ^= word << 17;
                    chunk.copy_from_slice(&word.to_le_bytes()[..chunk.len()]);
                }
                command.copy_within(..command_bytes - unique_bytes, unique_bytes);
                Bytes::from(command)
            })
            .collect();
        let (remaining_cycles, tail) = if let Some(rate) = rate {
            let width = command_bytes as u64;
            let target = rate
                .get()
                .checked_mul(duration.as_secs())
                .filter(|bytes| *bytes != 0 && rate.get().is_multiple_of(width))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "offer must fit in bytes and send whole commands per second",
                    )
                })?;
            let total_commands = target / width;
            let cycle = commands.len() as u64;
            let remainder =
                usize::try_from(total_commands % cycle).expect("remainder fits the corpus");
            (
                Some(total_commands / cycle),
                packed(&commands[..remainder], max_payload)?,
            )
        } else {
            (None, Vec::new())
        };
        Ok(Self {
            blocks: packed(&commands, max_payload)?,
            tail,
            remaining_cycles,
            rate,
            next: 0,
            duration,
            started: None,
            bytes: 0,
            closed: false,
        })
    }

    pub(crate) fn next_ready(&mut self, now: Instant) -> Option<Bytes> {
        if self.closed {
            return None;
        }
        let (started, wall_start) = *self.started.get_or_insert_with(|| {
            let wall_start = jiff::Timestamp::now();
            println!("bench_offer_start unix_ns={}", wall_start.as_nanosecond());
            (now, wall_start)
        });
        let elapsed = now.duration_since(started);
        let blocks = if self.remaining_cycles == Some(0) {
            &self.tail
        } else {
            &self.blocks
        };
        if self.rate.is_none() && elapsed >= self.duration
            || self.remaining_cycles == Some(0) && self.next == self.tail.len()
        {
            println!(
                "bench_offer_end unix_ns={} closed_unix_ns={} target_user_bytes={}",
                wall_start.as_nanosecond()
                    + i128::try_from(self.duration.as_nanos()).expect("duration fits i128"),
                jiff::Timestamp::now().as_nanosecond(),
                self.bytes
            );
            self.closed = true;
            return None;
        }
        let (block, bytes) = &blocks[self.next];
        if let Some(rate) = self.rate
            && u128::from(self.bytes + bytes) * 1_000_000_000
                > elapsed.as_nanos().saturating_mul(u128::from(rate.get()))
        {
            return None;
        }
        self.bytes += bytes;
        self.next += 1;
        if self.remaining_cycles != Some(0) && self.next == blocks.len() {
            self.next = 0;
            if let Some(cycles) = &mut self.remaining_cycles {
                *cycles -= 1;
            }
        }
        Some(block.clone())
    }

    pub(crate) fn finished(&self) -> bool {
        self.closed
    }
}

fn packed(commands: &[Bytes], max_payload: usize) -> io::Result<Vec<(Bytes, u64)>> {
    Ok(pack(commands.iter().cloned(), max_payload)?
        .into_iter()
        .map(|block| {
            let bytes = block_user_bytes(&block);
            (block, bytes)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fixed_offer_starts_empty_and_finishes_with_exact_user_bytes() {
        let rate = NonZeroU64::new(1_235 * 256).unwrap();
        let second = Duration::from_secs(1);
        let mut backlog = Backlog::new(
            second,
            256,
            1_340,
            Some(rate),
            BenchmarkCorpus::Pseudorandom,
        )
        .unwrap();
        let start = Instant::now();
        assert_eq!(backlog.next_ready(start), None);
        let mut supplied = 0;
        while let Some(block) = backlog.next_ready(start + second / 2) {
            supplied += block_user_bytes(&block);
        }
        assert!((1..=rate.get() / 2).contains(&supplied));
        assert!(!backlog.finished());
        while let Some(block) = backlog.next_ready(start + second) {
            supplied += block_user_bytes(&block);
        }
        assert!(backlog.finished());
        assert_eq!(supplied, rate.get());
    }

    #[test]
    fn repeated_half_changes_encoding_size_without_changing_user_bytes() {
        let make = |corpus| Backlog::new(Duration::from_secs(1), 256, 1_340, None, corpus).unwrap();
        let totals = |backlog: Backlog| {
            backlog
                .blocks
                .iter()
                .fold((0, 0), |(encoded, raw), (block, bytes)| {
                    (encoded + block.len(), raw + bytes)
                })
        };
        let (random, random_raw) = totals(make(BenchmarkCorpus::Pseudorandom));
        let (repeated, repeated_raw) = totals(make(BenchmarkCorpus::RepeatedHalf));
        assert_eq!(random_raw, repeated_raw);
        assert!(repeated * 3 < random * 2);
    }
}
