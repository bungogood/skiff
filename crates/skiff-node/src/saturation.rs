use std::io;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::payload::{block_user_bytes, max_command_bytes, pack};

const CORPUS_BYTES: usize = 256 * 1024;

/// Repeats a bounded, deterministic corpus of opaque SP1 blocks. No command
/// generation or compression is required inside the measured interval.
pub(crate) struct Backlog {
    blocks: Vec<(Bytes, u64)>,
    next: usize,
    duration: Duration,
    started: Option<(Instant, jiff::Timestamp)>,
    bytes: u64,
}

impl Backlog {
    pub(crate) fn new(
        duration: Duration,
        command_bytes: usize,
        max_payload: usize,
    ) -> io::Result<Self> {
        if command_bytes == 0 || command_bytes > max_command_bytes(max_payload) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "synthetic command exceeds payload limit",
            ));
        }
        let mut word = 1u64;
        let blocks = pack(
            (0..CORPUS_BYTES.div_ceil(command_bytes)).map(|_| {
                let mut command = vec![0; command_bytes];
                for chunk in command.chunks_mut(8) {
                    word ^= word << 13;
                    word ^= word >> 7;
                    word ^= word << 17;
                    chunk.copy_from_slice(&word.to_le_bytes()[..chunk.len()]);
                }
                Bytes::from(command)
            }),
            max_payload,
        )?;
        let blocks = blocks
            .into_iter()
            .map(|block| {
                let bytes = block_user_bytes(&block);
                (block, bytes)
            })
            .collect();
        Ok(Self {
            blocks,
            next: 0,
            duration,
            started: None,
            bytes: 0,
        })
    }
}

impl Iterator for Backlog {
    type Item = Bytes;

    fn next(&mut self) -> Option<Bytes> {
        let (started, wall_start) = *self.started.get_or_insert_with(|| {
            let wall_start = jiff::Timestamp::now();
            let started = Instant::now();
            println!("bench_offer_start unix_ns={}", wall_start.as_nanosecond());
            (started, wall_start)
        });
        if started.elapsed() >= self.duration {
            println!(
                "bench_offer_end unix_ns={} closed_unix_ns={} target_user_bytes={}",
                wall_start.as_nanosecond()
                    + i128::try_from(self.duration.as_nanos()).expect("duration fits i128"),
                jiff::Timestamp::now().as_nanosecond(),
                self.bytes
            );
            return None;
        }
        let (block, bytes) = &self.blocks[self.next];
        self.bytes += bytes;
        self.next = (self.next + 1) % self.blocks.len();
        Some(block.clone())
    }
}
