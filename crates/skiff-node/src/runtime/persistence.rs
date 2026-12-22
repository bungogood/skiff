use std::num::NonZeroUsize;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Entry, Event, HardState, LogIndex, LogRevision};
use skiff_storage::{Storage, wal_record_bytes};
use skiff_transport::protocol::MAX_COMMAND_BYTES;

use super::RuntimeError;
use crate::telemetry::Telemetry;

// Bounds all submitted writes, including the batch being synced and
// completions the runtime has not processed yet.
pub(crate) const DEFAULT_QUEUE_ENTRIES: usize = 4096;
pub(crate) const MAX_QUEUE_ENTRIES: usize = 65_536;

#[derive(Clone, Copy)]
pub(crate) struct WriterLimits {
    pub(crate) queue_entries: NonZeroUsize,
    pub(crate) group_entries: NonZeroUsize,
    pub(crate) queue_bytes: usize,
    pub(crate) group_bytes: usize,
}

pub(crate) fn max_wal_record_bytes() -> usize {
    record_bytes(MAX_COMMAND_BYTES)
}

fn record_bytes(command_len: usize) -> usize {
    wal_record_bytes(command_len).expect("runtime command fits the WAL") as usize
}

pub(crate) enum Write {
    HardState(HardState),
    Append(LogRevision, Entry),
    ReplaceSuffix(LogRevision, Entry),
}

impl Write {
    pub(super) fn is_barrier(&self) -> bool {
        match self {
            Self::Append(..) => false,
            Self::HardState(_) | Self::ReplaceSuffix(..) => true,
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Append(_, entry) | Self::ReplaceSuffix(_, entry) => {
                record_bytes(entry.command.len())
            }
            Self::HardState(_) => 0,
        }
    }
}

struct QueuedWrite {
    write: Write,
    bytes: usize,
}

pub(crate) struct Completion {
    event: Event,
    elapsed: Duration,
    durable: Option<LogIndex>,
    writes: usize,
    bytes: usize,
    checkpoint_sync_ns: Option<u64>,
}

impl Completion {
    pub(super) fn report(self, telemetry: &Telemetry) -> Event {
        if let Some(index) = self.durable {
            telemetry.log_persisted(self.elapsed, index, self.writes as u64, self.bytes);
            if let Some(sync_ns) = self.checkpoint_sync_ns {
                telemetry.wal_checkpoint(sync_ns);
            }
        } else {
            telemetry.hard_state_persisted(self.elapsed);
        }
        self.event
    }
}

pub(crate) trait Persistence {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError>;

    fn ready(&self) -> bool {
        true
    }

    fn pending(&self) -> usize {
        0
    }

    fn poll(&mut self, timeout: Duration) -> Result<Option<Completion>, RuntimeError> {
        if !timeout.is_zero() {
            thread::sleep(timeout);
        }
        Ok(None)
    }
}

// Inline persistence is the deterministic harness and synchronous comparison
// path. Both drivers use the same write and completion handling.
impl<S: Storage> Persistence for S {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        persist_one(self, write).map(Some)
    }
}

pub(crate) struct Writer {
    requests: SyncSender<QueuedWrite>,
    completions: Receiver<Result<Completion, RuntimeError>>,
    pending: usize,
    queue_entries: usize,
    pending_bytes: usize,
    byte_headroom_limit: usize,
    barrier: bool,
}

impl Writer {
    pub(crate) fn spawn<S: Storage + Send + 'static>(
        mut storage: S,
        limits: WriterLimits,
        group_delay: Duration,
    ) -> std::io::Result<Self> {
        let queue_entries = limits.queue_entries.get();
        let group_entries = limits.group_entries.get().min(queue_entries);
        let group_bytes = limits.group_bytes;
        let byte_headroom_limit = limits
            .queue_bytes
            .checked_sub(max_wal_record_bytes())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "WAL queue cannot hold one maximum record",
                )
            })?;
        let min_record_bytes = record_bytes(0);
        let (requests, incoming) = mpsc::sync_channel(queue_entries);
        let (outgoing, completions) = mpsc::sync_channel(queue_entries);
        thread::Builder::new()
            .name("skiff-storage".into())
            .spawn(move || {
                let mut next = None;
                let mut batch = Vec::with_capacity(group_entries);
                while let Some(QueuedWrite { write, mut bytes }) =
                    next.take().or_else(|| incoming.recv().ok())
                {
                    let result = match write {
                        Write::Append(revision, entry) => {
                            let started = Instant::now();
                            batch.push(entry);
                            while batch.len() < group_entries
                                && group_bytes.saturating_sub(bytes) >= min_record_bytes
                            {
                                let request = match incoming.try_recv() {
                                    Ok(write) => Some(write),
                                    Err(TryRecvError::Empty) => {
                                        let remaining =
                                            group_delay.saturating_sub(started.elapsed());
                                        if remaining.is_zero() {
                                            break;
                                        }
                                        incoming.recv_timeout(remaining).ok()
                                    }
                                    Err(TryRecvError::Disconnected) => break,
                                };
                                match request {
                                    Some(QueuedWrite {
                                        write: Write::Append(other, entry),
                                        bytes: entry_bytes,
                                    }) if other == revision
                                        && entry_bytes <= group_bytes - bytes =>
                                    {
                                        bytes += entry_bytes;
                                        batch.push(entry);
                                    }
                                    Some(write) => {
                                        next = Some(write);
                                        break;
                                    }
                                    None => break,
                                }
                            }
                            let result = persist_appends(&mut storage, revision, &batch, bytes);
                            batch.clear();
                            result
                        }
                        write => persist_one(&mut storage, write),
                    };
                    let failed = result.is_err();
                    if outgoing.send(result).is_err() || failed {
                        break;
                    }
                }
            })?;
        Ok(Self {
            requests,
            completions,
            pending: 0,
            queue_entries,
            pending_bytes: 0,
            byte_headroom_limit,
            barrier: false,
        })
    }
}

impl Persistence for Writer {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        debug_assert!(self.ready());
        let barrier = write.is_barrier();
        let bytes = write.bytes();
        if let Err(error) = self.requests.try_send(QueuedWrite { write, bytes }) {
            return Err(match error {
                TrySendError::Disconnected(_) => self
                    .completions
                    .try_iter()
                    .find_map(Result::err)
                    .unwrap_or_else(|| RuntimeError::new("storage writer stopped unexpectedly")),
                TrySendError::Full(_) => RuntimeError::new("storage queue capacity exceeded"),
            });
        }
        self.pending += 1;
        self.pending_bytes += bytes;
        self.barrier = barrier;
        Ok(None)
    }

    fn ready(&self) -> bool {
        // The next accepted core event may emit a maximum-sized record.
        !self.barrier
            && self.pending < self.queue_entries
            && self.pending_bytes <= self.byte_headroom_limit
    }

    fn pending(&self) -> usize {
        self.pending
    }

    fn poll(&mut self, timeout: Duration) -> Result<Option<Completion>, RuntimeError> {
        match self.completions.recv_timeout(timeout) {
            Ok(result) => {
                let completion = result?;
                self.pending -= completion.writes;
                self.pending_bytes -= completion.bytes;
                if self.pending == 0 {
                    self.barrier = false;
                }
                Ok(Some(completion))
            }
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Disconnected) => {
                Err(RuntimeError::new("storage writer stopped unexpectedly"))
            }
        }
    }
}

fn persist_one(storage: &mut impl Storage, write: Write) -> Result<Completion, RuntimeError> {
    let started = Instant::now();
    let bytes = write.bytes();
    let (event, durable) = match write {
        Write::HardState(state) => {
            storage
                .persist_hard_state(state)
                .map_err(|error| RuntimeError::storage("hard-state persistence", error))?;
            (Event::HardStatePersisted(state), None)
        }
        Write::Append(revision, entry) => {
            return persist_appends(storage, revision, std::slice::from_ref(&entry), bytes);
        }
        Write::ReplaceSuffix(revision, entry) => {
            storage
                .replace_log_suffix(&entry)
                .map_err(|error| RuntimeError::storage("log suffix replacement", error))?;
            (Event::LogSuffixReplaced(revision), Some(entry.index))
        }
    };
    Ok(Completion {
        event,
        elapsed: started.elapsed(),
        durable,
        writes: 1,
        bytes,
        checkpoint_sync_ns: None,
    })
}

fn persist_appends(
    storage: &mut impl Storage,
    revision: LogRevision,
    batch: &[Entry],
    bytes: usize,
) -> Result<Completion, RuntimeError> {
    let started = Instant::now();
    storage
        .append_log(batch)
        .map_err(|error| RuntimeError::storage("log append", error))?;
    let through = storage
        .sync_log()
        .map_err(|error| RuntimeError::storage("log synchronization", error))?;
    Ok(Completion {
        event: Event::LogDurable { revision, through },
        elapsed: started.elapsed(),
        durable: Some(through),
        writes: batch.len(),
        bytes,
        checkpoint_sync_ns: storage.last_checkpoint_sync_ns(),
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use skiff_storage::MemoryStorage;

    use super::*;

    #[test]
    fn encoded_bytes_split_groups_and_release_queue_credit_on_completion() {
        let mut writer = Writer::spawn(
            MemoryStorage::default(),
            WriterLimits {
                queue_entries: 16.try_into().unwrap(),
                group_entries: 16.try_into().unwrap(),
                queue_bytes: max_wal_record_bytes() + 128,
                group_bytes: 112,
            },
            Duration::from_secs(30),
        )
        .unwrap();
        // Aligned WAL sizes are 72, 48, and 32, including headers and checksums.
        for (index, length) in [(1, 33), (2, 16), (3, 0)] {
            writer
                .submit(Write::Append(
                    LogRevision::INITIAL,
                    Entry {
                        index,
                        term: 1,
                        command: vec![0; length].into(),
                    },
                ))
                .unwrap();
        }
        assert!(!writer.ready());
        let completion = writer.poll(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(completion.bytes, 72);
        assert_eq!(
            completion.event,
            Event::LogDurable {
                revision: LogRevision::INITIAL,
                through: 1
            }
        );
        assert!(writer.ready());
        writer
            .submit(Write::HardState(HardState {
                current_term: 2,
                voted_for: None,
            }))
            .unwrap();
        let completion = writer.poll(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(completion.bytes, 80);
        assert_eq!(
            completion.event,
            Event::LogDurable {
                revision: LogRevision::INITIAL,
                through: 3
            }
        );
        assert_eq!(writer.pending_bytes, 0);
    }

    #[test]
    fn a_barrier_closes_a_partial_group_without_waiting_for_the_deadline() {
        let mut writer = Writer::spawn(
            MemoryStorage::default(),
            WriterLimits {
                queue_entries: 16.try_into().unwrap(),
                group_entries: 8.try_into().unwrap(),
                queue_bytes: 4096,
                group_bytes: 4096,
            },
            Duration::from_secs(30),
        )
        .unwrap();
        for index in 1..=2 {
            writer
                .submit(Write::Append(
                    LogRevision::INITIAL,
                    Entry {
                        index,
                        term: 1,
                        command: Bytes::new(),
                    },
                ))
                .unwrap();
        }
        let state = HardState {
            current_term: 2,
            voted_for: None,
        };
        writer.submit(Write::HardState(state)).unwrap();
        assert!(!writer.ready());

        let timeout = Duration::from_secs(5);
        let completion = writer.poll(timeout).unwrap().unwrap();
        assert_eq!(completion.writes, 2);
        assert_eq!(
            completion.event,
            Event::LogDurable {
                revision: LogRevision::INITIAL,
                through: 2,
            }
        );
        assert!(!writer.ready());
        let completion = writer.poll(timeout).unwrap().unwrap();
        assert_eq!(completion.event, Event::HardStatePersisted(state));
        assert!(writer.ready());
    }
}
