use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Entry, Event, LogRevision, Write};
use skiff_storage::{Storage, wal_record_bytes};
use skiff_transport::protocol::MAX_COMMAND_BYTES;

use super::RuntimeError;
use crate::telemetry::Telemetry;

#[derive(Clone, Copy)]
pub(crate) struct WriterLimits {
    pub(crate) queue_bytes: usize,
    pub(crate) group_bytes: usize,
}

pub(crate) fn max_wal_record_bytes() -> usize {
    record_bytes(MAX_COMMAND_BYTES)
}

pub(super) fn record_bytes(command_len: usize) -> usize {
    wal_record_bytes(command_len).expect("runtime command fits the WAL") as usize
}

fn write_bytes(write: &Write) -> usize {
    match write {
        Write::Append(_, entry) | Write::ReplaceSuffix(_, entry) => {
            record_bytes(entry.command.len())
        }
        Write::HardState(_) => 0,
    }
}

struct QueuedWrite {
    write: Write,
    bytes: usize,
}

enum WriteGroup {
    Appends {
        revision: LogRevision,
        bytes: usize,
        collection: CollectionTiming,
    },
    Barrier(Write),
}

struct CollectionTiming {
    reason: &'static str,
    elapsed: Duration,
}

struct GroupCollector {
    incoming: Receiver<Vec<QueuedWrite>>,
    chunk: std::vec::IntoIter<QueuedWrite>,
    next: Option<QueuedWrite>,
    bytes: usize,
    delay: Duration,
}

impl GroupCollector {
    fn receive<E>(
        &mut self,
        recv: impl FnOnce(&Receiver<Vec<QueuedWrite>>) -> Result<Vec<QueuedWrite>, E>,
    ) -> Result<QueuedWrite, E> {
        if let Some(write) = self.chunk.next() {
            return Ok(write);
        }
        self.chunk = recv(&self.incoming)?.into_iter();
        Ok(self.chunk.next().expect("submitted batches are nonempty"))
    }

    fn next_group(&mut self, batch: &mut Vec<Entry>) -> Option<WriteGroup> {
        let QueuedWrite { write, mut bytes } = self
            .next
            .take()
            .or_else(|| self.receive(Receiver::recv).ok())?;
        let Write::Append(revision, entry) = write else {
            return Some(WriteGroup::Barrier(write));
        };
        let started = Instant::now();
        batch.push(entry);
        let min_record_bytes = record_bytes(0);
        let reason = loop {
            if self.bytes.saturating_sub(bytes) < min_record_bytes {
                break "byte_cap";
            }
            let request = match self.receive(Receiver::try_recv) {
                Ok(write) => write,
                Err(TryRecvError::Empty) => {
                    let remaining = self.delay.saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        break "input_timeout";
                    }
                    match self.receive(|incoming| incoming.recv_timeout(remaining)) {
                        Ok(write) => write,
                        Err(RecvTimeoutError::Timeout) => break "input_timeout",
                        Err(RecvTimeoutError::Disconnected) => break "disconnected",
                    }
                }
                Err(TryRecvError::Disconnected) => break "disconnected",
            };
            match request {
                QueuedWrite {
                    write: Write::Append(other, entry),
                    bytes: entry_bytes,
                } if other == revision && entry_bytes <= self.bytes - bytes => {
                    bytes += entry_bytes;
                    batch.push(entry);
                }
                write => {
                    let reason = match &write.write {
                        Write::Append(other, _) if *other != revision => "revision",
                        Write::Append(..) => "byte_cap",
                        _ => "barrier",
                    };
                    self.next = Some(write);
                    break reason;
                }
            }
        };
        Some(WriteGroup::Appends {
            revision,
            bytes,
            collection: CollectionTiming {
                reason,
                elapsed: started.elapsed(),
            },
        })
    }
}

type Completed = Result<Completion, RuntimeError>;

pub(crate) struct Completion {
    event: Event,
    elapsed: Duration,
    writes: usize,
    bytes: usize,
    checkpoint_sync_ns: Option<u64>,
    finished: Instant,
    collection: Option<CollectionTiming>,
}

impl Completion {
    pub(super) fn report(self, telemetry: &Telemetry) -> Event {
        if !telemetry.enabled() {
            return self.event;
        }
        telemetry.wal_phase("completion_pickup", self.finished.elapsed(), None);
        if let Some(collection) = self.collection {
            telemetry.wal_phase("collection", collection.elapsed, Some(collection.reason));
        }
        let phase = match self.event {
            Event::HardStatePersisted(_) => "hard_state",
            Event::LogSuffixReplaced(_) => "replace_suffix",
            _ => "append_group",
        };
        telemetry.wal_phase(phase, self.elapsed, None);
        if !matches!(self.event, Event::HardStatePersisted(_)) {
            telemetry.log_persisted(self.writes as u64, self.bytes);
        }
        if let Some(sync_ns) = self.checkpoint_sync_ns {
            telemetry.wal_phase("checkpoint", Duration::from_nanos(sync_ns), None);
        }
        self.event
    }

    fn collected(mut self, collection: CollectionTiming) -> Self {
        self.collection = Some(collection);
        self
    }
}

pub(crate) trait Persistence {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError>;

    fn flush(&mut self) -> Result<(), RuntimeError> {
        Ok(())
    }

    fn ready(&self) -> bool {
        true
    }

    fn blocked_reason(&self) -> Option<&'static str> {
        (!self.ready()).then_some("other")
    }

    fn pending_bytes(&self) -> usize {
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
    requests: Sender<Vec<QueuedWrite>>,
    completions: Receiver<Result<Completion, RuntimeError>>,
    worker: thread::JoinHandle<()>,
    staged: Vec<QueuedWrite>,
    staged_bytes: usize,
    group_bytes: usize,
    pending: usize,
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
        let byte_headroom_limit = limits
            .queue_bytes
            .checked_sub(max_wal_record_bytes())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "WAL queue cannot hold one maximum record",
                )
            })?;
        // Credits cover both channels, staged writes, and the in-flight group.
        // Even an empty command consumes a WAL record; at most one hard-state
        // barrier can be pending and it blocks further submissions.
        let (requests, incoming) = mpsc::channel();
        let (outgoing, completions) = mpsc::channel();
        let mut groups = GroupCollector {
            incoming,
            chunk: Vec::new().into_iter(),
            next: None,
            bytes: limits.group_bytes,
            delay: group_delay,
        };
        let worker = thread::Builder::new()
            .name("skiff-storage".into())
            .spawn(move || {
                let mut batch = Vec::new();
                while let Some(group) = groups.next_group(&mut batch) {
                    let result = match group {
                        WriteGroup::Appends {
                            revision,
                            bytes,
                            collection,
                        } => {
                            let result = persist_appends(&mut storage, revision, &batch, bytes)
                                .map(|completion| completion.collected(collection));
                            batch.clear();
                            result
                        }
                        WriteGroup::Barrier(write) => persist_one(&mut storage, write),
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
            worker,
            staged: Vec::new(),
            staged_bytes: 0,
            group_bytes: limits.group_bytes,
            pending: 0,
            pending_bytes: 0,
            byte_headroom_limit,
            barrier: false,
        })
    }

    pub(super) fn finish(mut self) -> Result<(), RuntimeError> {
        let flushed = self.flush();
        drop(self.requests);
        let stopped = self
            .worker
            .join()
            .map_err(|_| RuntimeError::new("storage writer panicked"));
        flushed.and(stopped)?;
        self.completions
            .try_iter()
            .find_map(Result::err)
            .map_or(Ok(()), Err)
    }

    fn send_batch(&self, batch: Vec<QueuedWrite>) -> Result<(), RuntimeError> {
        self.requests.send(batch).map_err(|_| {
            self.completions
                .try_iter()
                .find_map(Result::err)
                .unwrap_or_else(|| RuntimeError::new("storage writer stopped unexpectedly"))
        })
    }
}

impl Persistence for Writer {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        if let Some(reason) = self.blocked_reason() {
            return Err(RuntimeError::new(format!(
                "storage writer blocked: {reason}"
            )));
        }
        let barrier = write.is_barrier();
        let bytes = write_bytes(&write);
        let queued = QueuedWrite { write, bytes };
        if barrier {
            self.flush()?;
            self.send_batch(vec![queued])?;
        } else {
            if bytes > self.group_bytes - self.staged_bytes {
                self.flush()?;
            }
            self.staged.push(queued);
            self.staged_bytes += bytes;
            if self.staged_bytes >= self.group_bytes {
                self.flush()?;
            }
        }
        self.pending += 1;
        self.pending_bytes += bytes;
        self.barrier = barrier;
        Ok(None)
    }

    fn flush(&mut self) -> Result<(), RuntimeError> {
        self.staged_bytes = 0;
        if !self.staged.is_empty() {
            let batch = std::mem::take(&mut self.staged);
            self.send_batch(batch)?;
        }
        Ok(())
    }

    fn ready(&self) -> bool {
        self.blocked_reason().is_none()
    }

    fn blocked_reason(&self) -> Option<&'static str> {
        // The next accepted core event may emit a maximum-sized record.
        if self.barrier {
            Some("barrier")
        } else if self.pending_bytes > self.byte_headroom_limit {
            Some("byte_credit")
        } else {
            None
        }
    }

    fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    fn poll(&mut self, timeout: Duration) -> Result<Option<Completion>, RuntimeError> {
        self.flush()?;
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
    let bytes = write_bytes(&write);
    let event = match write {
        Write::HardState(state) => {
            storage
                .persist_hard_state(state)
                .map_err(|error| RuntimeError::caused_by("hard-state persistence", error))?;
            Event::HardStatePersisted(state)
        }
        Write::Append(revision, entry) => {
            return persist_appends(storage, revision, std::slice::from_ref(&entry), bytes);
        }
        Write::ReplaceSuffix(revision, entry) => {
            storage
                .replace_log_suffix(&entry)
                .map_err(|error| RuntimeError::caused_by("log suffix replacement", error))?;
            Event::LogSuffixReplaced(revision)
        }
    };
    Ok(Completion {
        event,
        elapsed: started.elapsed(),
        writes: 1,
        bytes,
        checkpoint_sync_ns: None,
        finished: Instant::now(),
        collection: None,
    })
}

fn persist_appends(
    storage: &mut impl Storage,
    revision: LogRevision,
    batch: &[Entry],
    bytes: usize,
) -> Completed {
    let started = Instant::now();
    storage
        .append_log(batch)
        .map_err(|error| RuntimeError::caused_by("log append", error))?;
    let through = storage
        .sync_log()
        .map_err(|error| RuntimeError::caused_by("log synchronization", error))?;
    Ok(Completion {
        event: Event::LogDurable { revision, through },
        elapsed: started.elapsed(),
        writes: batch.len(),
        bytes,
        checkpoint_sync_ns: storage.last_checkpoint_sync_ns(),
        finished: Instant::now(),
        collection: None,
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use skiff_core::HardState;
    use skiff_storage::MemoryStorage;

    use super::*;

    #[test]
    fn encoded_bytes_split_groups_and_release_queue_credit_on_completion() {
        let mut writer = Writer::spawn(
            MemoryStorage::default(),
            WriterLimits {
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
        assert_eq!(writer.staged.len(), 2);
        assert_eq!(writer.staged_bytes, 80);
        assert_eq!(writer.pending_bytes(), 152);
        assert!(!writer.ready());
        let completion = writer.poll(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(completion.bytes, 72);
        assert_eq!(completion.collection.as_ref().unwrap().reason, "byte_cap");
        assert_eq!(
            completion.event,
            Event::LogDurable {
                revision: LogRevision::INITIAL,
                through: 1
            }
        );
        assert!(writer.ready());
        assert_eq!(writer.pending_bytes(), 80);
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
        assert_eq!(writer.pending_bytes(), 0);
    }

    #[test]
    fn a_barrier_closes_a_partial_group_without_waiting_for_the_deadline() {
        let mut writer = Writer::spawn(
            MemoryStorage::default(),
            WriterLimits {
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
