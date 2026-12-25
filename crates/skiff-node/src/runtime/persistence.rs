use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Entry, Event, HardState, LogIndex, LogRevision};
use skiff_storage::{MemoryStorage, PreparedLog, Storage, wal_record_bytes};
use skiff_transport::protocol::{MAX_COMMAND_BYTES, WireDomain};

use super::RuntimeError;
use crate::telemetry::Telemetry;

// Bounds all submitted writes, including the batch being synced and
// completions the runtime has not processed yet.
pub(crate) const DEFAULT_QUEUE_ENTRIES: usize = 4096;
pub(crate) const MAX_QUEUE_ENTRIES: usize = 524_288;
const SUBMISSION_BATCH: usize = 64;
// A volatile node has no archived log reader or snapshot path. Stop the lab
// run before it can retain an unbounded log or discard entries needed for repair.
const LAB_LOG_ENTRIES: LogIndex = 262_144;

#[derive(Clone, Copy)]
pub(crate) struct WriterLimits {
    pub(crate) queue_entries: NonZeroUsize,
    pub(crate) group_entries: NonZeroUsize,
    pub(crate) queue_bytes: usize,
    pub(crate) group_bytes: usize,
    pub(crate) prepare_ahead: bool,
    pub(crate) batch_submissions: bool,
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

enum Request {
    One(QueuedWrite),
    Batch(std::vec::IntoIter<QueuedWrite>),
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
    input_wait: Duration,
    started: Instant,
    finished: Instant,
}

struct GroupCollector {
    incoming: Receiver<Request>,
    chunk: std::vec::IntoIter<QueuedWrite>,
    next: Option<QueuedWrite>,
    entries: usize,
    bytes: usize,
    delay: Duration,
}

impl GroupCollector {
    fn receive<E>(
        &mut self,
        recv: impl FnOnce(&Receiver<Request>) -> Result<Request, E>,
    ) -> Result<QueuedWrite, E> {
        if let Some(write) = self.chunk.next() {
            return Ok(write);
        }
        match recv(&self.incoming)? {
            Request::One(write) => Ok(write),
            Request::Batch(mut chunk) => {
                let first = chunk.next().expect("submitted batches are nonempty");
                self.chunk = chunk;
                Ok(first)
            }
        }
    }

    fn next_group(
        &mut self,
        disk_ready: impl Fn() -> bool,
        mut append: impl FnMut(Entry) -> Result<(), RuntimeError>,
    ) -> Result<Option<WriteGroup>, RuntimeError> {
        let waiting_since = Instant::now();
        let Some(QueuedWrite { write, mut bytes }) = self
            .next
            .take()
            .or_else(|| self.receive(Receiver::recv).ok())
        else {
            return Ok(None);
        };
        let Write::Append(revision, entry) = write else {
            return Ok(Some(WriteGroup::Barrier(write)));
        };
        let started = Instant::now();
        append(entry)?;
        let mut entries = 1;
        let min_record_bytes = record_bytes(0);
        let reason = loop {
            if entries >= self.entries {
                break "entry_cap";
            }
            if self.bytes.saturating_sub(bytes) < min_record_bytes {
                break "byte_cap";
            }
            let request = match self.receive(Receiver::try_recv) {
                Ok(write) => write,
                Err(TryRecvError::Empty) => {
                    let remaining = self.delay.saturating_sub(started.elapsed());
                    if remaining.is_zero() && disk_ready() {
                        break "input_timeout";
                    }
                    // With a previous sync still in flight, keep a partial
                    // group open for arriving records. Bound the handoff
                    // wait when the disk becomes idle without another arrival.
                    let wait = if remaining.is_zero() {
                        Duration::from_micros(250)
                    } else {
                        remaining
                    };
                    match self.receive(|incoming| incoming.recv_timeout(wait)) {
                        Ok(write) => write,
                        Err(RecvTimeoutError::Timeout) => continue,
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
                    append(entry)?;
                    entries += 1;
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
        Ok(Some(WriteGroup::Appends {
            revision,
            bytes,
            collection: CollectionTiming {
                reason,
                input_wait: started.duration_since(waiting_since),
                started,
                finished: Instant::now(),
            },
        }))
    }
}

enum DiskWrite {
    Appends {
        revision: LogRevision,
        bytes: usize,
        batch: PreparedLog,
        collection: CollectionTiming,
    },
    Barrier(Write),
}

type Completed = Result<Completion, RuntimeError>;

pub(crate) struct Completion {
    event: Event,
    elapsed: Duration,
    durable: Option<LogIndex>,
    writes: usize,
    bytes: usize,
    checkpoint_sync_ns: Option<u64>,
    finished: Instant,
    collection: Option<(CollectionTiming, Duration)>,
    disk_io: bool,
}

impl Completion {
    pub(super) fn trace_durable(&self, sample: &mut super::pipeline_trace::FrontierSample) {
        if self.disk_io
            && let Event::LogDurable { through, .. } = &self.event
        {
            sample.record(*through, self.finished.elapsed());
        }
    }

    pub(super) fn report(self, telemetry: &Telemetry) -> Event {
        if !self.disk_io {
            return self.event;
        }
        if let Some((collection, handoff)) = self.collection {
            telemetry.wal_group_timing(
                collection.reason,
                collection.input_wait,
                collection.finished.duration_since(collection.started),
                handoff,
                self.finished.elapsed(),
            );
        }
        if self.durable.is_some() {
            telemetry.log_persisted(self.elapsed, self.writes as u64, self.bytes);
            if let Some(sync_ns) = self.checkpoint_sync_ns {
                telemetry.wal_checkpoint(sync_ns);
            }
        } else {
            telemetry.hard_state_persisted(self.elapsed);
        }
        self.event
    }

    fn collected(mut self, collection: CollectionTiming, handoff: Duration) -> Self {
        self.collection = Some((collection, handoff));
        self
    }
}

pub(crate) trait Persistence {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError>;

    fn wire_domain(&self) -> WireDomain {
        WireDomain::Disk
    }

    fn flush(&mut self) -> Result<(), RuntimeError> {
        Ok(())
    }

    fn ready(&self) -> bool {
        true
    }

    fn blocked_reason(&self) -> Option<&'static str> {
        (!self.ready()).then_some("other")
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

pub(crate) enum LabPersistence {
    Memory(MemoryStorage),
    None,
}

impl Persistence for LabPersistence {
    fn wire_domain(&self) -> WireDomain {
        match self {
            Self::Memory(_) => WireDomain::Memory,
            Self::None => WireDomain::NoStorage,
        }
    }

    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        if let Write::Append(_, entry) | Write::ReplaceSuffix(_, entry) = &write
            && entry.index > LAB_LOG_ENTRIES
        {
            return Err(RuntimeError::new(
                "volatile lab log reached its entry limit",
            ));
        }
        let completion = match self {
            Self::Memory(storage) => {
                let mut completion = persist_one(storage, write)?;
                completion.disk_io = false;
                completion
            }
            Self::None => {
                // The core still owns the live log. Only implement the
                // completion interface here; never keep a second copy.
                let event = match write {
                    Write::HardState(state) => Event::HardStatePersisted(state),
                    Write::Append(revision, entry) => Event::LogDurable {
                        revision,
                        through: entry.index,
                    },
                    Write::ReplaceSuffix(revision, _) => Event::LogSuffixReplaced(revision),
                };
                Completion {
                    event,
                    elapsed: Duration::ZERO,
                    durable: None,
                    writes: 0,
                    bytes: 0,
                    checkpoint_sync_ns: None,
                    finished: Instant::now(),
                    collection: None,
                    disk_io: false,
                }
            }
        };
        Ok(Some(completion))
    }
}

pub(crate) struct Writer {
    requests: SyncSender<Request>,
    completions: Receiver<Result<Completion, RuntimeError>>,
    staged: Vec<QueuedWrite>,
    batch_submissions: bool,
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
        let byte_headroom_limit = limits
            .queue_bytes
            .checked_sub(max_wal_record_bytes())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "WAL queue cannot hold one maximum record",
                )
            })?;
        let (requests, incoming) = mpsc::sync_channel(queue_entries);
        let (outgoing, completions) = mpsc::sync_channel(queue_entries);
        let mut groups = GroupCollector {
            incoming,
            chunk: Vec::new().into_iter(),
            next: None,
            entries: limits.group_entries.get().min(queue_entries),
            bytes: limits.group_bytes,
            delay: group_delay,
        };
        if limits.prepare_ahead {
            spawn_prepared_writer(storage, groups, outgoing)?;
        } else {
            thread::Builder::new()
                .name("skiff-storage".into())
                .spawn(move || {
                    let mut batch = Vec::with_capacity(groups.entries);
                    while let Some(group) = groups
                        .next_group(
                            || true,
                            |entry| {
                                batch.push(entry);
                                Ok(())
                            },
                        )
                        .expect("infallible inline collection")
                    {
                        let result = match group {
                            WriteGroup::Appends {
                                revision,
                                bytes,
                                collection,
                            } => {
                                let handoff = collection.finished.elapsed();
                                let result = persist_appends(&mut storage, revision, &batch, bytes)
                                    .map(|completion| completion.collected(collection, handoff));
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
        }
        Ok(Self {
            requests,
            completions,
            staged: Vec::new(),
            batch_submissions: limits.batch_submissions,
            pending: 0,
            queue_entries,
            pending_bytes: 0,
            byte_headroom_limit,
            barrier: false,
        })
    }

    fn send_request(&self, request: Request) -> Result<(), RuntimeError> {
        self.requests
            .try_send(request)
            .map_err(|error| match error {
                TrySendError::Disconnected(_) => self
                    .completions
                    .try_iter()
                    .find_map(Result::err)
                    .unwrap_or_else(|| RuntimeError::new("storage writer stopped unexpectedly")),
                TrySendError::Full(_) => RuntimeError::new("storage queue capacity exceeded"),
            })
    }
}

fn spawn_prepared_writer<S: Storage + Send + 'static>(
    mut storage: S,
    mut groups: GroupCollector,
    outgoing: SyncSender<Completed>,
) -> std::io::Result<()> {
    // One group in the disk writer and one in preparation. The rendezvous
    // preserves the ordering of barriers and cannot accumulate ready groups.
    let (prepared, disk) = mpsc::sync_channel(0);
    let (recycle, buffers) = mpsc::sync_channel(2);
    let completed = Arc::new(AtomicUsize::new(0));
    let disk_completed = Arc::clone(&completed);
    let capacity = groups.bytes.min(groups.entries * max_wal_record_bytes());
    thread::Builder::new()
        .name("skiff-storage".into())
        .spawn(move || {
            while let Ok(write) = disk.recv() {
                let result = match write {
                    Ok(DiskWrite::Appends {
                        revision,
                        bytes,
                        batch,
                        collection,
                    }) => {
                        let handoff = collection.finished.elapsed();
                        let result = persist_group(
                            &mut storage,
                            revision,
                            batch.entries().len(),
                            bytes,
                            |storage| storage.append_prepared_log(&batch),
                        )
                        .map(|completion| completion.collected(collection, handoff));
                        if result.is_ok() {
                            // The preparer may already have closed the request stream.
                            let _ = recycle.send(batch);
                        }
                        result
                    }
                    Ok(DiskWrite::Barrier(write)) => persist_one(&mut storage, write),
                    Err(error) => Err(error),
                };
                let failed = result.is_err();
                let sent = outgoing.send(result);
                disk_completed.fetch_add(1, Ordering::Relaxed);
                if sent.is_err() || failed {
                    break;
                }
            }
        })?;
    thread::Builder::new()
        .name("skiff-wal-prepare".into())
        .spawn(move || {
            let mut batch = PreparedLog::with_capacity(groups.entries, capacity);
            let mut spare = Some(PreparedLog::with_capacity(groups.entries, capacity));
            let mut submitted = 0;
            loop {
                let group = match groups.next_group(
                    || completed.load(Ordering::Relaxed) == submitted,
                    |entry| {
                        batch
                            .push(entry)
                            .map_err(|error| RuntimeError::storage("WAL preparation", error))
                    },
                ) {
                    Ok(Some(group)) => group,
                    Ok(None) => break,
                    Err(error) => {
                        let _ = prepared.send(Err(error));
                        break;
                    }
                };
                match group {
                    WriteGroup::Appends {
                        revision,
                        bytes,
                        collection,
                    } => {
                        if prepared
                            .send(Ok(DiskWrite::Appends {
                                revision,
                                bytes,
                                batch,
                                collection,
                            }))
                            .is_err()
                        {
                            break;
                        }
                        let Some(reused) = spare.take().or_else(|| buffers.recv().ok()) else {
                            break;
                        };
                        batch = reused;
                        batch.clear();
                    }
                    WriteGroup::Barrier(write) => {
                        if prepared.send(Ok(DiskWrite::Barrier(write))).is_err() {
                            break;
                        }
                    }
                }
                submitted += 1;
            }
        })?;
    Ok(())
}

impl Persistence for Writer {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        debug_assert!(self.ready());
        let barrier = write.is_barrier();
        let bytes = write.bytes();
        let queued = QueuedWrite { write, bytes };
        if self.batch_submissions && !barrier {
            if self.staged.is_empty() {
                self.staged.reserve_exact(SUBMISSION_BATCH);
            }
            self.staged.push(queued);
            if self.staged.len() == SUBMISSION_BATCH {
                self.flush()?;
            }
        } else {
            if barrier {
                self.flush()?;
            }
            self.send_request(Request::One(queued))?;
        }
        self.pending += 1;
        self.pending_bytes += bytes;
        self.barrier = barrier;
        Ok(None)
    }

    fn flush(&mut self) -> Result<(), RuntimeError> {
        match self.staged.len() {
            0 => Ok(()),
            1 => {
                let queued = self.staged.pop().expect("one staged request");
                self.send_request(Request::One(queued))
            }
            _ => {
                let batch = std::mem::take(&mut self.staged);
                self.send_request(Request::Batch(batch.into_iter()))
            }
        }
    }

    fn ready(&self) -> bool {
        self.blocked_reason().is_none()
    }

    fn blocked_reason(&self) -> Option<&'static str> {
        // The next accepted core event may emit a maximum-sized record.
        if self.barrier {
            Some("barrier")
        } else if self.pending >= self.queue_entries {
            Some("entry_credit")
        } else if self.pending_bytes > self.byte_headroom_limit {
            Some("byte_credit")
        } else {
            None
        }
    }

    fn pending(&self) -> usize {
        self.pending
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
        finished: Instant::now(),
        collection: None,
        disk_io: true,
    })
}

fn persist_appends<S: Storage>(
    storage: &mut S,
    revision: LogRevision,
    batch: &[Entry],
    bytes: usize,
) -> Completed {
    persist_group(storage, revision, batch.len(), bytes, |storage| {
        storage.append_log(batch)
    })
}

fn persist_group<S: Storage>(
    storage: &mut S,
    revision: LogRevision,
    writes: usize,
    bytes: usize,
    append: impl FnOnce(&mut S) -> Result<(), S::Error>,
) -> Completed {
    let started = Instant::now();
    append(storage).map_err(|error| RuntimeError::storage("log append", error))?;
    let through = storage
        .sync_log()
        .map_err(|error| RuntimeError::storage("log synchronization", error))?;
    Ok(Completion {
        event: Event::LogDurable { revision, through },
        elapsed: started.elapsed(),
        durable: Some(through),
        writes,
        bytes,
        checkpoint_sync_ns: storage.last_checkpoint_sync_ns(),
        finished: Instant::now(),
        collection: None,
        disk_io: true,
    })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use bytes::Bytes;
    use skiff_storage::MemoryStorage;

    use super::*;

    #[test]
    fn a_busy_disk_does_not_seal_a_partial_prepared_group() {
        let (requests, incoming) = mpsc::sync_channel(2);
        let queue = |index| {
            let entry = Entry {
                index,
                term: 1,
                command: Bytes::new(),
            };
            requests
                .send(Request::One(QueuedWrite {
                    write: Write::Append(LogRevision::INITIAL, entry),
                    bytes: record_bytes(0),
                }))
                .unwrap();
        };
        let mut groups = GroupCollector {
            incoming,
            chunk: Vec::new().into_iter(),
            next: None,
            entries: 8,
            bytes: 4096,
            delay: Duration::ZERO,
        };
        queue(1);
        let busy = Cell::new(true);
        let mut entries = Vec::new();
        let group = groups
            .next_group(
                || {
                    if busy.replace(false) {
                        queue(2);
                        false
                    } else {
                        true
                    }
                },
                |entry| {
                    entries.push(entry.index);
                    Ok(())
                },
            )
            .unwrap();
        let Some(WriteGroup::Appends {
            bytes, collection, ..
        }) = group
        else {
            panic!("expected one group of appends");
        };
        assert_eq!(entries, [1, 2]);
        assert_eq!(bytes, 2 * record_bytes(0));
        assert_eq!(collection.reason, "input_timeout");
    }

    #[test]
    fn encoded_bytes_split_groups_and_release_queue_credit_on_completion() {
        let mut writer = Writer::spawn(
            MemoryStorage::default(),
            WriterLimits {
                queue_entries: 16.try_into().unwrap(),
                group_entries: 16.try_into().unwrap(),
                queue_bytes: max_wal_record_bytes() + 128,
                group_bytes: 112,
                prepare_ahead: true,
                batch_submissions: true,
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
        assert_eq!(completion.collection.as_ref().unwrap().0.reason, "byte_cap");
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
                prepare_ahead: true,
                batch_submissions: true,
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
