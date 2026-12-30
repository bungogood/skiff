use std::io;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Entry, Event, LogPosition, LogRevision, Write};
use skiff_storage::{
    FileStorage, PreparedSnapshot, SnapshotLog, SnapshotStager, Storage, wal_record_bytes,
};
use skiff_transport::protocol::MAX_COMMAND_BYTES;

use super::RuntimeError;
use crate::snapshot::{Checkpoint, PreparedCheckpoint, SnapshotRequest};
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
        Write::ReplaceSuffix(_, entry) => record_bytes(entry.command.len()),
        Write::HardState(_) => 0,
    }
}

enum Request {
    Appends(AppendBatch),
    Barrier(Write),
    Snapshot(Box<SnapshotWrite>),
}

struct SnapshotWrite {
    prepared: PreparedSnapshot,
    log: SnapshotLog,
    reply: SnapshotReply,
}

enum SnapshotReply {
    Ticket(SnapshotRequest),
    Barrier(SyncSender<Result<(), RuntimeError>>),
}

struct AppendBatch {
    revision: LogRevision,
    entries: Vec<Entry>,
    bytes: usize,
}

struct CollectionTiming {
    reason: &'static str,
    elapsed: Duration,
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

    fn append(
        &mut self,
        revision: LogRevision,
        entries: &[Entry],
    ) -> Result<Option<Completion>, RuntimeError>;

    /// Bytes that may be admitted before the final maximum-record reserve.
    fn append_headroom(&self) -> usize {
        usize::MAX
    }

    fn submit_checkpoint(&mut self, checkpoint: Checkpoint) -> Result<(), RuntimeError> {
        Err(unsupported_checkpoint(checkpoint))
    }

    fn snapshot_idle(&self) -> bool {
        false
    }

    fn take_prepared_checkpoint(&mut self) -> Option<PreparedCheckpoint> {
        None
    }

    fn finish_staging(&mut self) -> Result<(), RuntimeError> {
        Ok(())
    }

    fn activate_snapshot(
        &mut self,
        _prepared: PreparedSnapshot,
        _keep_suffix: bool,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::new(
            "persistence does not support snapshot activation",
        ))
    }

    fn flush(&mut self) -> Result<(), RuntimeError> {
        Ok(())
    }

    fn ready(&self) -> bool {
        true
    }

    fn control_ready(&self) -> bool {
        self.ready()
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

    fn append(
        &mut self,
        revision: LogRevision,
        entries: &[Entry],
    ) -> Result<Option<Completion>, RuntimeError> {
        let bytes = entries
            .iter()
            .map(|entry| record_bytes(entry.command.len()))
            .sum();
        persist_appends(self, revision, entries, bytes).map(Some)
    }
}

pub(crate) struct Writer {
    requests: Sender<Request>,
    completions: Receiver<Result<Completion, RuntimeError>>,
    worker: thread::JoinHandle<()>,
    snapshots: Option<SnapshotWorker>,
    prepared: Option<Receiver<PreparedCheckpoint>>,
    spare: Receiver<Vec<Entry>>,
    staged: AppendBatch,
    group_bytes: usize,
    pending: usize,
    pending_bytes: usize,
    byte_headroom_limit: usize,
    barrier: bool,
}

type Select<S> =
    fn(&mut S, PreparedSnapshot, SnapshotLog) -> Result<LogPosition, skiff_storage::Error>;

struct SnapshotPersistence<S> {
    stager: SnapshotStager,
    select: Select<S>,
    compact_max_bytes: Option<u64>,
}

enum CheckpointDestination {
    RestartOnly(Sender<Request>),
    Compact(SyncSender<PreparedCheckpoint>, u64),
}

struct SnapshotWorker {
    running: Option<(SyncSender<Checkpoint>, thread::JoinHandle<()>)>,
}

impl SnapshotWorker {
    fn spawn(stager: SnapshotStager, destination: CheckpointDestination) -> io::Result<Self> {
        let (stage, captured) = mpsc::sync_channel::<Checkpoint>(1);
        let worker = thread::Builder::new()
            .name("skiff-snapshot".into())
            .spawn(move || {
                for checkpoint in captured {
                    let max_bytes = match &destination {
                        CheckpointDestination::RestartOnly(_) => None,
                        CheckpointDestination::Compact(_, max_bytes) => Some(*max_bytes),
                    };
                    let Some(prepared) = checkpoint.prepare(&stager, max_bytes) else {
                        continue;
                    };
                    let sent = match &destination {
                        CheckpointDestination::RestartOnly(requests) => requests
                            .send(Request::Snapshot(Box::new(SnapshotWrite {
                                prepared: prepared.prepared,
                                log: SnapshotLog::Full,
                                reply: SnapshotReply::Ticket(prepared.request),
                            })))
                            .is_ok(),
                        // Compacting changes the live log. Only the reactor may
                        // choose a plan and send it to the writer.
                        CheckpointDestination::Compact(ready, _) => ready.send(prepared).is_ok(),
                    };
                    if !sent {
                        break;
                    }
                }
            })?;
        Ok(Self {
            running: Some((stage, worker)),
        })
    }

    fn submit(&self, checkpoint: Checkpoint) {
        let (stage, _) = self.running.as_ref().expect("snapshot worker is running");
        if let Err(error) = stage.try_send(checkpoint) {
            let (checkpoint, kind) = match error {
                TrySendError::Full(checkpoint) => (checkpoint, io::ErrorKind::WouldBlock),
                TrySendError::Disconnected(checkpoint) => (checkpoint, io::ErrorKind::BrokenPipe),
            };
            checkpoint.request.complete(Err(kind.into()));
        }
    }

    fn finish(&mut self) -> Result<(), RuntimeError> {
        if let Some((stage, worker)) = self.running.take() {
            drop(stage);
            worker
                .join()
                .map_err(|_| RuntimeError::new("snapshot worker panicked"))?;
        }
        Ok(())
    }
}

impl Drop for SnapshotWorker {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

impl Writer {
    #[cfg(test)]
    pub(crate) fn spawn<S: Storage + Send + 'static>(
        storage: S,
        limits: WriterLimits,
        group_delay: Duration,
    ) -> io::Result<Self> {
        Self::spawn_with_checkpoint(storage, limits, group_delay, None)
    }

    pub(crate) fn spawn_file(
        storage: FileStorage,
        limits: WriterLimits,
        group_delay: Duration,
        snapshots_enabled: bool,
        snapshot_max_bytes: Option<u64>,
    ) -> io::Result<Self> {
        let checkpoint = if snapshots_enabled {
            Some(SnapshotPersistence {
                stager: storage.snapshot_stager()?,
                select: FileStorage::select_snapshot,
                compact_max_bytes: snapshot_max_bytes,
            })
        } else {
            None
        };
        Self::spawn_with_checkpoint(storage, limits, group_delay, checkpoint)
    }

    fn spawn_with_checkpoint<S: Storage + Send + 'static>(
        storage: S,
        limits: WriterLimits,
        group_delay: Duration,
        checkpoint: Option<SnapshotPersistence<S>>,
    ) -> io::Result<Self> {
        let byte_headroom_limit = limits
            .queue_bytes
            .checked_sub(max_wal_record_bytes())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "WAL queue cannot hold one maximum record",
                )
            })?;
        // Credits cover queued and staged writes and the in-flight group.
        // Even an empty command consumes a WAL record; at most one hard-state
        // barrier can be pending and it blocks further submissions.
        // The snapshot permit bounds checkpoints independently of WAL credits.
        let (requests, incoming) = mpsc::channel();
        let (outgoing, completions) = mpsc::channel();
        let (return_buffer, spare) = mpsc::sync_channel(1);
        let (snapshots, prepared, select) = if let Some(checkpoint) = checkpoint {
            let (destination, prepared) = if let Some(max_bytes) = checkpoint.compact_max_bytes {
                let (send, receive) = mpsc::sync_channel(1);
                (
                    CheckpointDestination::Compact(send, max_bytes),
                    Some(receive),
                )
            } else {
                (CheckpointDestination::RestartOnly(requests.clone()), None)
            };
            (
                Some(SnapshotWorker::spawn(checkpoint.stager, destination)?),
                prepared,
                Some(checkpoint.select),
            )
        } else {
            (None, None, None)
        };
        let worker = thread::Builder::new()
            .name("skiff-storage".into())
            .spawn(move || {
                run_writer(
                    storage,
                    &incoming,
                    &outgoing,
                    &return_buffer,
                    limits.group_bytes,
                    group_delay,
                    select,
                );
            })?;
        Ok(Self {
            requests,
            completions,
            worker,
            snapshots,
            prepared,
            spare,
            staged: AppendBatch {
                revision: LogRevision::INITIAL,
                entries: Vec::new(),
                bytes: 0,
            },
            group_bytes: limits.group_bytes,
            pending: 0,
            pending_bytes: 0,
            byte_headroom_limit,
            barrier: false,
        })
    }

    pub(super) fn finish(mut self) -> Result<(), RuntimeError> {
        let flushed = self.flush();
        // Let the snapshot worker enqueue any captured image before closing
        // the WAL queue. The storage worker publishes it before exiting.
        let staged = self.finish_staging();
        drop(self.requests);
        let stopped = self
            .worker
            .join()
            .map_err(|_| RuntimeError::new("storage writer panicked"));
        flushed.and(staged).and(stopped)?;
        self.completions
            .try_iter()
            .find_map(Result::err)
            .map_or(Ok(()), Err)
    }

    fn send(&self, request: Request) -> Result<(), RuntimeError> {
        self.requests.send(request).map_err(|_| {
            self.completions
                .try_iter()
                .find_map(Result::err)
                .unwrap_or_else(|| RuntimeError::new("storage writer stopped unexpectedly"))
        })
    }
}

fn run_writer<S: Storage>(
    mut storage: S,
    incoming: &Receiver<Request>,
    outgoing: &Sender<Completed>,
    spare: &SyncSender<Vec<Entry>>,
    group_bytes: usize,
    group_delay: Duration,
    select: Option<Select<S>>,
) {
    let mut next = None;
    while let Some(write) = next.take().or_else(|| incoming.recv().ok()) {
        let result = match write {
            Request::Appends(mut batch) => {
                let started = Instant::now();
                // Write directly from the first staged buffer. Only inspect
                // individual entry sizes when the next chunk must be split.
                let reason = loop {
                    let remaining_bytes = group_bytes.saturating_sub(batch.bytes);
                    if remaining_bytes < record_bytes(0) {
                        break "byte_cap";
                    }
                    let request = match incoming
                        .recv_timeout(group_delay.saturating_sub(started.elapsed()))
                    {
                        Ok(request) => request,
                        Err(RecvTimeoutError::Timeout) => break "input_timeout",
                        Err(RecvTimeoutError::Disconnected) => break "disconnected",
                    };
                    let Request::Appends(mut more) = request else {
                        next = Some(request);
                        break "barrier";
                    };
                    if more.revision != batch.revision {
                        next = Some(Request::Appends(more));
                        break "revision";
                    }
                    if more.bytes > remaining_bytes {
                        let mut bytes = 0;
                        let mut count = 0;
                        for entry in &more.entries {
                            let size = record_bytes(entry.command.len());
                            if size > remaining_bytes - bytes {
                                break;
                            }
                            bytes += size;
                            count += 1;
                        }
                        batch.bytes += bytes;
                        more.bytes -= bytes;
                        batch.entries.extend(more.entries.drain(..count));
                        next = Some(Request::Appends(more));
                        break "byte_cap";
                    }
                    batch.bytes += more.bytes;
                    batch.entries.append(&mut more.entries);
                    let _ = spare.try_send(more.entries);
                };
                let collection = CollectionTiming {
                    reason,
                    elapsed: started.elapsed(),
                };
                let result =
                    persist_appends(&mut storage, batch.revision, &batch.entries, batch.bytes)
                        .map(|completion| completion.collected(collection));
                batch.entries.clear();
                let _ = spare.try_send(batch.entries);
                result
            }
            Request::Barrier(write) => persist_one(&mut storage, write),
            Request::Snapshot(work) => {
                let SnapshotWrite {
                    prepared,
                    log,
                    reply,
                } = *work;
                let select = select.expect("only snapshot-enabled voters select images");
                let result = select(&mut storage, prepared, log);
                match reply {
                    SnapshotReply::Ticket(ticket) => match result {
                        Ok(position) => {
                            ticket.complete(Ok(position));
                            continue;
                        }
                        Err(error) => {
                            let kind = match &error {
                                skiff_storage::Error::Io(error) => error.kind(),
                                _ => io::ErrorKind::Other,
                            };
                            let error = RuntimeError::caused_by("snapshot publication", error);
                            ticket.complete(Err(io::Error::new(kind, error.to_string())));
                            Err(error)
                        }
                    },
                    SnapshotReply::Barrier(reply) => {
                        let failed = result.is_err();
                        let _ = reply.send(result.map(|_| ()).map_err(|error| {
                            RuntimeError::caused_by("snapshot activation", error)
                        }));
                        if failed {
                            break;
                        }
                        continue;
                    }
                }
            }
        };
        let failed = result.is_err();
        if outgoing.send(result).is_err() || failed {
            break;
        }
    }
}

impl Persistence for Writer {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        if let Some(reason) = self.blocked_reason()
            && (self.barrier || !matches!(write, Write::HardState(_)))
        {
            return Err(RuntimeError::new(format!(
                "storage writer blocked: {reason}"
            )));
        }
        let bytes = write_bytes(&write);
        self.flush()?;
        self.send(Request::Barrier(write))?;
        self.pending += 1;
        self.pending_bytes += bytes;
        self.barrier = true;
        Ok(None)
    }

    fn append(
        &mut self,
        revision: LogRevision,
        entries: &[Entry],
    ) -> Result<Option<Completion>, RuntimeError> {
        let bytes = entries
            .iter()
            .map(|entry| record_bytes(entry.command.len()))
            .sum::<usize>();
        if !self.ready() || bytes > self.append_headroom() + max_wal_record_bytes() {
            return Err(RuntimeError::new("append exceeds available WAL credit"));
        }
        if revision != self.staged.revision {
            self.flush()?;
            self.staged.revision = revision;
        }
        for entry in entries {
            let bytes = record_bytes(entry.command.len());
            if bytes > self.group_bytes.saturating_sub(self.staged.bytes) {
                self.flush()?;
            }
            if self.staged.entries.capacity() == 0
                && let Ok(spare) = self.spare.try_recv()
            {
                self.staged.entries = spare;
            }
            self.staged.entries.push(entry.clone());
            self.staged.bytes += bytes;
            if self.staged.bytes >= self.group_bytes {
                self.flush()?;
            }
        }
        self.pending += entries.len();
        self.pending_bytes += bytes;
        Ok(None)
    }

    fn append_headroom(&self) -> usize {
        self.byte_headroom_limit.saturating_sub(self.pending_bytes)
    }

    fn submit_checkpoint(&mut self, checkpoint: Checkpoint) -> Result<(), RuntimeError> {
        self.flush()?;
        let Some(stage) = &self.snapshots else {
            return Err(unsupported_checkpoint(checkpoint));
        };
        stage.submit(checkpoint);
        Ok(())
    }

    fn snapshot_idle(&self) -> bool {
        self.pending == 0 && self.prepared.is_some()
    }

    fn take_prepared_checkpoint(&mut self) -> Option<PreparedCheckpoint> {
        self.prepared.as_ref()?.try_recv().ok()
    }

    fn finish_staging(&mut self) -> Result<(), RuntimeError> {
        self.snapshots
            .as_mut()
            .map_or(Ok(()), SnapshotWorker::finish)
    }

    fn activate_snapshot(
        &mut self,
        prepared: PreparedSnapshot,
        keep_suffix: bool,
    ) -> Result<(), RuntimeError> {
        assert!(self.snapshot_idle());
        let (reply, completed) = mpsc::sync_channel(1);
        let log = if keep_suffix {
            SnapshotLog::Suffix
        } else {
            SnapshotLog::Empty
        };
        self.send(Request::Snapshot(Box::new(SnapshotWrite {
            prepared,
            log,
            reply: SnapshotReply::Barrier(reply),
        })))?;
        // No Raft step may change an approved activation plan while the writer
        // selects the root and syncs the directory.
        completed
            .recv()
            .map_err(|_| RuntimeError::new("storage writer stopped during snapshot activation"))?
    }

    fn flush(&mut self) -> Result<(), RuntimeError> {
        if !self.staged.entries.is_empty() {
            let append = AppendBatch {
                revision: self.staged.revision,
                entries: std::mem::take(&mut self.staged.entries),
                bytes: std::mem::take(&mut self.staged.bytes),
            };
            self.send(Request::Appends(append))?;
        }
        Ok(())
    }

    fn ready(&self) -> bool {
        self.blocked_reason().is_none()
    }

    fn control_ready(&self) -> bool {
        !self.barrier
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

fn unsupported_checkpoint(checkpoint: Checkpoint) -> RuntimeError {
    let error = io::Error::new(
        io::ErrorKind::Unsupported,
        "persistence does not support checkpoints",
    );
    let runtime_error = RuntimeError::new(error.to_string());
    checkpoint.request.complete(Err(error));
    runtime_error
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
                queue_bytes: max_wal_record_bytes() + 160,
                group_bytes: 112,
            },
            Duration::from_secs(30),
        )
        .unwrap();
        // Aligned WAL sizes are 72, 32, 48, and 32. The first sync should take
        // the first two records even though the last three are flushed together.
        let entries = [(1, 33), (2, 0), (3, 16), (4, 0)].map(|(index, length)| Entry {
            index,
            term: 1,
            command: vec![0; length].into(),
        });
        writer.append(LogRevision::INITIAL, &entries[..1]).unwrap();
        writer.flush().unwrap();
        writer.append(LogRevision::INITIAL, &entries[1..]).unwrap();
        assert_eq!(writer.pending_bytes(), 184);
        assert!(!writer.ready());
        let completion = writer.poll(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(completion.bytes, 104);
        assert_eq!(completion.collection.as_ref().unwrap().reason, "byte_cap");
        assert_eq!(
            completion.event,
            Event::LogDurable {
                revision: LogRevision::INITIAL,
                through: 2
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
                through: 4
            }
        );
        assert_eq!(writer.pending_bytes(), 0);
    }

    #[test]
    fn producer_reuses_a_consumed_append_buffer() {
        let mut writer = Writer::spawn(
            MemoryStorage::default(),
            WriterLimits {
                queue_bytes: max_wal_record_bytes() + 4096,
                group_bytes: 4096,
            },
            Duration::ZERO,
        )
        .unwrap();
        let entry = |index| Entry {
            index,
            term: 1,
            command: Bytes::new(),
        };
        writer.staged.entries.reserve(23);
        let capacity = writer.staged.entries.capacity();
        writer.append(LogRevision::INITIAL, &[entry(1)]).unwrap();
        writer.poll(Duration::from_secs(5)).unwrap().unwrap();

        writer.append(LogRevision::INITIAL, &[entry(2)]).unwrap();
        assert_eq!(writer.staged.entries.capacity(), capacity);
        writer.finish().unwrap();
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
                .append(
                    LogRevision::INITIAL,
                    &[Entry {
                        index,
                        term: 1,
                        command: Bytes::new(),
                    }],
                )
                .unwrap();
            writer.flush().unwrap();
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
