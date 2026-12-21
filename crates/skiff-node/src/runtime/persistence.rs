use std::num::NonZeroUsize;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{Entry, Event, HardState, LogIndex, LogRevision};
use skiff_storage::Storage;

use super::RuntimeError;
use crate::telemetry::Telemetry;

// Bounds all submitted writes, including the batch being synced and
// completions the runtime has not processed yet.
pub(crate) const MAX_IN_FLIGHT: usize = 64;

pub(crate) enum Write {
    HardState(HardState),
    Append(LogRevision, Entry),
    ReplaceSuffix(LogRevision, Entry),
}

impl Write {
    fn is_barrier(&self) -> bool {
        match self {
            Self::Append(..) => false,
            Self::HardState(_) | Self::ReplaceSuffix(..) => true,
        }
    }
}

pub(crate) struct Completion {
    event: Event,
    elapsed: Duration,
    durable: Option<LogIndex>,
    writes: usize,
}

impl Completion {
    pub(super) fn report(self, telemetry: &Telemetry) -> Event {
        if let Some(index) = self.durable {
            telemetry.log_persisted(self.elapsed, index, self.writes as u64);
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
    requests: SyncSender<Write>,
    completions: Receiver<Result<Completion, RuntimeError>>,
    pending: usize,
    barrier: bool,
}

impl Writer {
    pub(crate) fn spawn<S: Storage + Send + 'static>(
        mut storage: S,
        group_entries: NonZeroUsize,
    ) -> std::io::Result<Self> {
        let group_entries = group_entries.get().min(MAX_IN_FLIGHT);
        let (requests, incoming) = mpsc::sync_channel(MAX_IN_FLIGHT);
        let (outgoing, completions) = mpsc::sync_channel(MAX_IN_FLIGHT);
        thread::Builder::new()
            .name("skiff-storage".into())
            .spawn(move || {
                let mut next = None;
                let mut batch = Vec::with_capacity(group_entries);
                while let Some(write) = next.take().or_else(|| incoming.recv().ok()) {
                    let result = match write {
                        Write::Append(revision, entry) => {
                            batch.push(entry);
                            while batch.len() < group_entries {
                                match incoming.try_recv() {
                                    Ok(Write::Append(other, entry)) if other == revision => {
                                        batch.push(entry);
                                    }
                                    Ok(write) => {
                                        next = Some(write);
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            let result = persist_appends(&mut storage, revision, &batch);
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
            barrier: false,
        })
    }
}

impl Persistence for Writer {
    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        debug_assert!(self.ready());
        let barrier = write.is_barrier();
        if let Err(error) = self.requests.try_send(write) {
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
        self.barrier = barrier;
        Ok(None)
    }

    fn ready(&self) -> bool {
        !self.barrier && self.pending < MAX_IN_FLIGHT
    }

    fn pending(&self) -> usize {
        self.pending
    }

    fn poll(&mut self, timeout: Duration) -> Result<Option<Completion>, RuntimeError> {
        match self.completions.recv_timeout(timeout) {
            Ok(result) => {
                let completion = result?;
                self.pending -= completion.writes;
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
    let (event, durable) = match write {
        Write::HardState(state) => {
            storage
                .persist_hard_state(state)
                .map_err(|error| RuntimeError::storage("hard-state persistence", error))?;
            (Event::HardStatePersisted(state), None)
        }
        Write::Append(revision, entry) => {
            return persist_appends(storage, revision, std::slice::from_ref(&entry));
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
    })
}

fn persist_appends(
    storage: &mut impl Storage,
    revision: LogRevision,
    batch: &[Entry],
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
    })
}
