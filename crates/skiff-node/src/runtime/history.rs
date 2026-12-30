use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::{collections::VecDeque, ops::Range};

use skiff_core::{AppendRange, Entry, LogIndex};

use super::RuntimeError;

const REPAIR_BACKLOG: usize = 64;

pub(super) struct HistoryReads {
    requests: Option<SyncSender<(ReadKind, Range<LogIndex>)>>,
    results: Receiver<ReadResult>,
    worker: Option<JoinHandle<()>>,
    pub(super) replay_pending: bool,
    repair_pending: Option<AppendRange>,
    repairs: VecDeque<AppendRange>,
}

#[derive(Clone, Copy)]
pub(super) enum ReadKind {
    Replay,
    Repair(AppendRange),
    Prefix,
}

pub(super) struct ReadResult {
    pub(super) kind: ReadKind,
    pub(super) entries: Result<(u64, Vec<Entry>), String>,
    pub(super) duration: Duration,
}

impl HistoryReads {
    pub(super) fn spawn<E: std::fmt::Display>(
        mut read: impl FnMut(Range<LogIndex>) -> Result<(u64, Vec<Entry>), E> + Send + 'static,
    ) -> std::io::Result<Self> {
        // At most one read of each kind is submitted. All completions can
        // fit even when the reactor stops polling during shutdown.
        let (requests, incoming) = mpsc::sync_channel(3);
        let (outgoing, results) = mpsc::sync_channel(3);
        let worker = thread::Builder::new()
            .name("skiff-history".into())
            .spawn(move || {
                while let Ok((kind, range)) = incoming.recv() {
                    let started = Instant::now();
                    let entries = read(range).map_err(|error| error.to_string());
                    if outgoing
                        .send(ReadResult {
                            kind,
                            entries,
                            duration: started.elapsed(),
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            })?;
        Ok(Self {
            requests: Some(requests),
            results,
            worker: Some(worker),
            replay_pending: false,
            repair_pending: None,
            repairs: VecDeque::new(),
        })
    }

    pub(super) fn request_prefix(
        &self,
        first: LogIndex,
        through: LogIndex,
    ) -> Result<(), RuntimeError> {
        self.submit(ReadKind::Prefix, first, through)
    }

    pub(super) fn request_replay(
        &mut self,
        after: LogIndex,
        through: LogIndex,
    ) -> Result<(), RuntimeError> {
        debug_assert!(!self.replay_pending);
        self.submit(ReadKind::Replay, after + 1, through)?;
        self.replay_pending = true;
        Ok(())
    }

    pub(super) fn enqueue_repair(&mut self, repair: AppendRange) -> bool {
        let same_range = |other: &AppendRange| {
            other.route == repair.route
                && other.after == repair.after
                && other.through == repair.through
                && other.term == repair.term
                && other.revision == repair.revision
        };
        if self
            .repair_pending
            .iter()
            .chain(&self.repairs)
            .any(same_range)
        {
            return true;
        }
        if self.repairs.len() == REPAIR_BACKLOG {
            return false;
        }
        self.repairs.push_back(repair);
        true
    }

    pub(super) fn start_repair(
        &mut self,
        read_through: impl Fn(AppendRange) -> Option<LogIndex>,
    ) -> Result<(), RuntimeError> {
        while self.repair_pending.is_none()
            && let Some(repair) = self.repairs.pop_front()
        {
            if let Some(through) = read_through(repair) {
                let first = repair.after + u64::from(repair.previous_term.is_some());
                self.submit(ReadKind::Repair(repair), first, through)?;
                self.repair_pending = Some(repair);
            }
        }
        Ok(())
    }

    pub(super) fn in_flight(&self) -> bool {
        self.replay_pending || self.repair_pending.is_some()
    }

    fn submit(
        &self,
        kind: ReadKind,
        first: LogIndex,
        through: LogIndex,
    ) -> Result<(), RuntimeError> {
        let end = through
            .checked_add(1)
            .ok_or_else(|| RuntimeError::new("WAL read range overflow"))?;
        self.requests
            .as_ref()
            .expect("history worker is running")
            .try_send((kind, first..end))
            .map_err(|_| RuntimeError::new("could not queue WAL read"))?;
        Ok(())
    }

    pub(super) fn poll(&mut self) -> Result<Option<ReadResult>, RuntimeError> {
        match self.results.try_recv() {
            Ok(result) => {
                match result.kind {
                    ReadKind::Replay => self.replay_pending = false,
                    ReadKind::Repair(_) => self.repair_pending = None,
                    ReadKind::Prefix => {}
                }
                Ok(Some(result))
            }
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(RuntimeError::new("WAL history worker stopped")),
        }
    }
}

impl Drop for HistoryReads {
    fn drop(&mut self) {
        drop(self.requests.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
