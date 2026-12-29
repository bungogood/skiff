use std::ops::Range;
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use skiff_core::{Entry, LogIndex};

use super::RuntimeError;

pub(super) struct Replay {
    requests: Option<SyncSender<Range<LogIndex>>>,
    results: Receiver<ReadResult>,
    worker: Option<JoinHandle<()>>,
    pub(super) pending: bool,
}

pub(super) struct ReadResult {
    pub(super) entries: Result<Vec<Entry>, String>,
    pub(super) duration: Duration,
}

impl Replay {
    pub(super) fn spawn<E: std::fmt::Display>(
        mut read: impl FnMut(Range<LogIndex>) -> Result<Vec<Entry>, E> + Send + 'static,
    ) -> std::io::Result<Self> {
        let (requests, incoming) = mpsc::sync_channel(1);
        let (outgoing, results) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("skiff-replay".into())
            .spawn(move || {
                while let Ok(range) = incoming.recv() {
                    let started = Instant::now();
                    let entries = read(range).map_err(|error| error.to_string());
                    if outgoing
                        .send(ReadResult {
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
            pending: false,
        })
    }

    pub(super) fn request(
        &mut self,
        after: LogIndex,
        through: LogIndex,
    ) -> Result<(), RuntimeError> {
        debug_assert!(!self.pending);
        let end = through
            .checked_add(1)
            .ok_or_else(|| RuntimeError::new("committed WAL read range overflow"))?;
        self.requests
            .as_ref()
            .expect("replay worker is running")
            .try_send(after + 1..end)
            .map_err(|_| RuntimeError::new("could not queue committed WAL read"))?;
        self.pending = true;
        Ok(())
    }

    pub(super) fn poll(&mut self) -> Result<Option<ReadResult>, RuntimeError> {
        if !self.pending {
            return Ok(None);
        }
        match self.results.try_recv() {
            Ok(result) => {
                self.pending = false;
                Ok(Some(result))
            }
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(RuntimeError::new("WAL replay worker stopped")),
        }
    }
}

impl Drop for Replay {
    fn drop(&mut self) {
        drop(self.requests.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
