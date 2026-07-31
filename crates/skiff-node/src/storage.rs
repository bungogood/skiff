use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use skiff_core::{Entry, LogIndex};
use skiff_storage::{Config, SegmentedWal, Stats};

use crate::platform::set_cpu_affinity;
use crate::telemetry::Telemetry;

pub struct WorkerResult {
    pub durable_index: LogIndex,
    pub stats: Stats,
}

pub struct StorageWorker {
    sender: Option<SyncSender<Vec<Entry>>>,
    completions: Receiver<LogIndex>,
    error: Arc<Mutex<Option<String>>>,
    thread: Option<JoinHandle<Result<WorkerResult, String>>>,
    telemetry: Telemetry,
    groups_inflight: Arc<AtomicU64>,
}

impl StorageWorker {
    pub fn start(
        data_dir: PathBuf,
        queue_depth: usize,
        cpu: Option<usize>,
        telemetry: Telemetry,
    ) -> Result<Self, String> {
        if queue_depth == 0 {
            return Err("WAL queue depth must be positive".into());
        }
        let (sender, receiver) = mpsc::sync_channel::<Vec<Entry>>(queue_depth);
        let (completion_sender, completions) = mpsc::channel();
        let error = Arc::new(Mutex::new(None));
        let thread_error = Arc::clone(&error);
        let thread_telemetry = telemetry.clone();
        let groups_inflight = Arc::new(AtomicU64::new(0));
        let thread_groups_inflight = Arc::clone(&groups_inflight);
        let thread = thread::Builder::new()
            .name("skiff-storage".into())
            .spawn(move || {
                let result: Result<WorkerResult, String> = (|| {
                    if let Some(cpu) = cpu {
                        set_cpu_affinity(cpu).map_err(|error| error.to_string())?;
                    }
                    let (mut wal, recovered) = SegmentedWal::open(data_dir, Config::default())
                        .map_err(|error| error.to_string())?;
                    if !recovered.is_empty() {
                        return Err("static benchmark requires an empty WAL directory".into());
                    }
                    while let Ok(entries) = receiver.recv() {
                        let entry_count = u64::try_from(entries.len()).unwrap_or(u64::MAX);
                        let started = Instant::now();
                        wal.append_batch(&entries)
                            .map_err(|error| error.to_string())?;
                        let durable = wal.sync().map_err(|error| error.to_string())?;
                        thread_telemetry.wal_group_completed(
                            entry_count,
                            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                            durable,
                        );
                        let remaining = thread_groups_inflight.fetch_sub(1, Ordering::Relaxed) - 1;
                        thread_telemetry.wal_inflight(remaining);
                        completion_sender
                            .send(durable)
                            .map_err(|_| "durability completion receiver stopped".to_owned())?;
                    }
                    Ok(WorkerResult {
                        durable_index: wal.durable_index(),
                        stats: wal.stats(),
                    })
                })();
                if let Err(worker_error) = &result {
                    *thread_error.lock().expect("WAL error mutex poisoned") =
                        Some(worker_error.clone());
                }
                result
            })
            .map_err(|error| error.to_string())?;
        Ok(Self {
            sender: Some(sender),
            completions,
            error,
            thread: Some(thread),
            telemetry,
            groups_inflight,
        })
    }

    pub fn submit(&self, entries: Vec<Entry>) -> Result<(), String> {
        if entries.is_empty() {
            return Ok(());
        }
        let groups = self.groups_inflight.fetch_add(1, Ordering::Relaxed) + 1;
        self.telemetry.wal_inflight(groups);
        let result = self
            .sender
            .as_ref()
            .ok_or_else(|| "WAL worker is stopped".to_owned())?
            .send(entries)
            .map_err(|_| "WAL worker stopped before accepting a group".to_owned());
        if result.is_err() {
            let groups = self.groups_inflight.fetch_sub(1, Ordering::Relaxed) - 1;
            self.telemetry.wal_inflight(groups);
        }
        result
    }

    pub fn try_completion(&self) -> Result<Option<LogIndex>, String> {
        match self.completions.try_recv() {
            Ok(index) => Ok(Some(index)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(self
                .error
                .lock()
                .map_err(|_| "WAL error mutex poisoned".to_owned())?
                .clone()
                .unwrap_or_else(|| "WAL worker stopped before completion was consumed".into())),
        }
    }

    pub fn finish(mut self) -> Result<WorkerResult, String> {
        drop(self.sender.take());
        self.thread
            .take()
            .ok_or_else(|| "WAL worker is already stopped".to_owned())?
            .join()
            .map_err(|_| "WAL worker panicked".to_owned())?
    }
}

impl Drop for StorageWorker {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
