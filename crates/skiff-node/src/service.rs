use std::fmt;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bytes::Bytes;
use skiff_core::{Entry, LogIndex, LogPosition, Node, NodeId, Role};
use skiff_storage::FileStorage;
use skiff_transport::protocol::APPEND_OVERHEAD_BYTES;

use crate::config::NodeConfig;
use crate::runtime::Application;
use crate::snapshot::{self, Checkpoint, SnapshotClient, SnapshotStateMachine, Snapshots};
use crate::telemetry::Telemetry;
use crate::{disk, payload};

type Reply<R> = (u64, Result<R, ClientError>);
/// A setup or terminal error with its original cause where available.
pub type VoterError = Box<dyn std::error::Error + Send + Sync>;

/// The application logic executed against the committed log.
pub trait StateMachine: Send + 'static {
    type State: Send + 'static;
    type Reply: Send + 'static;

    /// Apply deterministically. Ordinary application rejections belong in
    /// `Reply`; an I/O error stops the voter.
    ///
    /// # Errors
    ///
    /// Return an error if the committed command cannot be applied.
    fn apply(&mut self, state: &mut Self::State, bytes: &[u8]) -> io::Result<Self::Reply>;
}

/// A bounded handle for submitting commands to one local voter.
pub struct Client<R> {
    requests: SyncSender<Request>,
    replies: Receiver<Reply<R>>,
    request_id: u64,
    command_limit: usize,
    encoder: payload::CommandEncoder,
}

struct Request {
    id: u64,
    command: Bytes,
    timing: Timing,
}

#[derive(Clone, Copy)]
struct Timing {
    started: Instant,
    budget: Duration,
}

impl Timing {
    fn remaining(self, now: Instant) -> Duration {
        self.budget.saturating_sub(now.duration_since(self.started))
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum ClientError {
    NotLeader(Option<NodeId>),
    Busy,
    CommandTooLarge,
    Unavailable,
    OutcomeUnknown,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader(Some(id)) => write!(f, "not leader; voter {id} is leader"),
            Self::NotLeader(None) => f.write_str("not leader; leader unknown"),
            Self::Busy => f.write_str("voter is busy"),
            Self::CommandTooLarge => f.write_str("command exceeds the voter payload limit"),
            Self::Unavailable => f.write_str("voter is unavailable"),
            Self::OutcomeUnknown => f.write_str("no reply; command outcome unknown"),
        }
    }
}

impl std::error::Error for ClientError {}

impl<R> Client<R> {
    /// Maximum command size for this voter's configured frame budget.
    #[must_use]
    pub const fn max_command_bytes(&self) -> usize {
        self.command_limit
    }

    /// Submit a command and wait for its committed application result.
    ///
    /// # Errors
    ///
    /// The timeout covers queueing and execution. `OutcomeUnknown` means an
    /// admitted command may still commit. Retrying it may apply it twice.
    pub fn execute(&mut self, command: &[u8], timeout: Duration) -> Result<R, ClientError> {
        let timing = Timing {
            started: Instant::now(),
            budget: timeout,
        };
        if command.len() > self.command_limit {
            return Err(ClientError::CommandTooLarge);
        }
        while self.replies.try_recv().is_ok() {}
        self.request_id = self.request_id.wrapping_add(1);
        let id = self.request_id;
        let command = self.encoder.encode(command);
        self.requests
            .try_send(Request {
                id,
                command,
                timing,
            })
            .map_err(|error| match error {
                TrySendError::Full(_) => ClientError::Busy,
                TrySendError::Disconnected(_) => ClientError::Unavailable,
            })?;
        loop {
            let (reply_id, result) = self
                .replies
                .recv_timeout(timing.remaining(Instant::now()))
                .map_err(|_| ClientError::OutcomeUnknown)?;
            if reply_id == id {
                return result;
            }
        }
    }
}

/// Owns one running voter. Dropping it requests stop without blocking.
pub struct Voter {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<Result<(), VoterError>>>,
}

impl Voter {
    /// Initialize storage for a new voter without starting it.
    ///
    /// Never bootstrap an existing voter to replace lost or damaged storage.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid configuration or initialized storage.
    pub fn bootstrap(config: &NodeConfig, application_id: &str) -> Result<(), VoterError> {
        validate_storage_config(config, application_id)?;
        disk::open_storage(
            config,
            application_id,
            skiff_storage::VoterStorage::Bootstrap,
        )?;
        Ok(())
    }

    /// Open one initialized disk voter on a dedicated thread and return its only client.
    ///
    /// Use the same application ID and frame limit across peers. Startup
    /// requires storage created by [`Self::bootstrap`] with matching voter,
    /// peer, and application IDs.
    ///
    /// Supply fresh application state. Apply runs on the voter thread and
    /// must not call its own blocking client.
    ///
    /// # Errors
    ///
    /// Returns a startup error if the worker, transport, or WAL cannot open,
    /// or if the voter has a selected snapshot and requires
    /// [`Self::start_with_snapshots`].
    pub fn start<M: StateMachine>(
        config: NodeConfig,
        application_id: &str,
        machine: M,
        state: M::State,
    ) -> Result<(Self, Client<M::Reply>), VoterError> {
        Self::start_inner(config, application_id, machine, state, None)
    }

    /// Open a disk voter with snapshot capture and restore enabled.
    ///
    /// A selected snapshot is restored before startup succeeds. Later entries
    /// still need Raft commit evidence before they can be applied.
    /// With snapshot transfer configured, checkpoints also reclaim old WAL
    /// segments and the voter can install snapshots offered by its leader.
    ///
    /// # Errors
    ///
    /// Returns an error if startup fails, including when the selected
    /// snapshot cannot be validated or decoded.
    pub fn start_with_snapshots<M: SnapshotStateMachine>(
        config: NodeConfig,
        application_id: &str,
        machine: M,
        state: M::State,
    ) -> Result<(Self, Client<M::Reply>, SnapshotClient), VoterError> {
        let (snapshots, requests) = SnapshotClient::channel();
        let (voter, commands) = Self::start_inner(
            config,
            application_id,
            machine,
            state,
            Some(Snapshots::new(requests)),
        )?;
        Ok((voter, commands, snapshots))
    }

    fn start_inner<M: StateMachine>(
        config: NodeConfig,
        application_id: &str,
        machine: M,
        mut state: M::State,
        snapshots: Option<Snapshots<M>>,
    ) -> Result<(Self, Client<M::Reply>), VoterError> {
        validate_storage_config(&config, application_id)?;
        if config.snapshot_transfer.is_some() && snapshots.is_none() {
            return Err("snapshot transfer requires Voter::start_with_snapshots".into());
        }
        let application_id = application_id.to_owned();
        let command_limit =
            payload::max_command_bytes(config.append_frame_bytes() - APPEND_OVERHEAD_BYTES);
        let (requests, receive) = mpsc::sync_channel(1);
        // After the client drains stale replies, the worker may still answer
        // one admitted and one queued request, as well as the new call.
        let (reply, replies) = mpsc::sync_channel(3);
        let snapshots_enabled = snapshots.is_some();
        let (ready, startup) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let worker = thread::Builder::new().name("skiff-voter".into()).spawn(
            move || -> Result<(), VoterError> {
                let telemetry = Telemetry::new(config.meter.as_ref());
                let prepare = |storage: &FileStorage, node: Node| {
                    let position = snapshot::restore(
                        &mut state,
                        storage,
                        node.applied_index(),
                        snapshots.as_ref(),
                    )?;
                    let application = ClientApplication {
                        machine,
                        state,
                        requests: receive,
                        replies: reply,
                        applied: position,
                        decode_scratch: Vec::new(),
                        snapshots,
                        admission: None,
                        pending: None,
                        telemetry: telemetry.clone(),
                    };
                    Ok((application, node))
                };
                let mut runtime = match disk::open(
                    &config,
                    &application_id,
                    telemetry.clone(),
                    snapshots_enabled,
                    prepare,
                ) {
                    Ok(opened) => opened,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return Ok(());
                    }
                };
                let result = if ready.send(Ok(())).is_ok() {
                    catch_unwind(AssertUnwindSafe(|| runtime.run(&worker_stop)))
                        .map_err(|_| -> VoterError { "voter thread panicked".into() })
                        .and_then(|run| run.map_err(Into::into))
                } else {
                    Ok(())
                };
                let cleanup = runtime.finish().map_err(Into::into);
                let result = result.and(cleanup);
                telemetry.finish(result.is_ok());
                result
            },
        )?;
        let mut voter = Self {
            stop,
            worker: Some(worker),
        };
        if let Ok(result) = startup.recv() {
            result?;
        } else {
            voter.join_worker()?;
            return Err("voter exited before reporting startup".into());
        }
        let client = Client {
            requests,
            replies,
            request_id: 0,
            command_limit,
            encoder: payload::CommandEncoder::new(),
        };
        Ok((voter, client))
    }

    /// Stop accepting commands and finish local WAL writes. This does not
    /// wait for a quorum or cancel previously admitted commands. It waits
    /// for an in-flight snapshot to finish.
    ///
    /// # Errors
    ///
    /// Returns the terminal runtime, storage, or worker failure, if any.
    pub fn shutdown(self) -> Result<(), VoterError> {
        self.stop.store(true, Ordering::Relaxed);
        self.join()
    }

    /// Wait for the voter and its local WAL writer to exit.
    ///
    /// Use [`Self::shutdown`] to request a stop before joining.
    ///
    /// # Errors
    ///
    /// Returns the terminal runtime, storage, or worker failure, if any.
    pub fn join(mut self) -> Result<(), VoterError> {
        self.join_worker()
    }

    fn join_worker(&mut self) -> Result<(), VoterError> {
        self.worker
            .take()
            .expect("voter owns its worker")
            .join()
            .map_err(|_| -> VoterError { "voter thread panicked".into() })?
    }
}

fn validate_storage_config(config: &NodeConfig, application_id: &str) -> Result<(), VoterError> {
    if !(1..=64).contains(&application_id.len())
        || !application_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err("invalid application ID".into());
    }
    config.validate()?;
    Ok(())
}

impl Drop for Voter {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

struct ClientApplication<M: StateMachine> {
    machine: M,
    state: M::State,
    requests: Receiver<Request>,
    replies: SyncSender<Reply<M::Reply>>,
    applied: LogPosition,
    decode_scratch: Vec<u8>,
    snapshots: Option<Snapshots<M>>,
    admission: Option<u64>,
    pending: Option<(LogPosition, u64)>,
    telemetry: Telemetry,
}

impl<M: StateMachine> Application for ClientApplication<M> {
    type Error = io::Error;
    type SnapshotState = M::State;

    fn snapshot_decoder(&self) -> Option<snapshot::SnapshotDecoder<M::State>> {
        self.snapshots.as_ref().map(|snapshots| snapshots.decode)
    }

    fn install_snapshot(&mut self, position: LogPosition, state: M::State) -> M::State {
        self.applied = position;
        if self
            .pending
            .as_ref()
            .is_some_and(|(location, _)| location.index <= position.index)
            && let Some((_, id)) = self.pending.take()
        {
            let _ = self
                .replies
                .try_send((id, Err(ClientError::OutcomeUnknown)));
        }
        std::mem::replace(&mut self.state, state)
    }

    fn take_checkpoint(&mut self) -> Option<Checkpoint> {
        self.snapshots
            .as_ref()?
            .capture(&self.machine, &self.state, self.applied)
    }

    fn accepts(&mut self, command: &[u8]) -> bool {
        payload::command_bytes(command, &mut self.decode_scratch).is_some()
    }

    fn next_proposal(&mut self, node: &Node) -> Option<Bytes> {
        let Request {
            id,
            command,
            timing,
        } = self.requests.try_recv().ok()?;
        // The sole client has already returned from its preceding call.
        self.pending = None;
        if timing.remaining(Instant::now()).is_zero() {
            return None;
        }
        if node.role() == Role::Leader {
            self.admission = Some(id);
            return Some(command);
        }
        self.telemetry.proposal_deferred("not_leader");
        let _ = self
            .replies
            .try_send((id, Err(ClientError::NotLeader(node.leader_id()))));
        None
    }

    fn proposal_admission(&mut self, entry: Option<&Entry>) {
        let id = self.admission.take().expect("client proposal in progress");
        if let Some(entry) = entry {
            self.pending = Some((entry.position(), id));
        } else {
            let _ = self.replies.try_send((id, Err(ClientError::Busy)));
        }
    }

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        let mut bytes = 0;
        for entry in entries {
            let command = payload::command_bytes(&entry.command, &mut self.decode_scratch)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid command payload")
                })?;
            let response = self.machine.apply(&mut self.state, command)?;
            bytes += command.len() as u64;
            // A higher term may replace the same index with a different request.
            if self
                .pending
                .as_ref()
                .is_some_and(|(location, _)| *location == entry.position())
                && let Some((_, id)) = self.pending.take()
            {
                let _ = self.replies.try_send((id, Ok(response)));
            }
        }
        if let Some(last) = entries.last() {
            self.applied = last.position();
        }
        self.telemetry.commands_applied(entries.len() as u64, bytes);
        Ok(self.applied.index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_late_reply_cannot_complete_the_next_call() {
        let (requests, receive) = mpsc::sync_channel(1);
        let (reply, replies) = mpsc::sync_channel(3);
        let mut client = Client {
            requests,
            replies,
            request_id: 0,
            command_limit: 16,
            encoder: payload::CommandEncoder::new(),
        };
        assert!(matches!(
            client.execute(b"first", Duration::ZERO),
            Err(ClientError::OutcomeUnknown)
        ));
        let first = receive.try_recv().unwrap();
        thread::scope(|scope| {
            scope.spawn(move || {
                let next = receive.recv().unwrap();
                reply.send((first.id, Ok("old"))).unwrap();
                reply.send((next.id, Ok("new"))).unwrap();
            });
            assert_eq!(
                client.execute(b"next", Duration::from_secs(1)).unwrap(),
                "new"
            );
        });
    }
}
