use std::fmt;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bytes::Bytes;
use skiff_core::{Entry, LogIndex, Node, NodeId, Role, Term};
use skiff_transport::protocol::APPEND_OVERHEAD_BYTES;

use crate::config::NodeConfig;
use crate::runtime::{Application, ContiguousApplication};
use crate::telemetry::Telemetry;
use crate::{disk, payload};

type Reply<R> = SyncSender<Result<R, ClientError>>;
/// A setup or terminal error with its original cause where available.
pub type VoterError = Box<dyn std::error::Error + Send + Sync>;

/// A bounded handle for submitting commands to one local voter.
pub struct Client<R> {
    requests: SyncSender<Request<R>>,
    command_limit: usize,
    encoder: payload::CommandEncoder,
}

struct Request<R> {
    command: Bytes,
    reply: Reply<R>,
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
        let command = self.encoder.encode(command);
        let (reply, result) = mpsc::sync_channel(1);
        self.requests
            .try_send(Request {
                command,
                reply,
                timing,
            })
            .map_err(|error| match error {
                TrySendError::Full(_) => ClientError::Busy,
                TrySendError::Disconnected(_) => ClientError::Unavailable,
            })?;
        result
            .recv_timeout(timing.remaining(Instant::now()))
            .map_err(|_| ClientError::OutcomeUnknown)?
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
    /// All peers run the same deterministic, replay-safe callback against
    /// initially empty application state. After restart, the first committed
    /// request may trigger replay; startup does not mean the voter is leader
    /// or caught up. The callback runs serially and must not call its own
    /// blocking client. Encode ordinary application rejections in `R`;
    /// an `io::Error` stops the voter.
    ///
    /// # Errors
    ///
    /// Returns a startup error if the worker, transport, or WAL cannot open.
    pub fn start<R: Send + 'static>(
        config: NodeConfig,
        application_id: &str,
        apply: impl FnMut(&[u8]) -> io::Result<R> + Send + 'static,
    ) -> Result<(Self, Client<R>), VoterError> {
        validate_storage_config(&config, application_id)?;
        let application_id = application_id.to_owned();
        let command_limit =
            payload::max_command_bytes(config.append_frame_bytes() - APPEND_OVERHEAD_BYTES);
        let (requests, receive) = mpsc::sync_channel(1);
        let (ready, startup) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let worker = thread::Builder::new().name("skiff-voter".into()).spawn(
            move || -> Result<(), VoterError> {
                let telemetry = Telemetry::new(config.meter.as_ref());
                let application = ClientApplication {
                    apply,
                    requests: receive,
                    contiguous: ContiguousApplication::default(),
                    admission: None,
                    pending: None,
                    telemetry: telemetry.clone(),
                };
                let mut runtime =
                    match disk::open(&config, application, &application_id, telemetry.clone()) {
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
            command_limit,
            encoder: payload::CommandEncoder::new(),
        };
        Ok((voter, client))
    }

    /// Stop accepting commands and finish local WAL writes. This does not
    /// wait for a quorum or cancel previously admitted commands.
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

struct ClientApplication<F, R> {
    apply: F,
    requests: Receiver<Request<R>>,
    contiguous: ContiguousApplication,
    admission: Option<Reply<R>>,
    pending: Option<((Term, LogIndex), Reply<R>)>,
    telemetry: Telemetry,
}

impl<R, F: FnMut(&[u8]) -> io::Result<R>> Application for ClientApplication<F, R> {
    type Error = io::Error;

    fn accepts(&self, command: &[u8]) -> bool {
        payload::with_command(command, |_| ()).is_ok()
    }

    fn next_proposal(&mut self, node: &Node) -> Option<Bytes> {
        let Request {
            command,
            reply,
            timing,
        } = self.requests.try_recv().ok()?;
        // The sole client has already returned from its preceding call.
        self.pending = None;
        if timing.remaining(Instant::now()).is_zero() {
            return None;
        }
        if node.role() == Role::Leader {
            self.admission = Some(reply);
            return Some(command);
        }
        self.telemetry.proposal_deferred("not_leader");
        let _ = reply.try_send(Err(ClientError::NotLeader(node.leader_id())));
        None
    }

    fn proposal_admission(&mut self, entry: Option<&Entry>) {
        let reply = self.admission.take().expect("client proposal in progress");
        if let Some(entry) = entry {
            self.pending = Some(((entry.term, entry.index), reply));
        } else {
            let _ = reply.try_send(Err(ClientError::Busy));
        }
    }

    fn apply(&mut self, entries: &[Entry]) -> Result<LogIndex, Self::Error> {
        let through = self.contiguous.apply(entries).map_err(io::Error::other)?;
        let mut bytes = 0;
        for entry in entries {
            let response = payload::with_command(&entry.command, |command| {
                bytes += command.len() as u64;
                (self.apply)(command)
            })
            .map_err(io::Error::other)??;
            // A higher term may replace the same index with a different request.
            if self
                .pending
                .as_ref()
                .is_some_and(|(location, _)| *location == (entry.term, entry.index))
                && let Some((_, reply)) = self.pending.take()
            {
                let _ = reply.try_send(Ok(response));
            }
        }
        self.telemetry.commands_applied(entries.len() as u64, bytes);
        Ok(through)
    }
}
