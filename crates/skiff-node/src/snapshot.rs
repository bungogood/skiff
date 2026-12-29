use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use skiff_core::{LogIndex, LogPosition, NodeId, Term};
use skiff_storage::{FileStorage, PreparedSnapshot, SnapshotStager};
use skiff_transport::{SnapshotLimits, SnapshotListener, request_snapshot};

use crate::{
    config::{NodeConfig, SnapshotTransfer},
    service::StateMachine,
};

/// Serialize an owned, immutable application image on the snapshot worker.
pub type SnapshotWriter = Box<dyn FnOnce(&mut dyn Write) -> io::Result<()> + Send>;

type Capture<M> = fn(&M, &<M as StateMachine>::State) -> io::Result<SnapshotWriter>;
pub(crate) type SnapshotDecoder<S> = fn(&mut dyn Read) -> io::Result<S>;

/// A state machine that can checkpoint and restore its applied state.
pub trait SnapshotStateMachine: StateMachine {
    /// Capture an owned, frozen view between applies on the voter thread.
    /// Serialization runs on a background worker.
    ///
    /// # Errors
    ///
    /// Returns an error if a view cannot be captured.
    fn capture(&self, state: &Self::State) -> io::Result<SnapshotWriter>;

    /// Decode independent state from the entire snapshot payload.
    /// Skiff installs the result only after validating the image.
    ///
    /// # Errors
    ///
    /// Returns an error if the snapshot payload cannot be decoded.
    fn decode_snapshot(reader: &mut dyn Read) -> io::Result<Self::State>;
}

pub(crate) fn restore<M: StateMachine>(
    state: &mut M::State,
    storage: &FileStorage,
    applied: LogIndex,
    snapshots: Option<&Snapshots<M>>,
) -> io::Result<LogPosition> {
    let restored = storage.restore_snapshot(|reader| {
        let snapshots = snapshots.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "selected snapshot requires a snapshot-capable state machine",
            )
        })?;
        (snapshots.decode)(reader)
    })?;
    let position = restored
        .as_ref()
        .map_or_else(LogPosition::default, |(position, _)| *position);
    if position.index != applied {
        return Err(io::Error::other(
            "snapshot does not match the recovered application boundary",
        ));
    }
    if let Some((_, replacement)) = restored {
        *state = replacement;
    }
    Ok(position)
}

/// Completion of one independently requested local snapshot.
pub struct SnapshotTicket(Receiver<io::Result<LogPosition>>);

/// Local checkpoint control, independent of command admission.
pub struct SnapshotClient {
    send: SyncSender<SnapshotRequest>,
    active: Arc<AtomicBool>,
}

impl SnapshotClient {
    pub(crate) fn channel() -> (Self, Receiver<SnapshotRequest>) {
        let (send, receive) = mpsc::sync_channel(1);
        let active = Arc::new(AtomicBool::new(false));
        (Self { send, active }, receive)
    }

    /// Queue a checkpoint of this voter's applied prefix, including on followers.
    ///
    /// # Errors
    ///
    /// Returns `WouldBlock` if a request is in flight or `BrokenPipe` if the voter stopped.
    pub fn request(&self) -> io::Result<SnapshotTicket> {
        let (request, ticket) = SnapshotRequest::begin(&self.active)?;
        self.send.try_send(request).map_err(|error| match error {
            TrySendError::Full(_) => io::ErrorKind::WouldBlock,
            TrySendError::Disconnected(_) => io::ErrorKind::BrokenPipe,
        })?;
        Ok(ticket)
    }
}

impl SnapshotTicket {
    /// Wait for durable publication. Ending the wait does not cancel the job.
    ///
    /// # Errors
    ///
    /// Returns a capture, publication, timeout, or worker error.
    pub fn wait(self, timeout: Duration) -> io::Result<LogPosition> {
        self.0.recv_timeout(timeout).map_err(|error| match error {
            RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
            RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe,
        })?
    }
}

pub(crate) struct SnapshotRequest {
    reply: SyncSender<io::Result<LogPosition>>,
    permit: SnapshotPermit,
}

struct SnapshotPermit(Arc<AtomicBool>);

impl Drop for SnapshotPermit {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl SnapshotRequest {
    pub(crate) fn begin(active: &Arc<AtomicBool>) -> io::Result<(Self, SnapshotTicket)> {
        if active.swap(true, Ordering::Acquire) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let (reply, result) = mpsc::sync_channel(1);
        let permit = SnapshotPermit(Arc::clone(active));
        Ok((Self { reply, permit }, SnapshotTicket(result)))
    }

    pub(crate) fn complete(self, result: io::Result<LogPosition>) {
        drop(self.permit);
        let _ = self.reply.try_send(result);
    }
}

pub(crate) struct Checkpoint {
    position: LogPosition,
    write: SnapshotWriter,
    pub(crate) request: SnapshotRequest,
}

pub(crate) struct PreparedCheckpoint {
    pub(crate) prepared: PreparedSnapshot,
    pub(crate) request: SnapshotRequest,
}

impl Checkpoint {
    pub(crate) fn new(
        position: LogPosition,
        write: SnapshotWriter,
        request: SnapshotRequest,
    ) -> Self {
        Self {
            position,
            write,
            request,
        }
    }

    pub(crate) fn prepare(
        self,
        stager: &SnapshotStager,
        max_bytes: Option<u64>,
    ) -> Option<PreparedCheckpoint> {
        let Self {
            position,
            write,
            request,
        } = self;
        let prepared = catch_unwind(AssertUnwindSafe(|| {
            stager.stage(position, |output| match max_bytes {
                Some(remaining) => write(&mut BoundedWriter { output, remaining }),
                None => write(output),
            })
        }))
        .unwrap_or_else(|_| Err(io::Error::other("snapshot encoder panicked")));
        match prepared {
            Ok(prepared) => Some(PreparedCheckpoint { prepared, request }),
            Err(error) => {
                request.complete(Err(error));
                None
            }
        }
    }
}

struct BoundedWriter<'a> {
    output: &'a mut dyn Write,
    remaining: u64,
}

impl Write for BoundedWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.len() as u64 > self.remaining {
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "snapshot payload exceeds snapshot_transfer.max_bytes",
            ));
        }
        let written = self.output.write(buffer)?;
        self.remaining -= written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

pub(crate) struct Snapshots<M: StateMachine> {
    capture: Capture<M>,
    pub(crate) decode: SnapshotDecoder<M::State>,
    requests: Receiver<SnapshotRequest>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Offer {
    pub(crate) term: Term,
    pub(crate) position: LogPosition,
}

pub(crate) struct Incoming<S> {
    pub(crate) leader: NodeId,
    pub(crate) offer: Offer,
    pub(crate) prepared: PreparedSnapshot,
    pub(crate) state: S,
}

enum ReceiverWork<S> {
    Fetch {
        leader: NodeId,
        address: SocketAddr,
        offer: Offer,
    },
    Release(S),
}

pub(crate) struct Transfer<S> {
    peers: BTreeMap<NodeId, SocketAddr>,
    offers: Arc<Mutex<BTreeMap<NodeId, Offer>>>,
    sender: Option<JoinHandle<()>>,
    sender_stop: Arc<AtomicBool>,
    receiver: Option<(SyncSender<ReceiverWork<S>>, JoinHandle<()>)>,
    received: Receiver<Option<Incoming<S>>>,
    fetching: bool,
}

impl<S: Send + 'static> Transfer<S> {
    pub(crate) fn spawn(
        config: &NodeConfig,
        settings: &SnapshotTransfer,
        application_id: &str,
        storage: &FileStorage,
        decode: SnapshotDecoder<S>,
    ) -> io::Result<Self> {
        let listener = SnapshotListener::bind(settings.bind)?;
        let local = config.node_id;
        let peers: BTreeMap<_, _> = config
            .peers
            .iter()
            .map(|peer| {
                (
                    peer.id,
                    peer.snapshot_address.expect("validated snapshot peer"),
                )
            })
            .collect();
        let binding = snapshot_binding(config, application_id);
        let limits = snapshot_limits(settings.max_bytes.get(), binding.len())?;
        let send_stager = storage.snapshot_stager()?;
        let receive_stager = storage.snapshot_stager()?;
        let (work, requested) = mpsc::sync_channel(1);
        let (completed, results) = mpsc::sync_channel(1);
        let offers = Arc::new(Mutex::new(BTreeMap::new()));
        let sender_stop = Arc::new(AtomicBool::new(false));
        let mut transfer = Self {
            peers,
            offers,
            sender: None,
            sender_stop,
            receiver: None,
            received: results,
            fetching: false,
        };
        let send_peers = transfer.peers.clone();
        let send_binding = Arc::clone(&binding);
        let offers = Arc::clone(&transfer.offers);
        let stop = Arc::clone(&transfer.sender_stop);
        transfer.sender = Some(
            thread::Builder::new()
                .name("skiff-snapshot-send".into())
                .spawn(move || {
                    serve_snapshots(
                        &listener,
                        limits,
                        &send_peers,
                        &offers,
                        &stop,
                        &send_stager,
                        &send_binding,
                    );
                })?,
        );
        let receiver = thread::Builder::new()
            .name("skiff-snapshot-receive".into())
            .spawn(move || {
                let mut received_binding = vec![0; binding.len()];
                for job in requested {
                    match job {
                        ReceiverWork::Fetch {
                            leader,
                            address,
                            offer,
                        } => {
                            let installed = catch_unwind(AssertUnwindSafe(|| {
                                let reader = request_snapshot(
                                    address,
                                    skiff_transport::SnapshotRequest {
                                        requester: local,
                                        term: offer.term,
                                        position: offer.position,
                                    },
                                    limits,
                                )?;
                                let prepared = stage_download(
                                    &receive_stager,
                                    offer.position,
                                    reader,
                                    &binding,
                                    &mut received_binding,
                                )?;
                                let state = prepared.decode(decode)?;
                                Ok::<_, io::Error>(Incoming {
                                    leader,
                                    offer,
                                    prepared,
                                    state,
                                })
                            }))
                            .ok()
                            .and_then(Result::ok);
                            if completed.send(installed).is_err() {
                                break;
                            }
                        }
                        ReceiverWork::Release(state) => drop(state),
                    }
                }
            })?;
        transfer.receiver = Some((work, receiver));
        Ok(transfer)
    }

    pub(crate) fn advertise(&self, recipient: NodeId, offer: Offer) {
        self.offers
            .lock()
            .expect("offers lock")
            .insert(recipient, offer);
    }

    pub(crate) fn withdraw(&self) {
        self.offers.lock().expect("offers lock").clear();
    }

    pub(crate) fn fetch(&mut self, leader: NodeId, offer: Offer) {
        if self.fetching {
            return;
        }
        if let Some(address) = self.peers.get(&leader).copied() {
            self.fetching = self
                .work()
                .try_send(ReceiverWork::Fetch {
                    leader,
                    address,
                    offer,
                })
                .is_ok();
        }
    }

    pub(crate) fn poll(&mut self) -> io::Result<Option<Incoming<S>>> {
        match self.received.try_recv() {
            Ok(received) => {
                self.fetching = false;
                Ok(received)
            }
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(io::Error::other("snapshot receiver stopped")),
        }
    }

    pub(crate) fn release(&self, state: S) {
        // A completed fetch returns the queue slot for the previous image.
        let _ = self.work().try_send(ReceiverWork::Release(state));
    }

    fn work(&self) -> &SyncSender<ReceiverWork<S>> {
        &self
            .receiver
            .as_ref()
            .expect("snapshot receiver is running")
            .0
    }
}

/// The application image is shared by voters; each receiver stages it with
/// its own per-voter storage manifest.
fn snapshot_binding(config: &NodeConfig, application_id: &str) -> Arc<[u8]> {
    let mut voters: Vec<_> = config
        .peers
        .iter()
        .map(|peer| peer.id)
        .chain([config.node_id])
        .collect();
    voters.sort_unstable();
    let mut binding = Vec::from((voters.len() as u64).to_be_bytes());
    for voter in voters {
        binding.extend_from_slice(&voter.to_be_bytes());
    }
    let frame_budget =
        u16::try_from(config.append_frame_bytes()).expect("validated cluster frame budget");
    binding.extend_from_slice(&frame_budget.to_be_bytes());
    binding.push(u8::try_from(application_id.len()).expect("validated application ID"));
    binding.extend_from_slice(application_id.as_bytes());
    binding.into()
}

fn snapshot_limits(max_bytes: u64, binding_len: usize) -> io::Result<SnapshotLimits> {
    let max_bytes = max_bytes.checked_add(binding_len as u64).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "snapshot byte limit overflows")
    })?;
    Ok(SnapshotLimits {
        max_bytes,
        io_timeout: Duration::from_secs(2),
        overall_timeout: Duration::from_secs(30),
    })
}

fn serve_snapshots(
    listener: &SnapshotListener,
    limits: SnapshotLimits,
    peers: &BTreeMap<NodeId, SocketAddr>,
    offers: &Mutex<BTreeMap<NodeId, Offer>>,
    stop: &AtomicBool,
    stager: &SnapshotStager,
    binding: &[u8],
) {
    while !stop.load(Ordering::Relaxed) {
        let Ok(Some(incoming)) = listener.try_request(limits) else {
            thread::park_timeout(Duration::from_millis(10));
            continue;
        };
        let request = incoming.request();
        if peers
            .get(&request.requester)
            .is_none_or(|peer| peer.ip() != incoming.peer_addr().ip())
            || offers.lock().expect("offers lock").get(&request.requester)
                != Some(&Offer {
                    term: request.term,
                    position: request.position,
                })
        {
            continue;
        }
        if let Ok(image) = stager.open_snapshot(request.position)
            && let Some(length) = image.len().checked_add(binding.len() as u64)
        {
            let _ = incoming.send(length, binding.chain(image));
        }
    }
}

fn stage_download(
    stager: &SnapshotStager,
    position: LogPosition,
    mut reader: skiff_transport::SnapshotReader,
    binding: &[u8],
    received_binding: &mut [u8],
) -> io::Result<PreparedSnapshot> {
    reader.read_exact(received_binding)?;
    if received_binding != binding {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot voter or application mismatch",
        ));
    }
    stager.stage(position, |writer| {
        io::copy(&mut reader, writer)?;
        reader.finish()
    })
}

impl<S> Drop for Transfer<S> {
    fn drop(&mut self) {
        self.sender_stop.store(true, Ordering::Relaxed);
        if let Some((work, receiver)) = self.receiver.take() {
            drop(work);
            let _ = receiver.join();
        }
        if let Some(sender) = self.sender.take() {
            sender.thread().unpark();
            let _ = sender.join();
        }
    }
}

impl<M: SnapshotStateMachine> Snapshots<M> {
    pub(crate) fn new(requests: Receiver<SnapshotRequest>) -> Self {
        Self {
            capture: M::capture,
            decode: M::decode_snapshot,
            requests,
        }
    }
}

impl<M: StateMachine> Snapshots<M> {
    pub(crate) fn capture(
        &self,
        machine: &M,
        state: &M::State,
        position: LogPosition,
    ) -> Option<Checkpoint> {
        let request = self.requests.try_recv().ok()?;
        let write = if position.index == 0 {
            Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "no applied entries",
            ))
        } else {
            (self.capture)(machine, state)
        };
        match write {
            Ok(write) => Some(Checkpoint::new(position, write, request)),
            Err(error) => {
                request.complete(Err(error));
                None
            }
        }
    }
}
