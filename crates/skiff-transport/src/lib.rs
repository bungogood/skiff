//! Wire encoding and transport implementations used by Skiff nodes.
//!
//! The crate exposes one message interface implemented by UDP, framed TCP, and
//! the deterministic [`SimulatedNetwork`] used in tests.
//!
//! UDP receives into batches of reusable buffer space. Each [`Frame`] owns
//! its slice without another payload copy, and frame clones share that memory.

#[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
pub mod bypass;
pub mod protocol;
mod simulated;
mod snapshot;
mod tcp;
mod udp;

use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;

use bytes::Bytes;

pub use simulated::{PendingDatagram, SimulatedNetwork, SimulatedTransport};
pub use snapshot::{
    IncomingSnapshot, SnapshotLimits, SnapshotListener, SnapshotReader, SnapshotRequest,
    request_snapshot,
};
pub use tcp::TcpTransport;
pub use udp::{DtlsGroup, DtlsUdp, UDP_ENCRYPTION_OVERHEAD, UdpTransport};

/// An immutable, cheaply cloned datagram frame.
pub type Frame = Bytes;

#[derive(Debug, thiserror::Error)]
/// An error produced by a transport implementation.
pub enum Error {
    #[error("transport operation would block")]
    WouldBlock,
    #[error("invalid transport configuration: {0}")]
    InvalidInput(&'static str),
    #[error("transport I/O error: {0}")]
    Io(#[source] io::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        if error.kind() == io::ErrorKind::WouldBlock {
            Self::WouldBlock
        } else {
            Self::Io(error)
        }
    }
}

#[derive(Clone, Copy, Debug)]
/// A borrowed frame to send to a destination.
pub struct Datagram<'a> {
    /// Destination socket address.
    pub destination: SocketAddr,
    /// Datagram payload.
    pub bytes: &'a Frame,
}

/// The disposition of a contiguous prefix of a send batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SendProgress {
    /// Accepted by the socket. This does not imply delivery.
    Sent(usize),
    /// Accepted by the transport's queue, with no socket write implied yet.
    Queued(usize),
    /// The transport deliberately discarded this frame. Raft may regenerate it.
    Dropped(usize),
    /// The socket rejected the first frame with `EMSGSIZE`.
    MtuExceeded,
}

impl SendProgress {
    /// Number of frames handled, including intentional drops.
    #[must_use]
    pub const fn count(self) -> usize {
        match self {
            Self::Sent(count) | Self::Queued(count) | Self::Dropped(count) => count,
            Self::MtuExceeded => 1,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// A datagram received from a transport.
pub struct ReceivedDatagram {
    /// Source socket address.
    pub source: SocketAddr,
    /// Received payload, bounded by [`protocol::MAX_DATAGRAM_BYTES`].
    pub bytes: Frame,
}

/// Diagnostics from one receive poll. Only complete frames enter the batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReceiveProgress {
    /// Datagrams discarded because they exceeded the receive ceiling.
    pub oversized: usize,
}

/// A nonblocking transport for complete Skiff frames.
///
/// A stream adapter handles its own framing. The interface does not guarantee
/// delivery or ordering; Raft handles missing or reordered frames.
pub trait DatagramTransport {
    /// Handles an ordered prefix without waiting. The caller retains the
    /// unhandled suffix and can offer it again. A transport can report a drop
    /// to retire work for a backpressured peer without blocking other peers.
    ///
    /// # Errors
    ///
    /// Returns an I/O or configuration error, or [`Error::WouldBlock`] if the
    /// transport can't make progress on this batch now.
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<SendProgress, Error>;

    /// Receives up to `max_datagrams` without blocking, replacing the contents
    /// of the caller's reusable batch. The wire format fixes the frame-size
    /// ceiling. Oversized datagrams count toward the limit but never enter
    /// the batch.
    ///
    /// # Errors
    ///
    /// Returns an I/O or configuration error, or [`Error::WouldBlock`] when no
    /// datagram is available and no oversized datagram was discarded.
    fn try_receive(
        &mut self,
        max_datagrams: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<ReceiveProgress, Error>;
}

impl<T: DatagramTransport + ?Sized> DatagramTransport for Box<T> {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<SendProgress, Error> {
        (**self).try_send(datagrams)
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<ReceiveProgress, Error> {
        (**self).try_receive(max_datagrams, received)
    }
}

fn validate_receive_batch(max_datagrams: usize) -> Result<(), Error> {
    if max_datagrams == 0 {
        return Err(Error::InvalidInput("receive batch size must be positive"));
    }
    Ok(())
}

fn directed_control_prefix<'a, 'b>(
    datagrams: &'a [Datagram<'b>],
) -> Result<&'a [Datagram<'b>], Error> {
    match datagrams.iter().position(|datagram| {
        datagram.destination.ip().is_multicast() && protocol::snapshot_offer_frame(datagram.bytes)
    }) {
        Some(0) => Err(Error::InvalidInput("snapshot offers must be directed")),
        Some(index) => Ok(&datagrams[..index]),
        None => Ok(datagrams),
    }
}
