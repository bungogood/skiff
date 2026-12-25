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
mod tcp;
mod udp;

use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::ops::Range;

use bytes::Bytes;

pub use simulated::{PendingDatagram, SimulatedNetwork, SimulatedTransport};
pub use tcp::TcpTransport;
pub use udp::UdpTransport;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
/// An immutable, cheaply cloned datagram frame.
pub struct Frame(Bytes);

impl Frame {
    /// Copies a byte slice into a new frame.
    #[must_use]
    pub fn copy_from_slice(bytes: &[u8]) -> Self {
        Self(Bytes::copy_from_slice(bytes))
    }

    /// Returns the frame length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns whether the frame is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns a shared view into this frame without copying payload bytes.
    ///
    /// # Panics
    ///
    /// Panics when the range is out of bounds or does not begin before its end.
    #[must_use]
    pub fn slice(&self, range: Range<usize>) -> Self {
        Self(self.0.slice(range))
    }

    /// Returns the underlying shared bytes.
    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.0
    }

    /// Consumes the frame and returns its shared bytes.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<Bytes> for Frame {
    fn from(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

impl From<Vec<u8>> for Frame {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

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

#[derive(Clone, Debug, Eq, PartialEq)]
/// A datagram received from a transport.
pub struct ReceivedDatagram {
    /// Source socket address.
    pub source: SocketAddr,
    /// Received payload, bounded by the requested maximum size.
    pub bytes: Frame,
    /// Whether bytes beyond the requested maximum size were discarded.
    pub truncated: bool,
}

/// A nonblocking, message-oriented transport.
pub trait DatagramTransport {
    /// Attempts to send an ordered prefix of the supplied datagrams.
    ///
    /// # Errors
    ///
    /// Returns an I/O or configuration error, or [`Error::WouldBlock`] if no
    /// datagram can be accepted immediately.
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error>;

    /// Receives up to `max_datagrams` without blocking.
    ///
    /// # Errors
    ///
    /// Returns an I/O or configuration error, or [`Error::WouldBlock`] when no
    /// datagram is available.
    fn try_receive(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
    ) -> Result<Vec<ReceivedDatagram>, Error>;

    /// Receives into a reusable batch, replacing its previous contents.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::try_receive`].
    fn try_receive_into(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<(), Error> {
        received.clear();
        received.extend(self.try_receive(max_datagrams, max_datagram_bytes)?);
        Ok(())
    }
}

impl<T: DatagramTransport + ?Sized> DatagramTransport for Box<T> {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        (**self).try_send(datagrams)
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
    ) -> Result<Vec<ReceivedDatagram>, Error> {
        (**self).try_receive(max_datagrams, max_datagram_bytes)
    }

    fn try_receive_into(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<(), Error> {
        (**self).try_receive_into(max_datagrams, max_datagram_bytes, received)
    }
}

fn validate_receive_limits(max_datagrams: usize, max_datagram_bytes: usize) -> Result<(), Error> {
    if max_datagrams == 0 || max_datagram_bytes == 0 {
        return Err(Error::InvalidInput("receive limits must be positive"));
    }
    Ok(())
}
