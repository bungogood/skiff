//! Wire encoding and transport implementations used by Skiff nodes.
//!
//! The crate separates protocol framing from its datagram and stream transports.
//! [`SimulatedNetwork`] provides deterministic datagram delivery for tests, while
//! [`linux`] and [`portable`] expose the low-level runtime adapters used by the
//! node binary.

#[cfg(unix)]
pub mod portable;
pub mod protocol;
pub mod simulated;
pub mod tcp;
pub mod udp;

#[cfg(target_os = "linux")]
pub mod linux;

#[cfg(unix)]
mod platform;

use std::io;
use std::net::SocketAddr;

pub use protocol::{Error as ProtocolError, MAX_COMMAND_BYTES, MAX_DATAGRAM_BYTES, Packet};
pub use simulated::{PendingDatagram, SimulatedNetwork, SimulatedTransport};
pub use tcp::TcpTransport;
pub use udp::UdpTransport;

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
/// A borrowed datagram to send to a destination.
pub struct Datagram<'a> {
    /// Destination socket address.
    pub destination: SocketAddr,
    /// Datagram payload.
    pub bytes: &'a [u8],
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// A datagram received from a transport.
pub struct ReceivedDatagram {
    /// Source socket address.
    pub source: SocketAddr,
    /// Received payload, bounded by the requested maximum size.
    pub bytes: Vec<u8>,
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
}

/// A blocking transport for length-delimited frames.
pub trait StreamTransport {
    /// Writes one length-delimited frame.
    ///
    /// # Errors
    ///
    /// Returns an error when the frame is too large or the stream write fails.
    fn send_frame(&mut self, frame: &[u8]) -> Result<(), Error>;

    /// Reads one length-delimited frame.
    ///
    /// # Errors
    ///
    /// Returns an error when the frame exceeds the limit or the stream read fails.
    fn receive_frame(&mut self, max_frame_bytes: usize) -> Result<Vec<u8>, Error>;
}

fn validate_receive_limits(max_datagrams: usize, max_datagram_bytes: usize) -> Result<(), Error> {
    if max_datagrams == 0 || max_datagram_bytes == 0 {
        return Err(Error::InvalidInput("receive limits must be positive"));
    }
    Ok(())
}
