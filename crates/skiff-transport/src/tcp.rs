//! Length-delimited TCP stream transport.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};

use crate::{Error, StreamTransport};

#[derive(Debug)]
/// A stream transport using four-byte, big-endian frame lengths.
pub struct TcpTransport {
    stream: TcpStream,
}

impl TcpTransport {
    /// Connects a framed TCP transport.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection cannot be established.
    pub fn connect(address: SocketAddr) -> Result<Self, Error> {
        Ok(Self {
            stream: TcpStream::connect(address)?,
        })
    }

    #[must_use]
    /// Wraps an established stream.
    pub fn from_stream(stream: TcpStream) -> Self {
        Self { stream }
    }

    #[must_use]
    /// Returns the underlying stream.
    pub fn stream(&self) -> &TcpStream {
        &self.stream
    }
}

impl StreamTransport for TcpTransport {
    fn send_frame(&mut self, frame: &[u8]) -> Result<(), Error> {
        let length = u32::try_from(frame.len())
            .map_err(|_| Error::InvalidInput("frame exceeds the TCP length prefix"))?;
        self.stream.write_all(&length.to_be_bytes())?;
        self.stream.write_all(frame)?;
        Ok(())
    }

    fn receive_frame(&mut self, max_frame_bytes: usize) -> Result<Vec<u8>, Error> {
        if max_frame_bytes == 0 {
            return Err(Error::InvalidInput("maximum frame size must be positive"));
        }
        let mut prefix = [0; 4];
        self.stream.read_exact(&mut prefix)?;
        let length = u32::from_be_bytes(prefix) as usize;
        if length > max_frame_bytes {
            return Err(Error::InvalidInput(
                "received frame exceeds configured limit",
            ));
        }
        let mut frame = vec![0; length];
        self.stream.read_exact(&mut frame)?;
        Ok(frame)
    }
}
