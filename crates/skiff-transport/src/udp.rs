//! Portable nonblocking UDP transport.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};

use crate::{Datagram, DatagramTransport, Error, ReceivedDatagram, validate_receive_limits};

#[derive(Debug)]
/// A nonblocking datagram transport backed by [`UdpSocket`].
pub struct UdpTransport {
    socket: UdpSocket,
}

impl UdpTransport {
    /// Binds a nonblocking portable UDP transport.
    ///
    /// # Errors
    ///
    /// Returns an error when the address cannot be bound or configured.
    pub fn bind(address: SocketAddr) -> Result<Self, Error> {
        Self::from_socket(UdpSocket::bind(address)?)
    }

    /// Wraps an existing socket and configures it as nonblocking.
    ///
    /// # Errors
    ///
    /// Returns an error when nonblocking mode cannot be enabled.
    pub fn from_socket(socket: UdpSocket) -> Result<Self, Error> {
        socket.set_nonblocking(true)?;
        Ok(Self { socket })
    }

    #[must_use]
    /// Returns the underlying socket.
    pub fn socket(&self) -> &UdpSocket {
        &self.socket
    }

    /// Joins an IPv4 multicast group.
    ///
    /// # Errors
    ///
    /// Returns an operating-system socket error when the group cannot be joined.
    pub fn join_multicast_v4(&self, group: Ipv4Addr, interface: Ipv4Addr) -> Result<(), Error> {
        self.socket.join_multicast_v4(&group, &interface)?;
        Ok(())
    }

    /// Leaves an IPv4 multicast group.
    ///
    /// # Errors
    ///
    /// Returns an operating-system socket error when the group cannot be left.
    pub fn leave_multicast_v4(&self, group: Ipv4Addr, interface: Ipv4Addr) -> Result<(), Error> {
        self.socket.leave_multicast_v4(&group, &interface)?;
        Ok(())
    }
}

impl DatagramTransport for UdpTransport {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        let mut sent = 0;
        for datagram in datagrams {
            loop {
                match self
                    .socket
                    .send_to(datagram.bytes.as_ref(), datagram.destination)
                {
                    Ok(length) if length == datagram.bytes.len() => {
                        sent += 1;
                        break;
                    }
                    Ok(_) => {
                        return Err(Error::Io(io::Error::other("partial UDP datagram send")));
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock && sent > 0 => {
                        return Ok(sent);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(sent)
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
    ) -> Result<Vec<ReceivedDatagram>, Error> {
        validate_receive_limits(max_datagrams, max_datagram_bytes)?;

        let mut received = Vec::with_capacity(max_datagrams);
        while received.len() < max_datagrams {
            let capacity = max_datagram_bytes
                .checked_add(1)
                .ok_or(Error::InvalidInput("maximum datagram size is too large"))?;
            let mut bytes = vec![0; capacity];
            match self.socket.recv_from(&mut bytes) {
                Ok((length, source)) => {
                    let truncated = length > max_datagram_bytes;
                    bytes.truncate(length.min(max_datagram_bytes));
                    received.push(ReceivedDatagram {
                        source,
                        bytes: bytes.into(),
                        truncated,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && !received.is_empty() => {
                    return Ok(received);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(received)
    }
}
