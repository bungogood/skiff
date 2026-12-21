//! Portable nonblocking UDP transport.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};

use socket2::{Domain, Protocol, SockRef, Socket, Type};

use crate::{Datagram, DatagramTransport, Error, ReceivedDatagram, validate_receive_limits};

#[derive(Debug)]
/// A nonblocking datagram transport backed by [`UdpSocket`].
pub struct UdpTransport {
    socket: UdpSocket,
    repair: Option<(SocketAddr, UdpSocket)>,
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

    /// Binds a wildcard IPv4 listener and configures one multicast profile.
    ///
    /// The socket uses address reuse for portable group reception, sends group
    /// traffic only on `interface`, limits it to the local network, and disables
    /// local multicast loopback. Unicast sends continue to use the same socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the addresses are invalid or the socket cannot be
    /// bound, configured, or joined to the group.
    pub fn bind_multicast_v4(
        address: SocketAddr,
        group: SocketAddrV4,
        interface: Ipv4Addr,
    ) -> Result<Self, Error> {
        validate_multicast_config(address, group, interface)?;

        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        socket.bind(&address.into())?;
        socket.set_multicast_if_v4(&interface)?;
        socket.set_multicast_ttl_v4(1)?;
        socket.set_multicast_loop_v4(false)?;
        socket.join_multicast_v4(group.ip(), &interface)?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket: socket.into(),
            repair: None,
        })
    }

    /// Wraps an existing socket and configures it as nonblocking.
    ///
    /// # Errors
    ///
    /// Returns an error when nonblocking mode cannot be enabled.
    pub fn from_socket(socket: UdpSocket) -> Result<Self, Error> {
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            repair: None,
        })
    }

    /// Joins a repair multicast group on a separate socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the repair group uses the primary port or when
    /// the new multicast socket cannot be configured.
    pub fn with_repair_multicast(
        mut self,
        group: SocketAddrV4,
        interface: Ipv4Addr,
    ) -> Result<Self, Error> {
        if group.port() == self.socket.local_addr()?.port() {
            return Err(Error::InvalidInput(
                "repair multicast needs a separate port",
            ));
        }
        let bind = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, group.port());
        let repair = Self::bind_multicast_v4(bind.into(), group, interface)?;
        self.repair = Some((group.into(), repair.socket));
        Ok(self)
    }

    #[must_use]
    /// Returns the underlying socket.
    pub fn socket(&self) -> &UdpSocket {
        &self.socket
    }

    /// Requests UDP send and receive buffer sizes. The OS may grant less.
    ///
    /// # Errors
    ///
    /// Returns an operating-system error if a buffer cannot be configured.
    pub fn set_buffer_sizes(&self, bytes: usize) -> Result<(), Error> {
        for socket in
            std::iter::once(&self.socket).chain(self.repair.iter().map(|(_, socket)| socket))
        {
            let socket = SockRef::from(socket);
            socket.set_send_buffer_size(bytes)?;
            socket.set_recv_buffer_size(bytes)?;
        }
        Ok(())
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

fn validate_multicast_config(
    address: SocketAddr,
    group: SocketAddrV4,
    interface: Ipv4Addr,
) -> Result<(), Error> {
    if address.ip() != Ipv4Addr::UNSPECIFIED {
        return Err(Error::InvalidInput(
            "IPv4 multicast reception requires a wildcard bind address",
        ));
    }
    if address.port() == 0 || address.port() != group.port() {
        return Err(Error::InvalidInput(
            "multicast bind and group ports must be equal and nonzero",
        ));
    }
    if !group.ip().is_multicast() {
        return Err(Error::InvalidInput(
            "group is not an IPv4 multicast address",
        ));
    }
    if interface.is_unspecified() || interface.is_multicast() || interface.is_broadcast() {
        return Err(Error::InvalidInput(
            "multicast interface must be an explicit unicast IPv4 address",
        ));
    }
    Ok(())
}

impl DatagramTransport for UdpTransport {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        let mut sent = 0;
        for datagram in datagrams {
            let repair = self
                .repair
                .as_ref()
                .filter(|(group, _)| *group == datagram.destination);
            let socket = repair.map_or(&self.socket, |(_, socket)| socket);
            loop {
                match socket.send_to(datagram.bytes.as_ref(), datagram.destination) {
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
        let capacity = max_datagram_bytes
            .checked_add(1)
            .ok_or(Error::InvalidInput("maximum datagram size is too large"))?;
        let mut received = Vec::with_capacity(max_datagrams);
        if let Some((_, repair)) = &self.repair {
            let primary_limit = max_datagrams.div_ceil(2);
            receive_from(&self.socket, &mut received, primary_limit, capacity)?;
            let primary_full = received.len() == primary_limit;
            receive_from(repair, &mut received, max_datagrams, capacity)?;
            if primary_full {
                receive_from(&self.socket, &mut received, max_datagrams, capacity)?;
            }
        } else {
            receive_from(&self.socket, &mut received, max_datagrams, capacity)?;
        }
        if received.is_empty() {
            Err(Error::WouldBlock)
        } else {
            Ok(received)
        }
    }
}

fn receive_from(
    socket: &UdpSocket,
    received: &mut Vec<ReceivedDatagram>,
    limit: usize,
    capacity: usize,
) -> Result<(), Error> {
    let max_datagram_bytes = capacity - 1;
    while received.len() < limit {
        let mut bytes = vec![0; capacity];
        match socket.recv_from(&mut bytes) {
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
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
