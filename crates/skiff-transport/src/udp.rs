//! Portable nonblocking UDP transport.

use std::collections::VecDeque;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};

use bytes::BytesMut;
use socket2::{Domain, Protocol, SockRef, Socket, Type};

use crate::{Datagram, DatagramTransport, Error, ReceivedDatagram, validate_receive_limits};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux::{receive_batch, send_batch};

const SOCKET_BATCH: usize = 32;
const RECEIVE_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug)]
/// A nonblocking datagram transport backed by [`UdpSocket`].
pub struct UdpTransport {
    socket: UdpSocket,
    repair: Option<(SocketAddr, UdpSocket)>,
    receive_buffer: BytesMut,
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
            receive_buffer: BytesMut::new(),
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
            receive_buffer: BytesMut::new(),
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
        while sent < datagrams.len() {
            let remaining = &datagrams[sent..];
            let batch = &remaining[..remaining.len().min(SOCKET_BATCH)];
            let (socket, count) = if let Some((group, repair)) = &self.repair {
                let uses_repair = batch[0].destination == *group;
                let count = batch
                    .iter()
                    .take_while(|datagram| (datagram.destination == *group) == uses_repair)
                    .count();
                (if uses_repair { repair } else { &self.socket }, count)
            } else {
                (&self.socket, batch.len())
            };
            match send_to(socket, &batch[..count]) {
                Ok(written) => {
                    sent += written;
                    if written < count {
                        break;
                    }
                }
                Err(Error::WouldBlock) if sent > 0 => break,
                Err(error) => return Err(error),
            }
        }
        Ok(sent)
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
    ) -> Result<Vec<ReceivedDatagram>, Error> {
        let mut received = VecDeque::new();
        self.try_receive_into(max_datagrams, max_datagram_bytes, &mut received)?;
        Ok(received.into())
    }

    fn try_receive_into(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<(), Error> {
        received.clear();
        validate_receive_limits(max_datagrams, max_datagram_bytes)?;
        let capacity = max_datagram_bytes
            .checked_add(1)
            .ok_or(Error::InvalidInput("maximum datagram size is too large"))?;
        let buffer = &mut self.receive_buffer;
        if let Some((_, repair)) = &self.repair {
            let primary_limit = max_datagrams.div_ceil(2);
            receive_from(&self.socket, received, primary_limit, capacity, buffer)?;
            let primary_full = received.len() == primary_limit;
            receive_from(repair, received, max_datagrams, capacity, buffer)?;
            if primary_full {
                receive_from(&self.socket, received, max_datagrams, capacity, buffer)?;
            }
        } else {
            receive_from(&self.socket, received, max_datagrams, capacity, buffer)?;
        }
        if received.is_empty() {
            Err(Error::WouldBlock)
        } else {
            Ok(())
        }
    }
}

fn send_to(socket: &UdpSocket, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
    #[cfg(target_os = "linux")]
    if datagrams.len() > 1 {
        return send_batch(socket, datagrams);
    }
    for (sent, datagram) in datagrams.iter().enumerate() {
        loop {
            match socket.send_to(datagram.bytes.as_ref(), datagram.destination) {
                Ok(length) if length == datagram.bytes.len() => break,
                Ok(_) => return Err(io::Error::other("partial UDP datagram send").into()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && sent > 0 => {
                    return Ok(sent);
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(datagrams.len())
}

// Frames can outlive this call and share an allocation. Only the unused
// tail stays writable; an idle poll does not consume a slot.
fn prepare_buffer(buffer: &mut BytesMut, capacity: usize) {
    if buffer.len() < capacity {
        let slots = (RECEIVE_BUFFER_BYTES / capacity).clamp(1, SOCKET_BATCH);
        buffer.clear();
        buffer.resize(capacity * slots, 0);
    }
}

fn received_frame(
    buffer: &mut BytesMut,
    capacity: usize,
    length: usize,
    source: SocketAddr,
    truncated: bool,
) -> ReceivedDatagram {
    let max_datagram_bytes = capacity - 1;
    let mut bytes = buffer.split_to(capacity).freeze();
    bytes.truncate(length.min(max_datagram_bytes));
    ReceivedDatagram {
        source,
        bytes: bytes.into(),
        truncated: truncated || length > max_datagram_bytes,
    }
}

fn receive_from(
    socket: &UdpSocket,
    received: &mut VecDeque<ReceivedDatagram>,
    limit: usize,
    capacity: usize,
    buffer: &mut BytesMut,
) -> Result<(), Error> {
    #[cfg(target_os = "linux")]
    if limit - received.len() > 1 {
        return receive_batch(socket, received, limit, capacity, buffer);
    }
    while received.len() < limit {
        prepare_buffer(buffer, capacity);
        match socket.recv_from(&mut buffer[..capacity]) {
            Ok((length, source)) => {
                received.push_back(received_frame(buffer, capacity, length, source, false));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
