//! Portable nonblocking UDP transport.

mod dtls;
#[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
mod ingress;
mod security;
pub use dtls::{DtlsGroup, DtlsUdp};
pub use security::UDP_ENCRYPTION_OVERHEAD;

use std::collections::VecDeque;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};

use bytes::{Buf, BytesMut};
use socket2::{Domain, Protocol, SockRef, Socket, Type};

use crate::{
    Datagram, DatagramTransport, Error, Frame, ReceivedDatagram, SendProgress,
    directed_control_prefix, protocol::append_data_frame, validate_receive_limits,
};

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
    receive_buffer: BytesMut,
    #[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
    ingress: Option<ingress::MulticastRx>,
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
        Self::from_socket(socket.into())
    }

    fn from_socket(socket: UdpSocket) -> Result<Self, Error> {
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            receive_buffer: BytesMut::new(),
            #[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
            ingress: None,
        })
    }

    /// Receive multicast data from a Linux bypass queue. UDP still services
    /// group membership, the directed control path, and all sends.
    #[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
    #[must_use]
    pub fn with_multicast_rx(
        mut self,
        group: SocketAddrV4,
        receiver: crate::bypass::Receiver,
    ) -> Self {
        self.ingress = Some(ingress::MulticastRx::new(group, receiver));
        self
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
        let socket = SockRef::from(&self.socket);
        socket.set_send_buffer_size(bytes)?;
        socket.set_recv_buffer_size(bytes)?;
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
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<SendProgress, Error> {
        let datagrams = directed_control_prefix(datagrams)?;
        let mut sent = 0;
        while sent < datagrams.len() {
            let remaining = &datagrams[sent..];
            let batch = &remaining[..remaining.len().min(SOCKET_BATCH)];
            match send_to(&self.socket, batch) {
                Ok(written) => {
                    sent += written;
                    if written < batch.len() {
                        break;
                    }
                }
                Err(Error::WouldBlock) if sent > 0 => break,
                Err(error) => return Err(error),
            }
        }
        Ok(SendProgress::Sent(sent))
    }

    fn try_receive(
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
        receive_from(
            &self.socket,
            received,
            max_datagrams,
            capacity,
            &mut self.receive_buffer,
        )?;
        #[cfg(all(target_os = "linux", any(feature = "af-xdp", feature = "dpdk")))]
        if let Some(ingress) = &mut self.ingress {
            ingress.receive(max_datagrams, max_datagram_bytes, received)?;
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
    let truncated = truncated || length > max_datagram_bytes;
    let length = length.min(max_datagram_bytes);
    // Small entries may stay in the log for a long time. Keep them from
    // pinning the receive slab when their slot is at least four times as wide.
    let bytes = if !truncated && length <= capacity / 4 && append_data_frame(&buffer[..length]) {
        let bytes = Frame::copy_from_slice(&buffer[..length]);
        buffer.advance(capacity);
        bytes
    } else {
        let mut bytes = buffer.split_to(capacity).freeze();
        bytes.truncate(length);
        bytes
    };
    ReceivedDatagram {
        source,
        bytes,
        truncated,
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

#[cfg(test)]
mod tests {
    use skiff_core::{Entry, Message};

    use super::*;
    use crate::protocol::{MAX_DATAGRAM_BYTES, encode};

    #[test]
    fn small_appends_do_not_hold_large_receive_slots() {
        let source = "127.0.0.1:9402".parse().unwrap();
        let capacity = MAX_DATAGRAM_BYTES + 1;
        for (command_len, copied) in [(24, true), (1200, false)] {
            let frame = encode(&Message::AppendEntries {
                term: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                entry: Some(Entry {
                    term: 1,
                    index: 1,
                    command: vec![42; command_len].into(),
                }),
            })
            .unwrap();
            let mut slab = BytesMut::zeroed(2 * capacity);
            slab[..frame.len()].copy_from_slice(&frame);
            let slot = slab.as_ptr();
            let received = received_frame(&mut slab, capacity, frame.len(), source, false);
            assert_eq!(received.bytes, frame);
            assert_eq!(received.bytes.as_ptr() != slot, copied);
            assert_eq!(slab.len(), capacity);
        }
    }
}
