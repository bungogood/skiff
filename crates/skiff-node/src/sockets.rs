use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::os::fd::AsRawFd;
use std::thread;
use std::time::Duration;

use skiff_transport::protocol::Packet;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use crate::cli::CommonArgs;
use crate::platform::SendBatch;

pub(crate) fn multicast_sender(args: &CommonArgs, bind: SocketAddr) -> io::Result<Socket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.bind(&SockAddr::from(bind))?;
    socket.set_send_buffer_size(args.socket_buffer)?;
    socket.set_multicast_if_v4(&args.interface)?;
    socket.set_multicast_ttl_v4(1)?;
    socket.set_multicast_loop_v4(false)?;
    socket.set_nonblocking(true)?;
    socket.connect(&SockAddr::from(SocketAddrV4::new(args.group, args.port)))?;
    Ok(socket)
}

pub(crate) fn acknowledgement_socket(
    bind: SocketAddr,
    buffer_bytes: usize,
) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_recv_buffer_size(buffer_bytes)?;
    socket.bind(&SockAddr::from(bind))?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

pub(crate) fn multicast_receiver(args: &CommonArgs) -> io::Result<Socket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    socket.set_recv_buffer_size(args.socket_buffer)?;
    socket.set_send_buffer_size(args.socket_buffer)?;
    socket.bind(&SockAddr::from(SocketAddrV4::new(
        Ipv4Addr::UNSPECIFIED,
        args.port,
    )))?;
    socket.join_multicast_v4(&args.group, &args.interface)?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

pub(crate) fn send_all(
    socket: &Socket,
    sender: &mut SendBatch,
    buffers: &mut [Vec<u8>],
) -> io::Result<()> {
    let mut sent = 0;
    while sent < buffers.len() {
        let remaining = buffers.len() - sent;
        match sender.send(socket.as_raw_fd(), &mut buffers[sent..], remaining) {
            Ok(0) => thread::yield_now(),
            Ok(count) => sent += count,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_micros(10));
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub(crate) fn send_ack(
    socket: &Socket,
    target: SocketAddr,
    node_id: u32,
    term: u64,
    durable_index: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let packet = Packet::Acknowledge {
        sender: node_id,
        term,
        durable_index,
    }
    .encode()?;
    send_control_packet(socket, target, &packet)
}

pub(crate) fn send_repair_request(
    socket: &Socket,
    target: SocketAddr,
    node_id: u32,
    term: u64,
    missing_index: u64,
    durable_index: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let packet = Packet::RepairRequest {
        sender: node_id,
        term,
        missing_index,
        durable_index,
    }
    .encode()?;
    send_control_packet(socket, target, &packet)
}

fn send_control_packet(
    socket: &Socket,
    target: SocketAddr,
    packet: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    let target = SockAddr::from(target);
    for _ in 0..1_000 {
        match socket.send_to(packet, &target) {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_micros(10));
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(io::Error::new(io::ErrorKind::TimedOut, "ACK socket remained blocked").into())
}
