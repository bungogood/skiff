use std::collections::VecDeque;
use std::io;
use std::mem::size_of;
use std::net::UdpSocket;
use std::os::fd::AsRawFd;
use std::ptr;

use bytes::BytesMut;
use socket2::{SockAddr, SockAddrStorage};

use super::{RECEIVE_SLOT_BYTES, SOCKET_BATCH, prepare_buffer, received_frame};
use crate::{Datagram, Error, ReceivedDatagram};

pub(super) fn send_batch(socket: &UdpSocket, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
    let mut addresses: [Option<SockAddr>; SOCKET_BATCH] = std::array::from_fn(|_| None);
    for (address, datagram) in addresses.iter_mut().zip(datagrams) {
        *address = Some(datagram.destination.into());
    }
    let mut iovecs = [libc::iovec {
        iov_base: ptr::null_mut(),
        iov_len: 0,
    }; SOCKET_BATCH];
    // SAFETY: Null pointers and zero lengths are valid initial header values.
    let mut messages: [libc::mmsghdr; SOCKET_BATCH] = unsafe { std::mem::zeroed() };
    for (((message, iovec), address), datagram) in messages
        .iter_mut()
        .zip(&mut iovecs)
        .zip(&addresses)
        .zip(datagrams)
    {
        let address = address.as_ref().expect("prepared destination");
        let bytes = datagram.bytes.as_ref();
        *iovec = libc::iovec {
            iov_base: bytes.as_ptr().cast_mut().cast(),
            iov_len: bytes.len(),
        };
        let header = &mut message.msg_hdr;
        header.msg_name = address.as_ptr().cast_mut().cast();
        header.msg_namelen = address.len();
        header.msg_iov = ptr::from_mut(iovec);
        header.msg_iovlen = 1;
    }
    let slots = libc::c_uint::try_from(datagrams.len()).expect("bounded batch");
    let count = syscall_count(|| {
        // SAFETY: Each header refers to a live destination and read-only
        // payload, and the kernel can write each message's result length.
        unsafe {
            libc::sendmmsg(
                socket.as_raw_fd(),
                messages.as_mut_ptr(),
                slots,
                libc::MSG_DONTWAIT,
            )
        }
    })?;
    if messages[..count]
        .iter()
        .zip(datagrams)
        .any(|(message, datagram)| message.msg_len as usize != datagram.bytes.len())
    {
        return Err(io::Error::other("partial UDP datagram send").into());
    }
    Ok(count)
}

pub(super) fn receive_batch(
    socket: &UdpSocket,
    received: &mut VecDeque<ReceivedDatagram>,
    limit: usize,
    buffer: &mut BytesMut,
) -> Result<usize, Error> {
    let mut oversized = 0;
    while received.len() + oversized < limit {
        prepare_buffer(buffer);
        let slots = (limit - received.len() - oversized)
            .min(buffer.len() / RECEIVE_SLOT_BYTES)
            .min(SOCKET_BATCH);
        let mut addresses: [SockAddrStorage; SOCKET_BATCH] =
            std::array::from_fn(|_| SockAddrStorage::zeroed());
        let mut iovecs = [libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        }; SOCKET_BATCH];
        // SAFETY: Null pointers and zero lengths are valid initial header values.
        let mut messages: [libc::mmsghdr; SOCKET_BATCH] = unsafe { std::mem::zeroed() };
        let (receive_slots, _) = buffer.as_chunks_mut::<RECEIVE_SLOT_BYTES>();
        for (((message, iovec), address), slot) in messages
            .iter_mut()
            .zip(&mut iovecs)
            .zip(&mut addresses)
            .zip(&mut receive_slots[..slots])
        {
            *iovec = libc::iovec {
                iov_base: slot.as_mut_ptr().cast(),
                iov_len: slot.len(),
            };
            let header = &mut message.msg_hdr;
            header.msg_namelen = address.size_of();
            header.msg_name = ptr::from_mut(address).cast();
            header.msg_iov = ptr::from_mut(iovec);
            header.msg_iovlen = 1;
        }
        let message_count = libc::c_uint::try_from(slots).expect("bounded batch");
        let count = match syscall_count(|| {
            // SAFETY: The first `slots` headers refer to disjoint writable
            // payload slots and address storage, all live for the syscall.
            unsafe {
                libc::recvmmsg(
                    socket.as_raw_fd(),
                    messages.as_mut_ptr(),
                    message_count,
                    libc::MSG_DONTWAIT,
                    ptr::null_mut(),
                )
            }
        }) {
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error.into()),
        };
        for (mut address, message) in addresses.into_iter().zip(&messages[..count]) {
            let header = &message.msg_hdr;
            // SAFETY: On Linux SockAddrStorage is transparent over sockaddr_storage.
            let family = unsafe { address.view_as::<libc::sockaddr_storage>() }.ss_family;
            let expected_length = match libc::c_int::from(family) {
                libc::AF_INET => size_of::<libc::sockaddr_in>(),
                libc::AF_INET6 => size_of::<libc::sockaddr_in6>(),
                _ => 0,
            };
            if expected_length == 0 || header.msg_namelen as usize != expected_length {
                return Err(io::Error::other("invalid UDP source address").into());
            }
            // SAFETY: The kernel filled this address and its family and
            // length have been checked above.
            let source = unsafe { SockAddr::new(address, header.msg_namelen) }
                .as_socket()
                .expect("IPv4 or IPv6 source address");
            if let Some(frame) = received_frame(
                buffer,
                message.msg_len as usize,
                source,
                header.msg_flags & libc::MSG_TRUNC != 0,
            ) {
                received.push_back(frame);
            } else {
                oversized += 1;
            }
        }
        if count < slots {
            break;
        }
    }
    Ok(oversized)
}

fn syscall_count(mut call: impl FnMut() -> libc::c_int) -> io::Result<usize> {
    loop {
        let count = call();
        if let Ok(count) = usize::try_from(count) {
            return Ok(count);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}
