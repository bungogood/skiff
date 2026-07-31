//! Linux low-level runtime adapter.
//!
//! This module isolates Linux-specific clocks, affinity, and `sendmmsg`/
//! `recvmmsg` batching. Prefer the safe transport types at the crate root unless
//! direct file-descriptor batching is required.

#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate
)]

use std::io;
use std::mem;
use std::net::SocketAddrV4;
use std::os::fd::RawFd;
use std::ptr;

use crate::platform::{sockaddr_storage_len, source_v4};

/// Reads the Linux monotonic clock in nanoseconds.
pub fn monotonic_ns() -> io::Result<u64> {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: value is writable storage for clock_gettime.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut value) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let seconds = u64::try_from(value.tv_sec)
        .map_err(|_| io::Error::other("monotonic clock returned negative seconds"))?;
    let nanoseconds = u64::try_from(value.tv_nsec)
        .map_err(|_| io::Error::other("monotonic clock returned negative nanoseconds"))?;
    Ok(seconds * 1_000_000_000 + nanoseconds)
}

/// Sleeps until an absolute Linux monotonic-clock deadline.
pub fn sleep_until(deadline_ns: u64) -> io::Result<()> {
    let value = libc::timespec {
        tv_sec: libc::time_t::try_from(deadline_ns / 1_000_000_000)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "deadline is too large"))?,
        tv_nsec: libc::c_long::try_from(deadline_ns % 1_000_000_000)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "deadline is too large"))?,
    };
    loop {
        // SAFETY: value is initialized and the absolute monotonic deadline remains valid.
        let result = unsafe {
            libc::clock_nanosleep(
                libc::CLOCK_MONOTONIC,
                libc::TIMER_ABSTIME,
                &raw const value,
                ptr::null_mut(),
            )
        };
        if result == 0 {
            return Ok(());
        }
        if result != libc::EINTR {
            return Err(io::Error::from_raw_os_error(result));
        }
    }
}

/// Pins the current thread to one logical CPU.
pub fn set_cpu_affinity(cpu: usize) -> io::Result<()> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CPU exceeds CPU_SETSIZE",
        ));
    }
    // SAFETY: set is initialized and passed with its exact size.
    unsafe {
        let mut set: libc::cpu_set_t = mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        if libc::sched_setaffinity(0, mem::size_of_val(&set), &raw const set) != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Reusable metadata for Linux `sendmmsg` batches.
pub struct SendBatch {
    iovecs: Vec<libc::iovec>,
    messages: Vec<libc::mmsghdr>,
}

impl SendBatch {
    /// Creates metadata for at most `batch` datagrams.
    pub fn new(batch: usize) -> Self {
        let mut iovecs = vec![
            libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            };
            batch
        ];
        let messages = iovecs
            .iter_mut()
            .map(|iov| libc::mmsghdr {
                msg_hdr: libc::msghdr {
                    msg_name: ptr::null_mut(),
                    msg_namelen: 0,
                    msg_iov: iov,
                    msg_iovlen: 1,
                    msg_control: ptr::null_mut(),
                    msg_controllen: 0,
                    msg_flags: 0,
                },
                msg_len: 0,
            })
            .collect();
        Self { iovecs, messages }
    }

    /// Sends `count` buffers through a connected datagram socket.
    pub fn send(&mut self, fd: RawFd, buffers: &mut [Vec<u8>], count: usize) -> io::Result<usize> {
        for (iov, buffer) in self.iovecs.iter_mut().zip(buffers) {
            iov.iov_base = buffer.as_mut_ptr().cast();
            iov.iov_len = buffer.len();
        }
        let count = libc::c_uint::try_from(count)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "send batch is too large"))?;
        loop {
            // SAFETY: messages reference caller buffers for this call and sendmmsg retains none.
            let result = unsafe {
                libc::sendmmsg(fd, self.messages.as_mut_ptr(), count, libc::MSG_DONTWAIT)
            };
            if result >= 0 {
                return Ok(usize::try_from(result).expect("nonnegative sendmmsg result"));
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
}

/// Reusable buffers and metadata for Linux `recvmmsg` batches.
pub struct RecvBatch {
    buffers: Vec<Vec<u8>>,
    addresses: Vec<libc::sockaddr_storage>,
    _iovecs: Vec<libc::iovec>,
    messages: Vec<libc::mmsghdr>,
}

impl RecvBatch {
    /// Allocates `batch` buffers of `datagram_bytes` bytes each.
    pub fn new(batch: usize, datagram_bytes: usize) -> Self {
        let mut buffers = vec![vec![0_u8; datagram_bytes]; batch];
        let mut iovecs: Vec<_> = buffers
            .iter_mut()
            .map(|buffer| libc::iovec {
                iov_base: buffer.as_mut_ptr().cast(),
                iov_len: buffer.len(),
            })
            .collect();
        let mut addresses: Vec<libc::sockaddr_storage> = (0..batch)
            .map(|_| {
                // SAFETY: an all-zero sockaddr_storage is valid initialization before recvmsg.
                unsafe { mem::zeroed() }
            })
            .collect();
        let messages = iovecs
            .iter_mut()
            .zip(&mut addresses)
            .map(|(iov, address)| libc::mmsghdr {
                msg_hdr: libc::msghdr {
                    msg_name: ptr::from_mut(address).cast(),
                    msg_namelen: sockaddr_storage_len(),
                    msg_iov: iov,
                    msg_iovlen: 1,
                    msg_control: ptr::null_mut(),
                    msg_controllen: 0,
                    msg_flags: 0,
                },
                msg_len: 0,
            })
            .collect();
        Self {
            buffers,
            addresses,
            _iovecs: iovecs,
            messages,
        }
    }

    /// Receives as many immediately available datagrams as the batch can hold.
    pub fn receive(&mut self, fd: RawFd) -> io::Result<usize> {
        for message in &mut self.messages {
            message.msg_len = 0;
            message.msg_hdr.msg_flags = 0;
            message.msg_hdr.msg_namelen = sockaddr_storage_len();
        }
        let count = libc::c_uint::try_from(self.messages.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "receive batch is too large")
        })?;
        loop {
            // SAFETY: every message references a buffer retained by self for the call.
            let result = unsafe {
                libc::recvmmsg(
                    fd,
                    self.messages.as_mut_ptr(),
                    count,
                    libc::MSG_DONTWAIT | libc::MSG_TRUNC,
                    ptr::null_mut(),
                )
            };
            if result >= 0 {
                return Ok(usize::try_from(result).expect("nonnegative recvmmsg result"));
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    /// Returns the retained bytes for one received packet.
    pub fn packet(&self, index: usize) -> &[u8] {
        let length = self.messages[index].msg_len as usize;
        &self.buffers[index][..length.min(self.buffers[index].len())]
    }

    /// Reports whether one received packet exceeded its buffer.
    pub fn is_truncated(&self, index: usize) -> bool {
        self.messages[index].msg_hdr.msg_flags & libc::MSG_TRUNC != 0
    }

    /// Decodes an IPv4 source address, or returns `None` for another family.
    pub fn source_v4(&self, index: usize) -> Option<SocketAddrV4> {
        source_v4(&self.addresses[index])
    }
}
