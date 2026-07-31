//! Portable low-level runtime adapter for Unix systems.
//!
//! This module mirrors the Linux adapter's API using individual nonblocking
//! socket calls. Prefer the safe transport types at the crate root unless direct
//! file-descriptor batching is required.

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
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::platform::{sockaddr_storage_len, source_v4};

static CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();

/// Returns nanoseconds elapsed on this process-local monotonic clock.
pub fn monotonic_ns() -> io::Result<u64> {
    Ok(
        u64::try_from(CLOCK_ORIGIN.get_or_init(Instant::now).elapsed().as_nanos())
            .unwrap_or(u64::MAX),
    )
}

/// Sleeps until an absolute deadline from [`monotonic_ns`].
pub fn sleep_until(deadline_ns: u64) -> io::Result<()> {
    loop {
        let now = monotonic_ns()?;
        if now >= deadline_ns {
            return Ok(());
        }
        std::thread::sleep(Duration::from_nanos(deadline_ns - now));
    }
}

/// Reports that portable CPU affinity is unsupported.
pub fn set_cpu_affinity(_cpu: usize) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "CPU affinity is not supported by the portable runtime",
    ))
}

/// Reusable storage for sending a bounded batch of datagrams.
pub struct SendBatch {
    batch: usize,
}

impl SendBatch {
    /// Creates storage for at most `batch` datagrams.
    pub fn new(batch: usize) -> Self {
        Self { batch }
    }

    /// Sends an ordered prefix of `buffers` through a connected datagram socket.
    pub fn send(&mut self, fd: RawFd, buffers: &mut [Vec<u8>], count: usize) -> io::Result<usize> {
        if count > self.batch || count > buffers.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "send count exceeds configured batch",
            ));
        }
        let mut sent = 0;
        for buffer in &buffers[..count] {
            loop {
                // SAFETY: the buffer remains valid for the duration of send, which retains no pointer.
                let result = unsafe {
                    libc::send(fd, buffer.as_ptr().cast(), buffer.len(), libc::MSG_DONTWAIT)
                };
                if result >= 0 {
                    let length = usize::try_from(result)
                        .map_err(|_| io::Error::other("invalid send result"))?;
                    if length != buffer.len() {
                        return Err(io::Error::other("partial datagram send"));
                    }
                    sent += 1;
                    break;
                }
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if error.kind() == io::ErrorKind::WouldBlock && sent > 0 {
                    return Ok(sent);
                }
                return Err(error);
            }
        }
        Ok(sent)
    }
}

/// Reusable receive buffers for a bounded batch of datagrams.
pub struct RecvBatch {
    buffers: Vec<Vec<u8>>,
    addresses: Vec<libc::sockaddr_storage>,
    lengths: Vec<usize>,
    truncated: Vec<bool>,
}

impl RecvBatch {
    /// Allocates `batch` buffers of `datagram_bytes` bytes each.
    pub fn new(batch: usize, datagram_bytes: usize) -> Self {
        Self {
            buffers: vec![vec![0; datagram_bytes]; batch],
            addresses: (0..batch)
                .map(|_| {
                    // SAFETY: zero initialization is valid before recvfrom populates the address.
                    unsafe { mem::zeroed() }
                })
                .collect(),
            lengths: vec![0; batch],
            truncated: vec![false; batch],
        }
    }

    /// Receives as many immediately available datagrams as the batch can hold.
    pub fn receive(&mut self, fd: RawFd) -> io::Result<usize> {
        let mut received = 0;
        for index in 0..self.buffers.len() {
            let mut address_length = sockaddr_storage_len();
            loop {
                // SAFETY: buffer and address storage are writable and retained for the call.
                let result = unsafe {
                    libc::recvfrom(
                        fd,
                        self.buffers[index].as_mut_ptr().cast(),
                        self.buffers[index].len(),
                        libc::MSG_DONTWAIT | libc::MSG_TRUNC,
                        ptr::from_mut(&mut self.addresses[index]).cast(),
                        &raw mut address_length,
                    )
                };
                if result >= 0 {
                    let length = usize::try_from(result)
                        .map_err(|_| io::Error::other("invalid recvfrom result"))?;
                    self.lengths[index] = length.min(self.buffers[index].len());
                    self.truncated[index] = length > self.buffers[index].len();
                    received += 1;
                    break;
                }
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if error.kind() == io::ErrorKind::WouldBlock && received > 0 {
                    return Ok(received);
                }
                return Err(error);
            }
        }
        Ok(received)
    }

    /// Returns the retained bytes for one received packet.
    pub fn packet(&self, index: usize) -> &[u8] {
        &self.buffers[index][..self.lengths[index]]
    }

    /// Reports whether one received packet exceeded its buffer.
    pub fn is_truncated(&self, index: usize) -> bool {
        self.truncated[index]
    }

    /// Decodes an IPv4 source address, or returns `None` for another family.
    pub fn source_v4(&self, index: usize) -> Option<SocketAddrV4> {
        source_v4(&self.addresses[index])
    }
}
