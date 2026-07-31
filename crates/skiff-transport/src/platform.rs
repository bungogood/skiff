//! Shared Unix socket representation helpers.
//!
//! Keeping raw address decoding here limits the platform adapters to their
//! respective system-call orchestration.

use std::mem;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::ptr;

pub(crate) fn sockaddr_storage_len() -> libc::socklen_t {
    libc::socklen_t::try_from(mem::size_of::<libc::sockaddr_storage>())
        .expect("sockaddr_storage size fits socklen_t")
}

pub(crate) fn source_v4(storage: &libc::sockaddr_storage) -> Option<SocketAddrV4> {
    if i32::from(storage.ss_family) != libc::AF_INET {
        return None;
    }

    // SAFETY: ss_family identifies this initialized storage as sockaddr_in.
    let address = unsafe { &*ptr::from_ref(storage).cast::<libc::sockaddr_in>() };
    Some(SocketAddrV4::new(
        Ipv4Addr::from(u32::from_be(address.sin_addr.s_addr)),
        u16::from_be(address.sin_port),
    ))
}
