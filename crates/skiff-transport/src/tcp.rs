mod tls;

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IoSlice, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rustls::{ClientConnection, ServerConnection, Stream};
use socket2::{Domain, Protocol, Socket, Type};
use tls::Tls;

use crate::{
    Datagram, DatagramTransport, Error, Frame, ReceivedDatagram, SendProgress,
    validate_receive_limits,
};

const HELLO_MAGIC: [u8; 4] = *b"SKTC";
const HELLO_BYTES: usize = 6;
const QUEUE_FRAMES: usize = 1024;
const QUEUE_BYTES: usize = 1024 * 1024;
const RECEIVE_BUFFER_BYTES: usize = 8 * 1024;
const IO_BUDGET: usize = 64;
const RETRY_DELAY: Duration = Duration::from_millis(25);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(1);

/// Nonblocking, length-prefixed TCP transport with one outgoing stream per peer.
pub struct TcpTransport {
    listener: TcpListener,
    local: SocketAddr,
    hello: [u8; HELLO_BYTES],
    peers: BTreeMap<SocketAddr, Outgoing>,
    incoming: VecDeque<Incoming>,
    tls: Option<Tls>,
}

impl TcpTransport {
    /// Starts a TCP listener with a fixed set of peer listening addresses.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid peer endpoint or failure to bind.
    pub fn bind(
        bind: SocketAddr,
        peers: impl IntoIterator<Item = SocketAddr>,
    ) -> Result<Self, Error> {
        Self::bind_inner(bind, peers, None)
    }

    /// Starts a TLS 1.3 listener requiring mutual authentication and a unique
    /// pinned leaf certificate per peer endpoint. The local leaf must support
    /// client and server authentication and contain the listening IP as an IP SAN.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid PEM credentials, invalid endpoints, or bind failure.
    pub fn bind_tls<P: AsRef<Path>>(
        bind: SocketAddr,
        ca: &Path,
        certificate: &Path,
        private_key: &Path,
        peers: impl IntoIterator<Item = (SocketAddr, P)>,
    ) -> Result<Self, Error> {
        let tls = Tls::load(ca, certificate, private_key, peers)?;
        let endpoints: Vec<_> = tls.endpoints().collect();
        Self::bind_inner(bind, endpoints, Some(tls))
    }

    fn bind_inner(
        bind: SocketAddr,
        peers: impl IntoIterator<Item = SocketAddr>,
        tls: Option<Tls>,
    ) -> Result<Self, Error> {
        let listener = TcpListener::bind(bind)?;
        listener.set_nonblocking(true)?;
        let local = listener.local_addr()?;
        let now = Instant::now();
        let mut outgoing = BTreeMap::new();
        for peer in peers {
            if peer.port() == 0
                || peer == local
                || peer.is_ipv4() != local.is_ipv4()
                || outgoing.insert(peer, Outgoing::new(now)).is_some()
            {
                return Err(Error::InvalidInput("invalid or duplicate TCP peer"));
            }
        }
        let mut hello = [0; HELLO_BYTES];
        hello[..4].copy_from_slice(&HELLO_MAGIC);
        hello[4..].copy_from_slice(&local.port().to_be_bytes());
        Ok(Self {
            listener,
            local,
            hello,
            peers: outgoing,
            incoming: VecDeque::new(),
            tls,
        })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    fn pump_sends(&mut self, now: Instant) {
        for (&address, peer) in &mut self.peers {
            if peer
                .pump(self.local, address, &self.hello, now, self.tls.as_ref())
                .is_err()
            {
                // As with lost UDP, Raft retries messages after peer failure.
                // Never resend a partial TCP frame on the old connection.
                *peer = Outgoing::new(now + RETRY_DELAY);
            }
        }
    }

    fn accept(&mut self, now: Instant) -> io::Result<()> {
        self.incoming
            .retain(|stream| stream.peer.is_some() || now < stream.deadline);
        for _ in 0..IO_BUDGET {
            match self.listener.accept() {
                Ok((stream, source)) => {
                    if self.incoming.len() >= self.peers.len().saturating_mul(2)
                        || !self.peers.keys().any(|peer| peer.ip() == source.ip())
                    {
                        continue;
                    }
                    stream.set_nonblocking(true)?;
                    let tls = self
                        .tls
                        .as_ref()
                        .map(Tls::server)
                        .transpose()?
                        .map(Box::new);
                    self.incoming
                        .push_back(Incoming::new(stream, source, now, tls));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl DatagramTransport for TcpTransport {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<SendProgress, Error> {
        let now = Instant::now();
        let mut queued = None;
        let mut count = 0;
        for datagram in datagrams {
            if datagram.bytes.is_empty() || datagram.bytes.len() > usize::from(u16::MAX) {
                if count == 0 {
                    return Err(Error::InvalidInput("invalid TCP frame length"));
                }
                break;
            }
            let Some(peer) = self.peers.get_mut(&datagram.destination) else {
                if count == 0 {
                    return Err(Error::InvalidInput("unknown TCP peer"));
                }
                break;
            };
            let can_queue = now >= peer.retry_at && peer.frames.has_room(datagram.bytes.len());
            if queued.is_some_and(|prior| prior != can_queue) {
                break;
            }
            if can_queue {
                peer.frames.enqueue(datagram.bytes);
            }
            queued = Some(can_queue);
            count += 1;
        }
        self.pump_sends(now);
        Ok(if queued == Some(false) {
            SendProgress::Dropped(count)
        } else {
            SendProgress::Queued(count)
        })
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<(), Error> {
        received.clear();
        validate_receive_limits(max_datagrams, max_datagram_bytes)?;
        let now = Instant::now();
        self.pump_sends(now);
        self.accept(now)?;
        let mut idle = 0;
        while received.len() < max_datagrams && idle < self.incoming.len() {
            let Some(mut incoming) = self.incoming.pop_front() else {
                break;
            };
            let old_peer = incoming.peer;
            match incoming.receive(&self.peers, max_datagram_bytes, self.tls.as_ref()) {
                Ok(frame) => {
                    if old_peer.is_none()
                        && let Some(peer) = incoming.peer
                    {
                        self.incoming.retain(|stream| stream.peer != Some(peer));
                    }
                    if let Some(frame) = frame {
                        received.push_back(frame);
                        idle = 0;
                    } else {
                        idle += 1;
                    }
                    self.incoming.push_back(incoming);
                }
                Err(_) => idle = 0,
            }
        }
        if received.is_empty() {
            Err(Error::WouldBlock)
        } else {
            Ok(())
        }
    }
}

struct Outgoing {
    stream: Option<TcpStream>,
    tls: Option<Box<ClientConnection>>,
    frames: SendQueue,
    retry_at: Instant,
    connect_by: Instant,
    connected: bool,
}

impl Outgoing {
    fn new(now: Instant) -> Self {
        Self {
            stream: None,
            tls: None,
            frames: SendQueue::default(),
            retry_at: now,
            connect_by: now,
            connected: false,
        }
    }

    fn pump(
        &mut self,
        local: SocketAddr,
        peer: SocketAddr,
        hello: &[u8],
        now: Instant,
        security: Option<&Tls>,
    ) -> io::Result<()> {
        if self.frames.queue.is_empty() && !self.tls.as_ref().is_some_and(|tls| tls.wants_write()) {
            return Ok(());
        }
        if self.stream.is_none() {
            self.stream = Some(connect(local, peer)?);
            self.tls = security
                .map(|tls| tls.client(peer))
                .transpose()?
                .map(Box::new);
            self.connect_by = now + HANDSHAKE_TIMEOUT;
        }
        let stream = self.stream.as_mut().expect("outgoing stream was created");
        if !self.connected {
            if let Some(error) = stream.take_error()? {
                return Err(error);
            }
            if stream.peer_addr().is_err() {
                return if now < self.connect_by {
                    Ok(())
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "TCP connect timed out",
                    ))
                };
            }
            self.connected = true;
        }
        if let Some(tls) = &mut self.tls {
            if self.frames.hello_offset == 0 {
                if !drive_handshake(tls, stream, self.connect_by, now)? {
                    return Ok(());
                }
                if let Some(security) = security {
                    security.authenticate(peer, tls.peer_certificates())?;
                }
            }
            let mut encrypted = Stream::new(tls.as_mut(), stream);
            self.frames.write(&mut encrypted, hello)?;
            ignore_pending(encrypted.flush())?;
        } else {
            self.frames.write(stream, hello)?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct SendQueue {
    queue: VecDeque<Frame>,
    queued_bytes: usize,
    hello_offset: usize,
    frame_offset: usize,
}

impl SendQueue {
    fn has_room(&self, bytes: usize) -> bool {
        // Bound each peer independently. On overload, discard the new whole
        // frame rather than stall peers that can still form a quorum.
        self.queue.len() < QUEUE_FRAMES && self.queued_bytes + bytes <= QUEUE_BYTES
    }

    fn enqueue(&mut self, frame: &Frame) {
        self.queued_bytes += frame.len();
        self.queue.push_back(frame.clone());
    }

    fn write(&mut self, stream: &mut impl Write, hello: &[u8]) -> io::Result<()> {
        for _ in 0..IO_BUDGET {
            let Some(frame) = self.queue.front() else {
                break;
            };
            if self.hello_offset < hello.len() {
                let written = write_slices(stream, &[IoSlice::new(&hello[self.hello_offset..])])?;
                if written == 0 {
                    break;
                }
                self.hello_offset += written;
                continue;
            }
            let length = u16::try_from(frame.len())
                .map_err(io::Error::other)?
                .to_be_bytes();
            let prefix = &length[self.frame_offset.min(length.len())..];
            let payload = &frame.as_ref()[self.frame_offset.saturating_sub(length.len())..];
            let written = write_slices(stream, &[IoSlice::new(prefix), IoSlice::new(payload)])?;
            if written == 0 {
                break;
            }
            self.frame_offset += written;
            if self.frame_offset == length.len() + frame.len() {
                self.frame_offset = 0;
                self.queued_bytes -= frame.len();
                self.queue.pop_front();
            }
        }
        Ok(())
    }
}

fn connect(mut local: SocketAddr, peer: SocketAddr) -> io::Result<TcpStream> {
    let socket = Socket::new(Domain::for_address(peer), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_nonblocking(true)?;
    socket.set_tcp_nodelay(true)?;
    if !local.ip().is_unspecified() {
        local.set_port(0);
        socket.bind(&local.into())?;
    }
    match socket.connect(&peer.into()) {
        Ok(()) => {}
        Err(error)
            if error.raw_os_error() == Some(libc::EINPROGRESS)
                || error.kind() == io::ErrorKind::WouldBlock => {}
        Err(error) => return Err(error),
    }
    Ok(socket.into())
}

fn write_slices(stream: &mut impl Write, slices: &[IoSlice<'_>]) -> io::Result<usize> {
    match stream.write_vectored(slices) {
        Ok(0) => Err(io::Error::from(io::ErrorKind::WriteZero)),
        Err(error)
            if error.kind() == io::ErrorKind::WouldBlock
                || error.kind() == io::ErrorKind::Interrupted =>
        {
            Ok(0)
        }
        result => result,
    }
}

struct Incoming {
    stream: TcpStream,
    tls: Option<Box<ServerConnection>>,
    source: SocketAddr,
    peer: Option<SocketAddr>,
    header: [u8; HELLO_BYTES],
    buffer: BytesMut,
    frame_len: usize,
    offset: usize,
    deadline: Instant,
}

impl Incoming {
    fn new(
        stream: TcpStream,
        source: SocketAddr,
        now: Instant,
        tls: Option<Box<ServerConnection>>,
    ) -> Self {
        Self {
            stream,
            tls,
            source,
            peer: None,
            header: [0; HELLO_BYTES],
            buffer: BytesMut::new(),
            frame_len: 0,
            offset: 0,
            deadline: now + HANDSHAKE_TIMEOUT,
        }
    }

    fn receive(
        &mut self,
        peers: &BTreeMap<SocketAddr, Outgoing>,
        max_bytes: usize,
        security: Option<&Tls>,
    ) -> io::Result<Option<ReceivedDatagram>> {
        if self.peer.is_none() {
            if !read_available(
                &mut self.stream,
                self.tls.as_deref_mut(),
                &mut self.header,
                &mut self.offset,
            )? {
                return Ok(None);
            }
            let mut peer = self.source;
            peer.set_port(u16::from_be_bytes([self.header[4], self.header[5]]));
            if self.header[..4] != HELLO_MAGIC || !peers.contains_key(&peer) {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            if let Some(security) = security {
                security.authenticate(
                    peer,
                    self.tls.as_ref().and_then(|tls| tls.peer_certificates()),
                )?;
            }
            self.peer = Some(peer);
            self.offset = 0;
        }
        if self.frame_len == 0 {
            if !read_available(
                &mut self.stream,
                self.tls.as_deref_mut(),
                &mut self.header[..2],
                &mut self.offset,
            )? {
                return Ok(None);
            }
            let length = usize::from(u16::from_be_bytes([self.header[0], self.header[1]]));
            if length == 0 || length > max_bytes {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            // Only the unused tail stays writable. Reclaim the allocation if
            // prior frames have been dropped; otherwise they retain their bytes.
            if self.buffer.len() < length {
                self.buffer.clear();
                self.buffer.resize(length.max(RECEIVE_BUFFER_BYTES), 0);
            }
            self.frame_len = length;
            self.offset = 0;
        }
        if !read_available(
            &mut self.stream,
            self.tls.as_deref_mut(),
            &mut self.buffer[..self.frame_len],
            &mut self.offset,
        )? {
            return Ok(None);
        }
        self.offset = 0;
        let mut bytes = self
            .buffer
            .split_to(std::mem::take(&mut self.frame_len))
            .freeze();
        let truncated = bytes.len() > max_bytes;
        bytes.truncate(max_bytes);
        Ok(Some(ReceivedDatagram {
            source: self.peer.expect("handshake completed"),
            bytes,
            truncated,
        }))
    }
}

fn drive_handshake(
    tls: &mut ClientConnection,
    socket: &mut TcpStream,
    deadline: Instant,
    now: Instant,
) -> io::Result<bool> {
    if tls.is_handshaking() {
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "TCP TLS handshake timed out",
            ));
        }
        ignore_pending(tls.complete_io(socket).map(|_| ()))?;
    }
    Ok(!tls.is_handshaking())
}

fn ignore_pending(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(()),
        result => result,
    }
}

fn read_available(
    stream: &mut TcpStream,
    tls: Option<&mut ServerConnection>,
    target: &mut [u8],
    offset: &mut usize,
) -> io::Result<bool> {
    let mut encrypted;
    let reader: &mut dyn Read = if let Some(tls) = tls {
        encrypted = Stream::new(tls, stream);
        &mut encrypted
    } else {
        stream
    };
    while *offset < target.len() {
        match reader.read(&mut target[*offset..]) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(received) => *offset += received,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_peer_queue_returns_a_drop_prefix_before_the_healthy_peer() {
        let full_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let healthy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let full = full_listener.local_addr().unwrap();
        let healthy = healthy_listener.local_addr().unwrap();
        let mut transport =
            TcpTransport::bind("127.0.0.1:0".parse().unwrap(), [full, healthy]).unwrap();
        let frame = Frame::from_static(b"payload");
        let queue = &mut transport.peers.get_mut(&full).unwrap().frames;
        for _ in 0..QUEUE_FRAMES {
            queue.enqueue(&frame);
        }
        let batch = [
            Datagram {
                destination: full,
                bytes: &frame,
            },
            Datagram {
                destination: healthy,
                bytes: &frame,
            },
        ];
        assert_eq!(
            transport.try_send(&batch).unwrap(),
            SendProgress::Dropped(1)
        );
        assert_eq!(
            transport.try_send(&batch[1..]).unwrap(),
            SendProgress::Queued(1)
        );
    }

    #[test]
    fn a_partially_read_frame_respects_the_current_receive_limit() {
        let source: SocketAddr = "127.0.0.1:19302".parse().unwrap();
        let mut transport = TcpTransport::bind("127.0.0.1:0".parse().unwrap(), [source]).unwrap();
        let mut stream = TcpStream::connect(transport.local_addr()).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.write_all(b"SKTC").unwrap();
        stream.write_all(&source.port().to_be_bytes()).unwrap();
        stream.write_all(b"\0\x10ab").unwrap();
        let mut batch = VecDeque::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !transport
            .incoming
            .front()
            .is_some_and(|incoming| incoming.offset == 2 && incoming.frame_len == 16)
        {
            assert!(matches!(
                transport.try_receive(1, 16, &mut batch),
                Err(Error::WouldBlock)
            ));
            assert!(Instant::now() < deadline, "partial frame was not read");
            std::thread::yield_now();
        }
        stream.write_all(b"cdefghijklmnop").unwrap();
        loop {
            match transport.try_receive(1, 5, &mut batch) {
                Ok(()) => break,
                Err(Error::WouldBlock) if Instant::now() < deadline => std::thread::yield_now(),
                result => panic!("unexpected TCP receive result: {result:?}"),
            }
        }
        assert_eq!(batch[0].bytes.as_ref(), b"abcde");
        assert!(batch[0].truncated);
    }
}
