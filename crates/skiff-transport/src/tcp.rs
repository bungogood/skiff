mod tls;

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, BufRead, IoSlice, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

use rustls::{ClientConnection, ServerConnection, Stream};
use socket2::{Domain, Protocol, SockRef, Socket, Type};
use tls::Tls;

use crate::{Datagram, DatagramTransport, Error, Frame, ReceivedDatagram, validate_receive_limits};

const HELLO_MAGIC: [u8; 4] = *b"SKTC";
const HELLO_BYTES: usize = 6;
const QUEUE_FRAMES: usize = 1024;
const QUEUE_BYTES: usize = 1024 * 1024;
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
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        let now = Instant::now();
        let mut accepted = 0;
        for datagram in datagrams {
            if datagram.bytes.is_empty() || datagram.bytes.len() > usize::from(u16::MAX) {
                return if accepted == 0 {
                    Err(Error::InvalidInput("invalid TCP frame length"))
                } else {
                    Ok(accepted)
                };
            }
            let Some(peer) = self.peers.get_mut(&datagram.destination) else {
                return if accepted == 0 {
                    Err(Error::InvalidInput("unknown TCP peer"))
                } else {
                    Ok(accepted)
                };
            };
            if now >= peer.retry_at {
                peer.frames.enqueue(datagram.bytes);
            }
            accepted += 1;
        }
        self.pump_sends(now);
        Ok(accepted)
    }

    fn try_receive_into(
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
    fn enqueue(&mut self, frame: &Frame) {
        // Bound each peer independently. On overload, discard the new whole
        // frame rather than stall peers that can still form a quorum.
        if self.queue.len() < QUEUE_FRAMES && self.queued_bytes + frame.len() <= QUEUE_BYTES {
            self.queued_bytes += frame.len();
            self.queue.push_back(frame.clone());
        }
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
    frame: Option<Vec<u8>>,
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
            frame: None,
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
            if !self.read_header(HELLO_BYTES)? {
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
        if self.frame.is_none() {
            if !self.read_header(2)? {
                return Ok(None);
            }
            let length = usize::from(u16::from_be_bytes([self.header[0], self.header[1]]));
            if length == 0 || length > max_bytes {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            self.frame = Some(Vec::with_capacity(length));
            self.offset = 0;
        }
        let length = usize::from(u16::from_be_bytes([self.header[0], self.header[1]]));
        let frame = self.frame.as_mut().expect("read the frame length");
        if let Some(tls) = &mut self.tls {
            let mut encrypted = Stream::new(tls.as_mut(), &mut self.stream);
            while frame.len() < length {
                let available = match encrypted.fill_buf() {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    result => result?,
                };
                if available.is_empty() {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
                }
                let take = available.len().min(length - frame.len());
                frame.extend_from_slice(&available[..take]);
                encrypted.consume(take);
            }
        } else {
            let socket = SockRef::from(&self.stream);
            while frame.len() < length {
                let filled = frame.len();
                let received =
                    read_some(|| socket.recv(&mut frame.spare_capacity_mut()[..length - filled]))?;
                if received == 0 {
                    return Ok(None);
                }
                // SAFETY: recv initialized this many bytes in the supplied spare
                // capacity, bounded by the remaining length of this frame.
                unsafe { frame.set_len(filled + received) };
            }
        }
        Ok(Some(ReceivedDatagram {
            source: self.peer.expect("handshake completed"),
            bytes: self.frame.take().expect("complete frame").into(),
            truncated: false,
        }))
    }

    fn read_header(&mut self, length: usize) -> io::Result<bool> {
        let target = &mut self.header[..length];
        if let Some(tls) = &mut self.tls {
            let mut encrypted = Stream::new(tls.as_mut(), &mut self.stream);
            read_available(&mut encrypted, target, &mut self.offset)
        } else {
            read_available(&mut self.stream, target, &mut self.offset)
        }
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
    stream: &mut impl Read,
    target: &mut [u8],
    offset: &mut usize,
) -> io::Result<bool> {
    while *offset < target.len() {
        let received = read_some(|| stream.read(&mut target[*offset..]))?;
        if received == 0 {
            return Ok(false);
        }
        *offset += received;
    }
    Ok(true)
}

fn read_some(mut read: impl FnMut() -> io::Result<usize>) -> io::Result<usize> {
    loop {
        match read() {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(0),
            result => return result,
        }
    }
}
