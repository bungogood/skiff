use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IoSlice, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

use socket2::{Domain, Protocol, Socket, Type};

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
        })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Enqueues a prefix, applying backpressure instead of discarding
    /// whole frames when the next peer's queue cannot accept more.
    ///
    /// A returned frame count refers to the TCP transport queue. A
    /// connection failure can still discard that queue.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid frame or endpoint at the start
    /// of the batch.
    pub fn try_send_backpressured(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        self.send_frames(datagrams, true)
    }

    fn send_frames(
        &mut self,
        datagrams: &[Datagram<'_>],
        backpressure: bool,
    ) -> Result<usize, Error> {
        let now = Instant::now();
        if backpressure {
            self.pump_sends(now);
        }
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
            if !peer.enqueue(datagram.bytes, now) && backpressure {
                break;
            }
            accepted += 1;
        }
        self.pump_sends(now);
        Ok(accepted)
    }

    fn pump_sends(&mut self, now: Instant) {
        for (&address, peer) in &mut self.peers {
            if peer.pump(self.local, address, &self.hello, now).is_err() {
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
                    self.incoming.push_back(Incoming::new(stream, source, now));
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
        self.send_frames(datagrams, false)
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
        let now = Instant::now();
        self.pump_sends(now);
        self.accept(now)?;
        let mut idle = 0;
        while received.len() < max_datagrams && idle < self.incoming.len() {
            let Some(mut incoming) = self.incoming.pop_front() else {
                break;
            };
            let old_peer = incoming.peer;
            match incoming.receive(&self.peers, max_datagram_bytes) {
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
    queue: VecDeque<Frame>,
    queued_bytes: usize,
    hello_offset: usize,
    frame_offset: usize,
    retry_at: Instant,
    connect_by: Instant,
    connected: bool,
}

impl Outgoing {
    fn new(now: Instant) -> Self {
        Self {
            stream: None,
            queue: VecDeque::new(),
            queued_bytes: 0,
            hello_offset: 0,
            frame_offset: 0,
            retry_at: now,
            connect_by: now,
            connected: false,
        }
    }

    fn enqueue(&mut self, frame: &Frame, now: Instant) -> bool {
        // Bound each peer independently. On overload, discard the new whole
        // frame rather than stall peers that can still form a quorum.
        if now >= self.retry_at
            && self.queue.len() < QUEUE_FRAMES
            && self.queued_bytes + frame.len() <= QUEUE_BYTES
        {
            self.queued_bytes += frame.len();
            self.queue.push_back(frame.clone());
            true
        } else {
            false
        }
    }

    fn pump(
        &mut self,
        local: SocketAddr,
        peer: SocketAddr,
        hello: &[u8],
        now: Instant,
    ) -> io::Result<()> {
        if self.queue.is_empty() {
            return Ok(());
        }
        if self.stream.is_none() {
            self.stream = Some(connect(local, peer)?);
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

fn write_slices(stream: &mut TcpStream, slices: &[IoSlice<'_>]) -> io::Result<usize> {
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
    source: SocketAddr,
    peer: Option<SocketAddr>,
    header: [u8; HELLO_BYTES],
    frame: Vec<u8>,
    offset: usize,
    deadline: Instant,
}

impl Incoming {
    fn new(stream: TcpStream, source: SocketAddr, now: Instant) -> Self {
        Self {
            stream,
            source,
            peer: None,
            header: [0; HELLO_BYTES],
            frame: Vec::new(),
            offset: 0,
            deadline: now + HANDSHAKE_TIMEOUT,
        }
    }

    fn receive(
        &mut self,
        peers: &BTreeMap<SocketAddr, Outgoing>,
        max_bytes: usize,
    ) -> io::Result<Option<ReceivedDatagram>> {
        if self.peer.is_none() {
            if !read_available(&mut self.stream, &mut self.header, &mut self.offset)? {
                return Ok(None);
            }
            let mut peer = self.source;
            peer.set_port(u16::from_be_bytes([self.header[4], self.header[5]]));
            if self.header[..4] != HELLO_MAGIC || !peers.contains_key(&peer) {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            self.peer = Some(peer);
            self.offset = 0;
        }
        if self.frame.is_empty() {
            if !read_available(&mut self.stream, &mut self.header[..2], &mut self.offset)? {
                return Ok(None);
            }
            let length = usize::from(u16::from_be_bytes([self.header[0], self.header[1]]));
            if length == 0 || length > max_bytes {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            self.frame.resize(length, 0);
            self.offset = 0;
        }
        if !read_available(&mut self.stream, &mut self.frame, &mut self.offset)? {
            return Ok(None);
        }
        self.offset = 0;
        Ok(Some(ReceivedDatagram {
            source: self.peer.expect("handshake completed"),
            bytes: std::mem::take(&mut self.frame).into(),
            truncated: false,
        }))
    }
}

fn read_available(
    stream: &mut TcpStream,
    target: &mut [u8],
    offset: &mut usize,
) -> io::Result<bool> {
    while *offset < target.len() {
        match stream.read(&mut target[*offset..]) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(bytes) => *offset += bytes,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}
