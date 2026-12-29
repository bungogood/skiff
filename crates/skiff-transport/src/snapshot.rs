//! Dedicated plaintext TCP snapshot transfers for trusted private networks.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut};
use crc32c::{crc32c, crc32c_append};
use skiff_core::{LogPosition, NodeId, Term};

const REQUEST_MAGIC: &[u8; 4] = b"SKQ\x01";
const RESPONSE_MAGIC: &[u8; 4] = b"SKS\x01";
const REQUEST_BYTES: usize = 32;
const RESPONSE_BYTES: usize = REQUEST_BYTES + size_of::<u64>();
const COPY_BYTES: usize = 16 * 1024;

/// Resource limits for a single snapshot connection.
#[derive(Clone, Copy, Debug)]
pub struct SnapshotLimits {
    /// Largest allowed snapshot body, in bytes.
    pub max_bytes: u64,
    /// Maximum time spent waiting for an individual network operation.
    pub io_timeout: Duration,
    /// Total network transfer budget, including connection or time since acceptance.
    pub overall_timeout: Duration,
}

impl SnapshotLimits {
    fn deadline(self) -> io::Result<Instant> {
        if self.max_bytes == 0 || self.io_timeout.is_zero() || self.overall_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot limits must be positive",
            ));
        }
        Instant::now()
            .checked_add(self.overall_timeout)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "snapshot timeout is too large")
            })
    }
}

/// Identifies an offer received over the directed control path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotRequest {
    /// Claimed voter identity; the serving node must verify it against local configuration.
    pub requester: NodeId,
    /// Leader term from the offer.
    pub term: Term,
    /// Last included log position from the offer.
    pub position: LogPosition,
}

impl SnapshotRequest {
    fn encode(self, mut fields: &mut [u8]) {
        fields.put_u32(self.requester);
        fields.put_u64(self.term);
        fields.put_u64(self.position.index);
        fields.put_u64(self.position.term);
    }

    fn decode(mut fields: &[u8]) -> Self {
        Self {
            requester: fields.get_u32(),
            term: fields.get_u64(),
            position: LogPosition {
                index: fields.get_u64(),
                term: fields.get_u64(),
            },
        }
    }
}

/// Nonblocking acceptor for the separate plaintext snapshot port.
#[derive(Debug)]
pub struct SnapshotListener(TcpListener);

impl SnapshotListener {
    /// Binds a plaintext listener for use on a trusted private network.
    ///
    /// # Errors
    ///
    /// Returns an error if the address cannot be bound or the listener cannot be configured.
    pub fn bind(address: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        Ok(Self(listener))
    }

    /// Returns the listener's bound address.
    ///
    /// # Errors
    ///
    /// Returns an error if the OS fails to report the address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    /// Accepts one connection, without reading or waiting for a request.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid limits or a failed accept.
    pub fn try_accept(&self, limits: SnapshotLimits) -> io::Result<Option<PendingSnapshot>> {
        let deadline = limits.deadline()?;
        match self.0.accept() {
            Ok((stream, peer)) => Ok(Some(PendingSnapshot {
                connection: Connection {
                    stream,
                    limits,
                    deadline,
                },
                peer,
            })),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// An accepted snapshot connection awaiting a request header.
#[derive(Debug)]
pub struct PendingSnapshot {
    connection: Connection,
    peer: SocketAddr,
}

impl PendingSnapshot {
    /// Reads one request on a blocking worker.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid header, timeout, or connection failure.
    pub fn read_request(mut self) -> io::Result<IncomingSnapshot> {
        self.connection.stream.set_nonblocking(false)?;
        let mut header = [0; REQUEST_BYTES];
        self.connection.read_exact(&mut header)?;
        let (magic, fields) = header.split_at(REQUEST_MAGIC.len());
        if magic != REQUEST_MAGIC {
            return Err(invalid_data("invalid snapshot request header"));
        }
        Ok(IncomingSnapshot {
            connection: self.connection,
            peer: self.peer,
            request: SnapshotRequest::decode(fields),
        })
    }
}

/// A decoded request. The caller must check the peer and request against node state before sending.
#[derive(Debug)]
pub struct IncomingSnapshot {
    connection: Connection,
    peer: SocketAddr,
    request: SnapshotRequest,
}

impl IncomingSnapshot {
    /// Returns the remote TCP address. Its port is the client's source port.
    #[must_use]
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    /// Returns the request fields claimed by the peer.
    #[must_use]
    pub fn request(&self) -> SnapshotRequest {
        self.request
    }

    /// Streams an authorized snapshot on a blocking worker.
    ///
    /// The source must produce exactly `length` bytes and then EOF. Use a local
    /// source; network deadlines cannot interrupt an arbitrary `Read` implementation.
    ///
    /// # Errors
    ///
    /// Returns an error for an oversized snapshot, a length mismatch, or failed I/O.
    pub fn send(mut self, length: u64, mut source: impl Read) -> io::Result<()> {
        if length > self.connection.limits.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot exceeds byte limit",
            ));
        }
        let mut header = [0; RESPONSE_BYTES];
        let (magic, fields) = header.split_at_mut(RESPONSE_MAGIC.len());
        magic.copy_from_slice(RESPONSE_MAGIC);
        let (request, mut length_field) = fields.split_at_mut(REQUEST_BYTES - REQUEST_MAGIC.len());
        self.request.encode(request);
        length_field.put_u64(length);
        self.connection.write_all(&header)?;

        let mut checksum = crc32c(&header);
        let mut remaining = length;
        let mut buffer = [0; COPY_BYTES];
        while remaining > 0 {
            self.connection.timeout()?;
            let limit = bounded_len(remaining, buffer.len());
            match source.read(&mut buffer[..limit]) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(count) => {
                    let chunk = &buffer[..count];
                    checksum = crc32c_append(checksum, chunk);
                    self.connection.write_all(chunk)?;
                    remaining -= count as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        loop {
            self.connection.timeout()?;
            match source.read(&mut buffer[..1]) {
                Ok(0) => break,
                Ok(_) => return Err(invalid_data("snapshot source exceeds advertised length")),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        self.connection.write_all(&checksum.to_be_bytes())?;
        self.connection.stream.shutdown(Shutdown::Write)
    }
}

/// Opens a snapshot download to a configured leader endpoint on a blocking worker.
///
/// The response must match the request and advertise a length within `limits`.
///
/// # Errors
///
/// Returns an error for an invalid response, timeout, or connection failure.
pub fn request_snapshot(
    address: SocketAddr,
    request: SnapshotRequest,
    limits: SnapshotLimits,
) -> io::Result<SnapshotReader> {
    let deadline = limits.deadline()?;
    let stream =
        TcpStream::connect_timeout(&address, limits.io_timeout.min(limits.overall_timeout))?;
    let mut connection = Connection {
        stream,
        limits,
        deadline,
    };

    let mut header = [0; REQUEST_BYTES];
    let (magic, fields) = header.split_at_mut(REQUEST_MAGIC.len());
    magic.copy_from_slice(REQUEST_MAGIC);
    request.encode(fields);
    connection.write_all(&header)?;

    let mut response = [0; RESPONSE_BYTES];
    connection.read_exact(&mut response)?;
    let (magic, fields) = response.split_at(RESPONSE_MAGIC.len());
    let (request_fields, mut length_field) = fields.split_at(REQUEST_BYTES - REQUEST_MAGIC.len());
    if magic != RESPONSE_MAGIC || SnapshotRequest::decode(request_fields) != request {
        return Err(invalid_data("snapshot response does not match the request"));
    }
    let length = length_field.get_u64();
    if length > limits.max_bytes {
        return Err(invalid_data("snapshot exceeds byte limit"));
    }

    Ok(SnapshotReader {
        connection,
        length,
        remaining: length,
        checksum: Some(crc32c(&response)),
        verified: false,
    })
}

/// A reader limited to the advertised snapshot body. Stage bytes until `finish` succeeds.
#[derive(Debug)]
pub struct SnapshotReader {
    connection: Connection,
    length: u64,
    remaining: u64,
    checksum: Option<u32>,
    verified: bool,
}

impl SnapshotReader {
    /// Returns the total advertised body length, bounded by the configured byte limit.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.length
    }

    /// Returns whether the body is zero bytes long.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// Verifies the CRC32C trailer and exact end of the transfer after reading the body.
    ///
    /// # Errors
    ///
    /// Returns an error for an incomplete body, bad trailer, extra bytes, or failed I/O.
    pub fn finish(mut self) -> io::Result<()> {
        if self.remaining != 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "snapshot body not consumed",
            ));
        }
        self.verify_end()
    }

    fn verify_end(&mut self) -> io::Result<()> {
        if self.verified {
            return Ok(());
        }
        let checksum = self
            .checksum
            .take()
            .ok_or_else(|| invalid_data("invalid snapshot trailer"))?;
        let mut trailer = [0; size_of::<u32>()];
        self.connection.read_exact(&mut trailer)?;
        if u32::from_be_bytes(trailer) != checksum {
            return Err(invalid_data("snapshot checksum mismatch"));
        }
        self.connection.expect_eof()?;
        self.verified = true;
        Ok(())
    }
}

impl Read for SnapshotReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            self.verify_end()?;
            return Ok(0);
        }
        let limit = bounded_len(self.remaining, buffer.len());
        let count = self.connection.read(&mut buffer[..limit])?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.remaining -= count as u64;
        self.checksum = self
            .checksum
            .map(|checksum| crc32c_append(checksum, &buffer[..count]));
        Ok(count)
    }
}

#[derive(Debug)]
struct Connection {
    stream: TcpStream,
    limits: SnapshotLimits,
    deadline: Instant,
}

impl Connection {
    fn timeout(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(self.limits.io_timeout.min(remaining))
    }

    fn expect_eof(&mut self) -> io::Result<()> {
        let mut extra = [0; 1];
        loop {
            match self.read(&mut extra) {
                Ok(0) => return Ok(()),
                Ok(_) => return Err(invalid_data("unexpected bytes after snapshot frame")),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
}

impl Read for Connection {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.timeout()?))?;
        self.stream.read(buffer).map_err(network_error)
    }
}

impl Write for Connection {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.timeout()?))?;
        self.stream.write(buffer).map_err(network_error)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn bounded_len(remaining: u64, capacity: usize) -> usize {
    capacity.min(usize::try_from(remaining).unwrap_or(usize::MAX))
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn network_error(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock {
        io::Error::new(io::ErrorKind::TimedOut, error)
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use std::thread;

    const REQUEST: SnapshotRequest = SnapshotRequest {
        requester: 7,
        term: 12,
        position: LogPosition {
            index: 50,
            term: 10,
        },
    };
    const LIMITS: SnapshotLimits = SnapshotLimits {
        max_bytes: 100_000,
        io_timeout: Duration::from_secs(1),
        overall_timeout: Duration::from_secs(3),
    };

    fn accept(listener: &SnapshotListener, limits: SnapshotLimits) -> PendingSnapshot {
        let deadline = Instant::now() + limits.overall_timeout;
        loop {
            if let Some(pending) = listener.try_accept(limits).unwrap() {
                return pending;
            }
            assert!(Instant::now() < deadline, "connection was not accepted");
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn transfers_a_snapshot_larger_than_the_copy_buffer() {
        let listener = SnapshotListener::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        assert!(listener.try_accept(LIMITS).unwrap().is_none());
        let address = listener.local_addr().unwrap();
        let data = vec![42; COPY_BYTES * 2 + 1];
        thread::scope(|scope| {
            let serve = scope.spawn(|| {
                let incoming = accept(&listener, LIMITS).read_request().unwrap();
                assert_eq!(incoming.request(), REQUEST);
                assert_eq!(incoming.peer_addr().ip(), address.ip());
                incoming.send(data.len() as u64, data.as_slice()).unwrap();
            });
            let mut reader = request_snapshot(address, REQUEST, LIMITS).unwrap();
            assert_eq!(reader.len(), data.len() as u64);
            let mut received = vec![0; data.len()];
            reader.read_exact(&mut received).unwrap();
            reader.finish().unwrap();
            assert_eq!(received, data);
            serve.join().unwrap();
        });
    }

    #[test]
    fn sender_rejects_short_and_long_sources() {
        for length in [2, 4] {
            let listener = SnapshotListener::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
            let address = listener.local_addr().unwrap();
            thread::scope(|scope| {
                let serve = scope.spawn(|| {
                    accept(&listener, LIMITS)
                        .read_request()
                        .unwrap()
                        .send(length, &b"abc"[..])
                        .unwrap_err()
                });
                let mut reader = request_snapshot(address, REQUEST, LIMITS).unwrap();
                assert_eq!(
                    reader.read_to_end(&mut Vec::new()).unwrap_err().kind(),
                    io::ErrorKind::UnexpectedEof
                );
                let expected = if length == 2 {
                    io::ErrorKind::InvalidData
                } else {
                    io::ErrorKind::UnexpectedEof
                };
                assert_eq!(serve.join().unwrap().kind(), expected);
            });
        }
    }

    fn response(request: SnapshotRequest, length: u64, body: &[u8]) -> Vec<u8> {
        let mut frame = vec![0; RESPONSE_BYTES];
        frame[..4].copy_from_slice(RESPONSE_MAGIC);
        request.encode(&mut frame[4..REQUEST_BYTES]);
        frame[REQUEST_BYTES..].copy_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(body);
        let checksum = crc32c(&frame);
        frame.extend_from_slice(&checksum.to_be_bytes());
        frame
    }

    fn serve_raw(
        send: impl FnOnce(TcpStream) + Send + 'static,
    ) -> (SocketAddr, thread::JoinHandle<()>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let worker = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(LIMITS.io_timeout)).unwrap();
            let mut request = [0; REQUEST_BYTES];
            stream.read_exact(&mut request).unwrap();
            send(stream);
        });
        (address, worker)
    }

    #[test]
    fn rejects_oversized_or_mismatched_response_headers() {
        let wrong_position = SnapshotRequest {
            position: LogPosition {
                index: 51,
                ..REQUEST.position
            },
            ..REQUEST
        };
        for frame in [
            response(REQUEST, LIMITS.max_bytes + 1, b""),
            response(wrong_position, 0, b""),
        ] {
            let (address, worker) = serve_raw(move |mut stream| {
                stream.write_all(&frame[..RESPONSE_BYTES]).unwrap();
            });
            let error = request_snapshot(address, REQUEST, LIMITS).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            worker.join().unwrap();
        }
    }

    #[test]
    fn finish_rejects_corruption_extra_bytes_and_missing_trailer() {
        let frame = response(REQUEST, 3, b"abc");
        let mut corrupt = frame.clone();
        corrupt[RESPONSE_BYTES] ^= 1;
        let mut extra = frame.clone();
        extra.push(0);
        let mut truncated = frame;
        truncated.pop();
        for (frame, error) in [
            (corrupt, io::ErrorKind::InvalidData),
            (extra, io::ErrorKind::InvalidData),
            (truncated, io::ErrorKind::UnexpectedEof),
        ] {
            let (address, worker) = serve_raw(move |mut stream| stream.write_all(&frame).unwrap());
            let mut reader = request_snapshot(address, REQUEST, LIMITS).unwrap();
            let mut body = [0; 3];
            reader.read_exact(&mut body).unwrap();
            assert_eq!(reader.finish().unwrap_err().kind(), error);
            worker.join().unwrap();
        }
    }

    #[test]
    fn stalled_request_header_times_out() {
        let listener = SnapshotListener::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let limits = SnapshotLimits {
            io_timeout: Duration::from_millis(30),
            ..LIMITS
        };
        let pending = accept(&listener, limits);
        assert_eq!(
            pending.read_request().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn stalled_receiver_times_out_the_sender() {
        let listener = SnapshotListener::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let length = 32 * 1024 * 1024;
        let limits = SnapshotLimits {
            max_bytes: length,
            io_timeout: Duration::from_millis(50),
            ..LIMITS
        };
        let pending = accept(&listener, limits);
        socket2::SockRef::from(&pending.connection.stream)
            .set_send_buffer_size(COPY_BYTES)
            .unwrap();
        let mut request = [0; REQUEST_BYTES];
        request[..4].copy_from_slice(REQUEST_MAGIC);
        REQUEST.encode(&mut request[4..]);
        client.write_all(&request).unwrap();
        assert_eq!(
            pending
                .read_request()
                .unwrap()
                .send(length, io::repeat(0).take(length))
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn stalled_body_obeys_the_overall_deadline() {
        let (release, wait) = std::sync::mpsc::channel();
        let (address, worker) = serve_raw(move |mut stream| {
            let frame = response(REQUEST, 3, b"abc");
            stream.write_all(&frame[..=RESPONSE_BYTES]).unwrap();
            // Keep the socket open without sending the remaining bytes.
            let _ = wait.recv_timeout(LIMITS.overall_timeout);
        });
        let limits = SnapshotLimits {
            overall_timeout: Duration::from_millis(250),
            ..LIMITS
        };
        let mut reader = request_snapshot(address, REQUEST, limits).unwrap();
        let start = Instant::now();
        assert_eq!(
            reader.read_exact(&mut [0; 3]).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert!(start.elapsed() < LIMITS.io_timeout);
        release.send(()).unwrap();
        worker.join().unwrap();
    }
}
