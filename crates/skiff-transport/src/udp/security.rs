use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{self, Read};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use chacha20::{cipher::consts::U10, hchacha};
use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, Tag, UnboundKey};
use zeroize::Zeroizing;

use super::{SOCKET_BATCH, UdpTransport};
use crate::{
    Datagram, DatagramTransport, Error, Frame, ReceivedDatagram, protocol::MAX_DATAGRAM_BYTES,
    validate_receive_limits,
};

const MAGIC: [u8; 4] = *b"SKU1";
const HEADER: usize = 37;
const TAG: usize = 16;
const WINDOW: usize = 2048;
const MAX_AGE: u64 = 2;
const CLOCK_SKEW: u64 = 1;

/// Extra UDP payload bytes used by the authenticated envelope.
pub const UDP_ENCRYPTION_OVERHEAD: usize = HEADER + TAG;

/// UDP with authenticated encryption under one provisioned cluster key.
/// The configured members share this key and must trust each other.
pub struct EncryptedUdp {
    udp: UdpTransport,
    inbound: Receiver,
    send_key: LessSafeKey,
    session: [u8; 16],
    sequence: u64,
}

impl EncryptedUdp {
    /// Wraps a configured UDP socket. `local` is its advertised unicast
    /// endpoint (the multicast interface and port for a wildcard listener).
    ///
    /// # Errors
    ///
    /// Returns an error for invalid endpoints, an invalid key file, or failure
    /// to read the clock or initialize randomness.
    pub fn new(
        udp: UdpTransport,
        local: SocketAddr,
        group: Option<SocketAddr>,
        peers: impl IntoIterator<Item = SocketAddr>,
        key_file: &Path,
    ) -> Result<Self, Error> {
        let bound = udp.socket().local_addr()?;
        if local.ip().is_unspecified()
            || local.ip().is_multicast()
            || local.port() != bound.port()
            || group.is_none() && local != bound
        {
            return Err(Error::InvalidInput(
                "encrypted UDP requires a concrete local endpoint",
            ));
        }
        let mut file = File::open(key_file)?;
        let mut key = Zeroizing::new([0; 32]);
        file.read_exact(key.as_mut())?;
        if file.read(&mut Zeroizing::new([0])[..])? != 0 {
            return Err(Error::InvalidInput(
                "UDP key file must contain exactly 32 raw bytes",
            ));
        }
        let mut session = [0; 16];
        getrandom::fill(&mut session).map_err(|error| io::Error::other(error.to_string()))?;
        let receive_clock = clock()?;
        let send_key = session_key(&key, &session);
        Ok(Self {
            udp,
            inbound: Receiver {
                cluster_key: key,
                local,
                group,
                peers: peers.into_iter().map(|peer| (peer, Vec::new())).collect(),
                receive_after: receive_clock + CLOCK_SKEW + 1,
                receive_clock,
            },
            send_key,
            session,
            sequence: 0,
        })
    }

    fn seal(&mut self, datagram: &Datagram<'_>, second: u64) -> Result<Frame, Error> {
        let multicast = self.inbound.group == Some(datagram.destination);
        if !multicast && !self.inbound.peers.contains_key(&datagram.destination) {
            return Err(Error::InvalidInput("unknown encrypted UDP destination"));
        }
        if datagram.bytes.is_empty()
            || datagram.bytes.len() > MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD
        {
            return Err(Error::InvalidInput("invalid encrypted UDP frame length"));
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("encrypted UDP nonce space exhausted"))?;
        let mut header = [0; HEADER];
        header[..4].copy_from_slice(&MAGIC);
        header[4] = u8::from(multicast);
        header[5..13].copy_from_slice(&second.to_be_bytes());
        header[13..29].copy_from_slice(&self.session);
        header[29..].copy_from_slice(&self.sequence.to_be_bytes());
        let mut bytes = Vec::with_capacity(UDP_ENCRYPTION_OVERHEAD + datagram.bytes.len());
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(datagram.bytes);
        let tag = self
            .send_key
            .seal_in_place_separate_tag(
                packet_nonce(self.sequence),
                Aad::from(aad(&header, self.inbound.local, datagram.destination)),
                &mut bytes[HEADER..],
            )
            .map_err(|_| io::Error::other("cannot encrypt UDP frame"))?;
        bytes.extend_from_slice(tag.as_ref());
        Ok(bytes.into())
    }
}

struct Receiver {
    cluster_key: Zeroizing<[u8; 32]>,
    local: SocketAddr,
    group: Option<SocketAddr>,
    peers: BTreeMap<SocketAddr, Vec<ReplayWindow>>,
    receive_after: u64,
    receive_clock: u64,
}

impl Receiver {
    fn open(&mut self, source: SocketAddr, bytes: &[u8], truncated: bool) -> Option<Frame> {
        if truncated || bytes.len() <= UDP_ENCRYPTION_OVERHEAD {
            return None;
        }
        let windows = self.peers.get_mut(&source)?;
        let payload_len = bytes.len() - UDP_ENCRYPTION_OVERHEAD;
        let (header, payload) = bytes.split_at(HEADER);
        let header: &[u8; HEADER] = header.try_into().ok()?;
        if header[..4] != MAGIC {
            return None;
        }
        let destination = match header[4] {
            0 => self.local,
            1 => self.group?,
            _ => return None,
        };
        let second = u64::from_be_bytes(header[5..13].try_into().ok()?);
        let earliest = self
            .receive_after
            .max(self.receive_clock.saturating_sub(MAX_AGE));
        if !(earliest..=self.receive_clock + CLOCK_SKEW).contains(&second) {
            return None;
        }
        let session = header[13..29].try_into().ok()?;
        let sequence = u64::from_be_bytes(header[29..].try_into().ok()?);
        windows.retain(|window| window.second >= earliest);
        let position = windows
            .iter()
            .position(|window| window.second == second && window.session == session);
        let new_key = if position.is_none() {
            // Allow one sender restart in the same second. Expired windows
            // cannot be reinstalled and authenticated state is bounded.
            if windows
                .iter()
                .filter(|window| window.second == second)
                .count()
                >= 2
            {
                return None;
            }
            Some(session_key(&self.cluster_key, &session))
        } else {
            None
        };
        let key = position.map_or_else(
            || new_key.as_ref().expect("derived session key"),
            |index| &windows[index].key,
        );
        let (body, tag) = payload.split_at(payload_len);
        let mut plaintext = body.to_vec();
        key.open_in_place_separate_tag(
            packet_nonce(sequence),
            Aad::from(aad(header, source, destination)),
            Tag::try_from(tag).ok()?,
            &mut plaintext,
            0..,
        )
        .ok()?;
        let window = if let Some(index) = position {
            &mut windows[index]
        } else {
            windows.push(ReplayWindow::new(
                second,
                session,
                new_key.expect("derived session key"),
            ));
            windows.last_mut().expect("inserted replay window")
        };
        if !window.accept(sequence) {
            return None;
        }
        Some(plaintext.into())
    }
}

impl DatagramTransport for EncryptedUdp {
    fn datagram_overhead(&self) -> usize {
        UDP_ENCRYPTION_OVERHEAD
    }

    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<usize, Error> {
        let second = clock()?;
        let mut sent = 0;
        for chunk in datagrams.chunks(SOCKET_BATCH) {
            let frames = chunk
                .iter()
                .map(|datagram| self.seal(datagram, second))
                .collect::<Result<Vec<_>, _>>()?;
            let batch: Vec<_> = chunk
                .iter()
                .zip(&frames)
                .map(|(datagram, bytes)| Datagram {
                    destination: datagram.destination,
                    bytes,
                })
                .collect();
            match self.udp.try_send(&batch) {
                Ok(count) => {
                    sent += count;
                    if count < chunk.len() {
                        break;
                    }
                }
                Err(Error::WouldBlock) if sent > 0 => break,
                Err(error) => return Err(error),
            }
        }
        Ok(sent)
    }

    fn try_receive_into(
        &mut self,
        max_datagrams: usize,
        max_datagram_bytes: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<(), Error> {
        received.clear();
        validate_receive_limits(max_datagrams, max_datagram_bytes)?;
        let inbound = &mut self.inbound;
        inbound.receive_clock = inbound.receive_clock.max(clock()?);
        let limit = max_datagram_bytes.min(MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD);
        self.udp
            .try_receive_into(max_datagrams, limit + UDP_ENCRYPTION_OVERHEAD, received)?;
        received.retain_mut(|packet| {
            let Some(plaintext) = inbound.open(packet.source, &packet.bytes, packet.truncated)
            else {
                return false;
            };
            packet.bytes = plaintext;
            true
        });
        if received.is_empty() {
            Err(Error::WouldBlock)
        } else {
            Ok(())
        }
    }
}

struct ReplayWindow {
    second: u64,
    session: [u8; 16],
    highest: u64,
    seen: Box<[u64]>,
    key: LessSafeKey,
}

impl ReplayWindow {
    fn new(second: u64, session: [u8; 16], key: LessSafeKey) -> Self {
        Self {
            second,
            session,
            highest: 0,
            seen: vec![0; WINDOW].into_boxed_slice(),
            key,
        }
    }

    fn accept(&mut self, sequence: u64) -> bool {
        if sequence == 0 || sequence.saturating_add(WINDOW as u64) <= self.highest {
            return false;
        }
        let position =
            usize::try_from(sequence % WINDOW as u64).expect("sequence reduced to window size");
        let slot = &mut self.seen[position];
        if *slot == sequence {
            return false;
        }
        *slot = sequence;
        self.highest = self.highest.max(sequence);
        true
    }
}

// XChaCha derives a subkey from the first 16 nonce bytes via HChaCha20.
// The packet counter fills the remaining eight bytes of its padded IETF nonce.
fn session_key(cluster_key: &[u8; 32], session: &[u8; 16]) -> LessSafeKey {
    let subkey = Zeroizing::new(<[u8; 32]>::from(hchacha::<U10>(
        cluster_key.into(),
        session.into(),
    )));
    LessSafeKey::new(UnboundKey::new(&CHACHA20_POLY1305, subkey.as_ref()).expect("32-byte key"))
}

fn packet_nonce(sequence: u64) -> Nonce {
    let mut nonce = [0; 12];
    nonce[4..].copy_from_slice(&sequence.to_be_bytes());
    Nonce::assume_unique_for_key(nonce)
}

fn clock() -> io::Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_secs())
}

fn aad(header: &[u8; HEADER], source: SocketAddr, destination: SocketAddr) -> [u8; HEADER + 38] {
    let mut data = [0; HEADER + 38];
    data[..HEADER].copy_from_slice(header);
    let (source_bytes, destination_bytes) = data[HEADER..].split_at_mut(19);
    encode_endpoint(source, source_bytes);
    encode_endpoint(destination, destination_bytes);
    data
}

fn encode_endpoint(endpoint: SocketAddr, out: &mut [u8]) {
    let ip = match endpoint.ip() {
        IpAddr::V4(ip) => (4, ip.to_ipv6_mapped()),
        IpAddr::V6(ip) => (6, ip),
    };
    out[0] = ip.0;
    out[1..17].copy_from_slice(&ip.1.octets());
    out[17..].copy_from_slice(&endpoint.port().to_be_bytes());
}

#[cfg(test)]
mod tests {
    use chacha20poly1305::{KeyInit, XChaCha20Poly1305, aead::AeadInPlace};

    use super::*;

    fn transport(key_file: &Path, group: Option<SocketAddr>, peers: &[SocketAddr]) -> EncryptedUdp {
        let udp = UdpTransport::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let local = udp.socket().local_addr().unwrap();
        EncryptedUdp::new(udp, local, group, peers.iter().copied(), key_file).unwrap()
    }

    #[test]
    fn encrypted_unicast_delivers_only_valid_fresh_frames() {
        let directory = tempfile::tempdir().unwrap();
        let key = directory.path().join("key");
        let wrong_key = directory.path().join("wrong");
        std::fs::write(&key, [3; 32]).unwrap();
        std::fs::write(&wrong_key, [7; 32]).unwrap();
        let mut receiver = transport(&key, None, &[]);
        let destination = receiver.inbound.local;
        let mut sender = transport(&key, None, &[destination]);
        let source = sender.inbound.local;
        receiver.inbound.peers.insert(source, Vec::new());
        let plaintext = Frame::from(vec![0x12; MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD]);
        let datagram = Datagram {
            destination,
            bytes: &plaintext,
        };
        let second = clock().unwrap();
        let wire = sender.seal(&datagram, second).unwrap();
        assert_eq!(wire.len(), MAX_DATAGRAM_BYTES);
        assert_ne!(&wire[HEADER..wire.len() - TAG], plaintext.as_ref());
        let header: &[u8; HEADER] = wire[..HEADER].try_into().unwrap();
        let mut reference = plaintext.to_vec();
        let tag = XChaCha20Poly1305::new((&[3; 32]).into())
            .encrypt_in_place_detached(
                header[13..].into(),
                &aad(header, source, destination),
                &mut reference,
            )
            .unwrap();
        reference.extend_from_slice(&tag);
        assert_eq!(&wire[HEADER..], reference);

        let send_raw = |bytes: &[u8]| {
            sender.udp.socket().send_to(bytes, destination).unwrap();
        };
        // A packet recorded before receiver restart is too old at the new listener.
        receiver.inbound.receive_after = second + 1;
        assert_eq!(receiver.inbound.open(source, &wire, false), None);
        receiver.inbound.receive_after = second; // Skip the real clock's startup grace period.
        let mut tampered = wire.to_vec();
        tampered[HEADER] ^= 1;
        for invalid in [&tampered[..], &wire[..wire.len() - 1], plaintext.as_ref()] {
            assert_eq!(receiver.inbound.open(source, invalid, false), None);
        }
        send_raw(&wire);
        let batch = wait_receive(&mut receiver);
        assert_eq!(batch[0].bytes, plaintext);
        assert_eq!(receiver.inbound.open(source, &wire, false), None);
        let mut other = transport(&wrong_key, None, &[destination]);
        let other_source = other.inbound.local;
        receiver.inbound.peers.insert(other_source, Vec::new());
        let foreign = other.seal(&datagram, second).unwrap();
        assert_eq!(receiver.inbound.open(other_source, &foreign, false), None);
        assert_eq!(sender.try_send(&[datagram]).unwrap(), 1);
        assert_eq!(wait_receive(&mut receiver)[0].bytes, plaintext);
    }

    fn wait_receive(receiver: &mut EncryptedUdp) -> Vec<ReceivedDatagram> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        loop {
            match receiver.try_receive(1, MAX_DATAGRAM_BYTES) {
                Ok(batch) => return batch,
                Err(Error::WouldBlock) if std::time::Instant::now() < deadline => {
                    std::thread::yield_now();
                }
                Err(error) => panic!("encrypted UDP receive failed: {error}"),
            }
        }
    }

    #[test]
    fn one_multicast_ciphertext_opens_for_each_member_and_unicast_stays_directed() {
        let directory = tempfile::tempdir().unwrap();
        let key = directory.path().join("key");
        std::fs::write(&key, [7; 32]).unwrap();
        let group = "239.192.0.1:9210".parse().unwrap();
        let mut sender = transport(&key, Some(group), &[]);
        let source = sender.inbound.local;
        let mut first = transport(&key, Some(group), &[source]);
        let mut second = transport(&key, Some(group), &[source]);
        sender.inbound.peers.insert(first.inbound.local, Vec::new());
        let now = clock().unwrap();
        first.inbound.receive_after = now;
        second.inbound.receive_after = now;
        let bytes = Frame::from_static(b"entry");
        let multicast = sender
            .seal(
                &Datagram {
                    destination: group,
                    bytes: &bytes,
                },
                now,
            )
            .unwrap();
        for receiver in [&mut first, &mut second] {
            let opened = receiver.inbound.open(source, &multicast, false).unwrap();
            assert_eq!(opened, bytes);
        }

        let directed = sender
            .seal(
                &Datagram {
                    destination: first.inbound.local,
                    bytes: &bytes,
                },
                now,
            )
            .unwrap();
        assert_eq!(second.inbound.open(source, &directed, false), None);
        assert_eq!(first.inbound.open(source, &directed, false), Some(bytes));

        let mut replay =
            ReplayWindow::new(now, sender.session, session_key(&[7; 32], &sender.session));
        assert!(replay.accept(4));
        assert!(replay.accept(2));
        assert!(!replay.accept(2));
        assert!(replay.accept(2 + WINDOW as u64));
        assert!(!replay.accept(2));
    }
}
