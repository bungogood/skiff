use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use chacha20::{cipher::consts::U10, hchacha};
use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, Tag, UnboundKey};
use zeroize::Zeroizing;

use crate::{Error, Frame, ReceivedDatagram, protocol::MAX_DATAGRAM_BYTES};

pub(super) const MAGIC: [u8; 4] = *b"SKU1";
const HEADER: usize = 37;
const TAG: usize = 16;
const WINDOW: usize = 2048;
const MAX_AGE: u64 = 2;
const CLOCK_SKEW: u64 = 1;

/// Extra UDP payload bytes used by the authenticated envelope.
pub const UDP_ENCRYPTION_OVERHEAD: usize = HEADER + TAG;

/// The configured multicast members share this key and must trust each other.
pub(super) struct UdpCipher {
    inbound: Receiver,
    send_key: LessSafeKey,
    session: [u8; 16],
    sequence: u64,
}

impl UdpCipher {
    pub(super) fn new(
        local: SocketAddr,
        group: SocketAddr,
        peers: impl IntoIterator<Item = SocketAddr>,
        key: Zeroizing<[u8; 32]>,
    ) -> Result<Self, Error> {
        let mut session = [0; 16];
        getrandom::fill(&mut session).map_err(|error| io::Error::other(error.to_string()))?;
        let receive_clock = clock()?;
        let send_key = session_key(&key, &session);
        Ok(Self {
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

    pub(super) fn seal(&mut self, frame: &[u8], second: u64) -> Result<Frame, Error> {
        if frame.is_empty() || frame.len() > MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD {
            return Err(Error::InvalidInput("invalid encrypted UDP frame length"));
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("encrypted UDP nonce space exhausted"))?;
        let mut header = [0; HEADER];
        header[..4].copy_from_slice(&MAGIC);
        header[4] = 1;
        header[5..13].copy_from_slice(&second.to_be_bytes());
        header[13..29].copy_from_slice(&self.session);
        header[29..].copy_from_slice(&self.sequence.to_be_bytes());
        let mut bytes = Vec::with_capacity(UDP_ENCRYPTION_OVERHEAD + frame.len());
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(frame);
        let tag = self
            .send_key
            .seal_in_place_separate_tag(
                packet_nonce(self.sequence),
                Aad::from(aad(&header, self.inbound.local, self.inbound.group)),
                &mut bytes[HEADER..],
            )
            .map_err(|_| io::Error::other("cannot encrypt UDP frame"))?;
        bytes.extend_from_slice(tag.as_ref());
        Ok(bytes.into())
    }

    pub(super) fn observe_clock(&mut self, second: u64) {
        self.inbound.receive_clock = self.inbound.receive_clock.max(second);
    }

    pub(super) fn open(&mut self, packet: &mut ReceivedDatagram) -> bool {
        let Some(plaintext) = self
            .inbound
            .open(packet.source, &packet.bytes, packet.truncated)
        else {
            return false;
        };
        packet.bytes = plaintext;
        true
    }
}

struct Receiver {
    cluster_key: Zeroizing<[u8; 32]>,
    local: SocketAddr,
    group: SocketAddr,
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
        if header[..4] != MAGIC || header[4] != 1 {
            return None;
        }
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
            Aad::from(aad(header, source, self.group)),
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

pub(super) fn read_key(path: &Path) -> Result<Zeroizing<[u8; 32]>, Error> {
    let mut file = File::open(path)?;
    let mut key = Zeroizing::new([0; 32]);
    file.read_exact(key.as_mut())?;
    if file.read(&mut Zeroizing::new([0])[..])? != 0 {
        return Err(Error::InvalidInput(
            "UDP key file must contain exactly 32 raw bytes",
        ));
    }
    Ok(key)
}

pub(super) fn clock() -> io::Result<u64> {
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

    #[test]
    fn one_multicast_ciphertext_opens_for_each_member_and_rejects_replays() {
        let source = "192.0.2.1:9210".parse().unwrap();
        let destination = "239.192.0.1:9210".parse().unwrap();
        let key = Zeroizing::new([3; 32]);
        let mut sender = UdpCipher::new(source, destination, [], key.clone()).unwrap();
        let plaintext = Frame::from(vec![0x12; MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD]);
        let second = clock().unwrap();
        let wire = sender.seal(&plaintext, second).unwrap();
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

        for endpoint in ["192.0.2.2:9210", "192.0.2.3:9210"] {
            let local = endpoint.parse().unwrap();
            let mut receiver = UdpCipher::new(local, destination, [source], key.clone())
                .unwrap()
                .inbound;
            // A packet recorded before receiver restart is too old.
            receiver.receive_after = second + 1;
            assert_eq!(receiver.open(source, &wire, false), None);
            receiver.receive_after = second;
            let mut tampered = wire.to_vec();
            tampered[HEADER] ^= 1;
            for invalid in [&tampered[..], &wire[..wire.len() - 1], plaintext.as_ref()] {
                assert_eq!(receiver.open(source, invalid, false), None);
            }
            let mut foreign = UdpCipher::new(local, destination, [source], Zeroizing::new([7; 32]))
                .unwrap()
                .inbound;
            foreign.receive_after = second;
            assert_eq!(foreign.open(source, &wire, false), None);
            assert_eq!(
                receiver.open(source, &wire, false).as_ref(),
                Some(&plaintext)
            );
            assert_eq!(receiver.open(source, &wire, false), None);
        }

        let mut replay =
            ReplayWindow::new(second, sender.session, session_key(&key, &sender.session));
        assert!(replay.accept(4));
        assert!(replay.accept(2));
        assert!(!replay.accept(2));
        assert!(replay.accept(2 + WINDOW as u64));
        assert!(!replay.accept(2));
    }
}
