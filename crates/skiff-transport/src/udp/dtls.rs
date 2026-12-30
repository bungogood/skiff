use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dimpl::{Config, Dtls, DtlsCertificate, Output};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use zeroize::Zeroizing;

use super::{
    SOCKET_BATCH, UdpTransport, message_too_large,
    security::{self, UDP_ENCRYPTION_OVERHEAD, UdpCipher},
};
use crate::{
    Datagram, DatagramTransport, Error, Frame, ReceiveProgress, ReceivedDatagram, SendProgress,
    protocol::{MAX_DATAGRAM_BYTES, append_data_frame},
    validate_receive_batch,
};

const PING: u8 = 0;
const GROUP_KEY: u8 = 1;
const RAFT: u8 = 2;
const KEY_BYTES: usize = 32;
const PING_INTERVAL: Duration = Duration::from_millis(500);
const SESSION_IDLE: Duration = Duration::from_secs(3);
const RETRY_DELAY: Duration = Duration::from_millis(200);
const FRAME_BYTES: usize = MAX_DATAGRAM_BYTES - UDP_ENCRYPTION_OVERHEAD;

/// Pairwise authorization requires both the authenticated handshake and
/// the exact certificate pinned to this configured voter endpoint.
fn admit_pairwise(connected: bool, pinned: bool) -> bool {
    connected && pinned
}

fn install_group_key(authorized: bool, distributor: bool, installed: bool) -> bool {
    authorized && distributor && !installed
}

/// Group configuration for a DTLS UDP transport with multicast data.
#[derive(Clone, Copy)]
pub struct DtlsGroup<'a> {
    /// The multicast endpoint.
    pub address: SocketAddr,
    /// The fixed voter authorized to distribute the group key.
    pub distributor: SocketAddr,
    /// A raw 32-byte key file, present only on the distributor.
    pub key_file: Option<&'a Path>,
}

/// Pairwise DTLS 1.3 for UDP, with a separate group cipher when multicast is configured.
pub struct DtlsUdp {
    udp: UdpTransport,
    local: SocketAddr,
    identity: DtlsCertificate,
    config: Arc<Config>,
    peers: BTreeMap<SocketAddr, Peer>,
    group: Option<Group>,
    inbound: VecDeque<ReceivedDatagram>,
}

impl DtlsUdp {
    /// Configures an existing UDP socket. Each peer file pins a single
    /// ECDSA leaf certificate. Only the configured distributor supplies a group key file.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid endpoints, missing or duplicate pins,
    /// bad credentials, or failure to initialize group encryption.
    pub fn new<P: AsRef<Path>>(
        udp: UdpTransport,
        local: SocketAddr,
        certificate: &Path,
        private_key: &Path,
        peers: impl IntoIterator<Item = (SocketAddr, P)>,
        group: Option<DtlsGroup<'_>>,
    ) -> Result<Self, Error> {
        let bound = udp.socket().local_addr()?;
        if local.ip().is_unspecified()
            || local.ip().is_multicast()
            || local.port() != bound.port()
            || group.is_none() && local != bound
        {
            return Err(Error::InvalidInput("invalid DTLS local endpoint"));
        }
        let certificate = leaf(certificate)?;
        let mut pins = BTreeSet::from([certificate.as_ref().to_vec()]);
        let mut outgoing = BTreeMap::new();
        for (endpoint, path) in peers {
            let pin = leaf(path.as_ref())?;
            if endpoint == local
                || endpoint.is_ipv4() != local.is_ipv4()
                || endpoint.ip().is_unspecified()
                || endpoint.ip().is_multicast()
                || endpoint.port() == 0
                || group.is_some() && endpoint.port() != local.port()
                || !pins.insert(pin.as_ref().to_vec())
                || outgoing
                    .insert(
                        endpoint,
                        Peer {
                            pin,
                            session: None,
                            retry_at: Instant::now(),
                        },
                    )
                    .is_some()
            {
                return Err(Error::InvalidInput(
                    "DTLS requires distinct peer endpoints and certificates",
                ));
            }
        }
        let private_key = PrivateKeyDer::from_pem_file(private_key).map_err(io::Error::other)?;
        let identity = DtlsCertificate {
            certificate: certificate.as_ref().to_vec(),
            private_key: private_key.secret_der().to_vec(),
        };
        let config = Config::builder()
            .with_crypto_provider(dimpl::crypto::rust_crypto::default_provider())
            .require_client_certificate(true)
            .mtu(MAX_DATAGRAM_BYTES)
            .handshake_timeout(SESSION_IDLE)
            .build()
            .map_err(io::Error::other)?;
        let group = group
            .map(|group| Group::new(group, local, &outgoing))
            .transpose()?;
        Ok(Self {
            udp,
            local,
            identity,
            config: Arc::new(config),
            peers: outgoing,
            group,
            inbound: VecDeque::new(),
        })
    }

    fn maintain(&mut self, now: Instant) -> Result<(), Error> {
        for (&endpoint, peer) in &mut self.peers {
            if peer.session.as_ref().is_some_and(|session| {
                session.authorized()
                    && now.duration_since(session.last_authenticated) >= SESSION_IDLE
            }) {
                peer.reset(now);
            }
            if peer.session.is_none() && now >= peer.retry_at {
                let mut engine = Dtls::new_13(self.config.clone(), self.identity.clone(), now);
                engine.set_active(self.local < endpoint);
                peer.session = Some(Session {
                    engine,
                    connected: false,
                    pinned: false,
                    last_authenticated: now,
                    next_ping: now,
                });
            }
            let Some(session) = &mut peer.session else {
                continue;
            };
            // dimpl uses this call to update the clock for incoming records,
            // even when its next retransmission timer is still in the future.
            if session.engine.handle_timeout(now).is_err()
                || now >= session.next_ping
                    && session.authorized()
                    && !session.announce(self.group.as_ref(), now)
            {
                peer.reset(now);
                continue;
            }
            if session
                .drain(&self.udp, endpoint, &peer.pin, now, |_, _, _| Ok(()))?
                .is_none()
            {
                peer.reset(now);
            }
        }
        Ok(())
    }
}

impl DatagramTransport for DtlsUdp {
    fn try_send(&mut self, datagrams: &[Datagram<'_>]) -> Result<SendProgress, Error> {
        let Some(datagram) = datagrams.first() else {
            return Ok(SendProgress::Sent(0));
        };
        if let Some(group) = &mut self.group
            && datagram.destination == group.address
        {
            let batch_len = datagrams
                .iter()
                .take(SOCKET_BATCH)
                .take_while(|item| item.destination == group.address)
                .count();
            return group.send(&mut self.udp, &datagrams[..batch_len], security::clock()?);
        }
        if datagram.bytes.is_empty() || datagram.bytes.len() > FRAME_BYTES {
            return Err(Error::InvalidInput("invalid DTLS frame length"));
        }
        let Some(peer) = self.peers.get_mut(&datagram.destination) else {
            return Err(Error::InvalidInput("unknown DTLS peer"));
        };
        let Some(session) = peer.session.as_mut().filter(|session| session.authorized()) else {
            return Ok(SendProgress::Dropped(1));
        };
        let now = Instant::now();
        let mut payload = [0; 1 + FRAME_BYTES];
        payload[0] = RAFT;
        payload[1..=datagram.bytes.len()].copy_from_slice(datagram.bytes);
        if session
            .engine
            .send_application_data(&payload[..=datagram.bytes.len()])
            .is_err()
        {
            peer.reset(now);
            return Ok(SendProgress::Dropped(1));
        }
        match session.drain(
            &self.udp,
            datagram.destination,
            &peer.pin,
            now,
            |_, _, _| Ok(()),
        )? {
            Some(progress) if progress.mtu_exceeded => Ok(SendProgress::MtuExceeded),
            Some(progress) if progress.sent && !progress.dropped => Ok(SendProgress::Sent(1)),
            Some(_) => Ok(SendProgress::Dropped(1)),
            None => {
                peer.reset(now);
                Ok(SendProgress::Dropped(1))
            }
        }
    }

    fn try_receive(
        &mut self,
        max_datagrams: usize,
        received: &mut VecDeque<ReceivedDatagram>,
    ) -> Result<ReceiveProgress, Error> {
        received.clear();
        validate_receive_batch(max_datagrams)?;
        let now = Instant::now();
        self.maintain(now)?;
        if let Some(cipher) = self.group.as_mut().and_then(|group| group.cipher.as_mut()) {
            cipher.observe_clock(security::clock()?);
        }
        let progress = self.udp.try_receive(max_datagrams, &mut self.inbound)?;
        let frame_limit = max_datagrams - progress.oversized;
        for mut packet in self.inbound.drain(..) {
            if packet.bytes.starts_with(&security::MAGIC) {
                if packet.bytes.get(4) == Some(&1)
                    && self
                        .group
                        .as_mut()
                        .and_then(|group| group.cipher.as_mut())
                        .is_some_and(|cipher| cipher.open(&mut packet))
                    && append_data_frame(&packet.bytes)
                    && packet.bytes.len() <= FRAME_BYTES
                    && received.len() < frame_limit
                {
                    received.push_back(packet);
                }
                continue;
            }
            let Some(peer) = self.peers.get_mut(&packet.source) else {
                continue;
            };
            let Some(session) = &mut peer.session else {
                continue;
            };
            let source = packet.source;
            if session.engine.handle_packet(&packet.bytes).is_err()
                || session
                    .drain(
                        &self.udp,
                        source,
                        &peer.pin,
                        now,
                        |connected, pinned, plaintext| {
                            match plaintext.split_first() {
                                Some((&RAFT, bytes))
                                    if bytes.len() <= FRAME_BYTES
                                        && received.len() < frame_limit =>
                                {
                                    received.push_back(ReceivedDatagram {
                                        source,
                                        bytes: Frame::copy_from_slice(bytes),
                                    });
                                }
                                Some((&GROUP_KEY, bytes)) => {
                                    if let Some(group) = &mut self.group
                                        && install_group_key(
                                            admit_pairwise(connected, pinned),
                                            source == group.distributor,
                                            group.cipher.is_some(),
                                        )
                                        && let Ok(key) = <[u8; KEY_BYTES]>::try_from(bytes)
                                    {
                                        group.install(Zeroizing::new(key))?;
                                    }
                                }
                                _ => {}
                            }
                            Ok(())
                        },
                    )?
                    .is_none()
            {
                peer.reset(now);
            }
        }
        if received.is_empty() && progress.oversized == 0 {
            Err(Error::WouldBlock)
        } else {
            Ok(progress)
        }
    }
}

struct Group {
    local: SocketAddr,
    address: SocketAddr,
    distributor: SocketAddr,
    members: Vec<SocketAddr>,
    cipher: Option<UdpCipher>,
    provisioned: Option<Zeroizing<[u8; KEY_BYTES]>>,
}

impl Group {
    fn new(
        config: DtlsGroup<'_>,
        local: SocketAddr,
        peers: &BTreeMap<SocketAddr, Peer>,
    ) -> Result<Self, Error> {
        if !local.is_ipv4()
            || !config.address.is_ipv4()
            || !config.address.ip().is_multicast()
            || local.port() != config.address.port()
            || (config.distributor == local) != config.key_file.is_some()
            || config.distributor != local && !peers.contains_key(&config.distributor)
        {
            return Err(Error::InvalidInput(
                "invalid DTLS multicast group or distributor",
            ));
        }
        let mut group = Self {
            local,
            address: config.address,
            distributor: config.distributor,
            members: peers.keys().copied().collect(),
            cipher: None,
            provisioned: config.key_file.map(security::read_key).transpose()?,
        };
        if let Some(key) = group.provisioned.clone() {
            group.install(key)?;
        }
        Ok(group)
    }

    fn install(&mut self, key: Zeroizing<[u8; KEY_BYTES]>) -> Result<(), Error> {
        self.cipher = Some(UdpCipher::new(
            self.local,
            self.address,
            self.members.iter().copied(),
            key,
        )?);
        Ok(())
    }

    fn send(
        &mut self,
        udp: &mut UdpTransport,
        batch: &[Datagram<'_>],
        second: u64,
    ) -> Result<SendProgress, Error> {
        if batch
            .iter()
            .any(|datagram| !append_data_frame(datagram.bytes))
        {
            return Err(Error::InvalidInput(
                "only append data may use the multicast channel",
            ));
        }
        let Some(cipher) = &mut self.cipher else {
            return Ok(SendProgress::Dropped(batch.len()));
        };
        let frames = batch
            .iter()
            .map(|datagram| cipher.seal(datagram.bytes, second))
            .collect::<Result<Vec<_>, _>>()?;
        let datagrams: Vec<_> = frames
            .iter()
            .map(|bytes| Datagram {
                destination: self.address,
                bytes,
            })
            .collect();
        udp.try_send(&datagrams)
    }
}

struct Peer {
    pin: CertificateDer<'static>,
    session: Option<Session>,
    retry_at: Instant,
}

impl Peer {
    fn reset(&mut self, now: Instant) {
        self.session = None;
        self.retry_at = now + RETRY_DELAY;
    }
}

struct Session {
    engine: Dtls,
    connected: bool,
    pinned: bool,
    last_authenticated: Instant,
    next_ping: Instant,
}

#[derive(Default)]
struct DrainProgress {
    sent: bool,
    dropped: bool,
    mtu_exceeded: bool,
}

impl Session {
    fn authorized(&self) -> bool {
        admit_pairwise(self.connected, self.pinned)
    }

    fn announce(&mut self, group: Option<&Group>, now: Instant) -> bool {
        self.next_ping = now + PING_INTERVAL;
        if let Some(key) = group.and_then(|group| group.provisioned.as_ref()) {
            let mut record = Zeroizing::new([GROUP_KEY; 1 + KEY_BYTES]);
            record[1..].copy_from_slice(key.as_ref());
            self.engine.send_application_data(record.as_ref()).is_ok()
        } else {
            self.engine.send_application_data(&[PING]).is_ok()
        }
    }

    fn drain(
        &mut self,
        udp: &UdpTransport,
        peer: SocketAddr,
        pin: &CertificateDer<'_>,
        now: Instant,
        mut application: impl FnMut(bool, bool, &[u8]) -> Result<(), Error>,
    ) -> Result<Option<DrainProgress>, Error> {
        let mut output = [0; MAX_DATAGRAM_BYTES];
        let mut progress = DrainProgress::default();
        loop {
            match self.engine.poll_output(&mut output) {
                Output::Packet(bytes) => match udp.socket().send_to(bytes, peer) {
                    Ok(_) => progress.sent = true,
                    Err(error) if message_too_large(&error) => progress.mtu_exceeded = true,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            || error.kind() == io::ErrorKind::Interrupted =>
                    {
                        progress.dropped = true;
                    }
                    Err(error) => return Err(error.into()),
                },
                Output::PeerCert(cert) => {
                    if cert != pin.as_ref() {
                        return Ok(None);
                    }
                    self.pinned = true;
                }
                Output::Connected => {
                    self.connected = true;
                    self.last_authenticated = now;
                }
                Output::ApplicationData(data) if self.authorized() => {
                    self.last_authenticated = now;
                    application(self.connected, self.pinned, data)?;
                }
                Output::Timeout(_) => return Ok(Some(progress)),
                Output::CloseNotify | Output::BufferTooSmall { .. } => return Ok(None),
                _ => {}
            }
        }
    }
}

fn leaf(path: &Path) -> Result<CertificateDer<'static>, Error> {
    let mut certificates = CertificateDer::pem_file_iter(path).map_err(io::Error::other)?;
    let cert = certificates.next().transpose().map_err(io::Error::other)?;
    match cert {
        Some(cert) if certificates.next().is_none() => Ok(cert),
        _ => Err(Error::InvalidInput(
            "DTLS certificate file must contain exactly one leaf",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::path::PathBuf;
    use std::thread;

    use skiff_core::{Entry, Message};

    use super::*;
    use crate::protocol;

    fn credentials(dir: &Path, name: &str) -> (PathBuf, PathBuf) {
        let cert = dir.join(format!("{name}.pem"));
        let key = dir.join(format!("{name}.key"));
        let leaf = rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
        std::fs::write(&cert, leaf.cert.pem()).unwrap();
        std::fs::write(&key, leaf.key_pair.serialize_pem()).unwrap();
        (cert, key)
    }

    fn pair(dir: &Path, wrong_pin: bool) -> (DtlsUdp, DtlsUdp) {
        let (left_cert, left_key) = credentials(dir, "left");
        let (right_cert, right_key) = credentials(dir, "right");
        let left = UdpTransport::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        let right = UdpTransport::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        let left_addr = left.socket().local_addr().unwrap();
        let right_addr = right.socket().local_addr().unwrap();
        // Exercise the same group installation and packet gates on loopback.
        // The real group socket path is exercised in the namespace smoke test.
        let expected = if wrong_pin {
            credentials(dir, "other").0
        } else {
            right_cert.clone()
        };
        let left = DtlsUdp::new(
            left,
            left_addr,
            &left_cert,
            &left_key,
            [(right_addr, expected)],
            None,
        )
        .unwrap();
        let right = DtlsUdp::new(
            right,
            right_addr,
            &right_cert,
            &right_key,
            [(left_addr, left_cert)],
            None,
        )
        .unwrap();
        (left, right)
    }

    fn groups(left: &mut DtlsUdp, right: &mut DtlsUdp) {
        let address = "239.192.0.1:9123".parse().unwrap();
        let distributor = left.local;
        for node in [&mut *left, right] {
            node.group = Some(Group {
                address,
                local: node.local,
                distributor,
                members: node.peers.keys().copied().collect(),
                cipher: None,
                provisioned: None,
            });
        }
        let group = left.group.as_mut().unwrap();
        let key = Zeroizing::new([42; KEY_BYTES]);
        group.install(key.clone()).unwrap();
        group.provisioned = Some(key);
    }

    fn receive(node: &mut DtlsUdp) -> Vec<ReceivedDatagram> {
        let mut received = VecDeque::new();
        match node.try_receive(32, &mut received) {
            Ok(_) => received.into(),
            Err(Error::WouldBlock) => Vec::new(),
            Err(error) => panic!("receive failed: {error}"),
        }
    }

    #[test]
    fn paired_voters_exchange_ack_and_group_key_but_group_cannot_send_an_ack() {
        let dir = tempfile::tempdir().unwrap();
        let (mut controller, mut follower) = pair(dir.path(), false);
        groups(&mut controller, &mut follower);
        let started = Instant::now();
        let ack = protocol::encode(&Message::AppendResponse {
            term: 1,
            accepted: true,
            match_index: 1,
            retry_index: 2,
        })
        .unwrap();
        loop {
            assert_eq!(receive(&mut controller), Vec::<ReceivedDatagram>::new());
            assert_eq!(receive(&mut follower), Vec::<ReceivedDatagram>::new());
            if follower.group.as_ref().unwrap().cipher.is_some() {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "DTLS group key was not delivered"
            );
            thread::sleep(Duration::from_millis(1));
        }
        follower
            .try_send(&[Datagram {
                destination: controller.local,
                bytes: &ack,
            }])
            .unwrap();
        loop {
            let inbound = receive(&mut controller);
            if let Some(packet) = inbound.first() {
                assert_eq!(packet.source, follower.local);
                assert_eq!(packet.bytes, ack);
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "DTLS ACK was not delivered"
            );
            thread::sleep(Duration::from_millis(1));
        }
        while started.elapsed() < Duration::from_secs(3) {
            let _ = receive(&mut controller);
            let _ = receive(&mut follower);
            thread::sleep(Duration::from_millis(2));
        }
        let append = protocol::encode(&Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: Some(Entry {
                index: 1,
                term: 1,
                command: Frame::from_static(b"command"),
            }),
        })
        .unwrap();
        let cipher = follower.group.as_mut().unwrap().cipher.as_mut().unwrap();
        let now = security::clock().unwrap();
        for frame in [&ack, &append] {
            let packet = cipher.seal(frame, now).unwrap();
            follower
                .udp
                .socket()
                .send_to(&packet, controller.local)
                .unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let received = receive(&mut controller);
            if let Some(packet) = received.first() {
                assert_eq!(received.len(), 1);
                assert_eq!(packet.bytes, append);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "encrypted multicast append was not delivered"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_wrong_pin_cannot_receive_a_group_key() {
        let dir = tempfile::tempdir().unwrap();
        let (mut controller, mut follower) = pair(dir.path(), true);
        groups(&mut controller, &mut follower);
        let deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < deadline {
            assert_eq!(receive(&mut controller), Vec::<ReceivedDatagram>::new());
            assert_eq!(receive(&mut follower), Vec::<ReceivedDatagram>::new());
            assert!(follower.group.as_ref().unwrap().cipher.is_none());
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn unicast_session_reauthenticates_after_a_voter_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let (mut left, mut right) = pair(dir.path(), false);
        let left_address = left.local;
        let right_address = right.local;
        let wait_for_pair = |left: &mut DtlsUdp, right: &mut DtlsUdp| {
            let deadline = Instant::now() + SESSION_IDLE * 2 + RETRY_DELAY;
            loop {
                let _ = receive(left);
                let _ = receive(right);
                if left.peers[&right_address]
                    .session
                    .as_ref()
                    .is_some_and(Session::authorized)
                    && right.peers[&left_address]
                        .session
                        .as_ref()
                        .is_some_and(Session::authorized)
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "DTLS peer did not reauthenticate"
                );
                thread::sleep(Duration::from_millis(2));
            }
        };
        wait_for_pair(&mut left, &mut right);
        drop(right);

        let mut right = DtlsUdp::new(
            UdpTransport::bind(right_address).unwrap(),
            right_address,
            &dir.path().join("right.pem"),
            &dir.path().join("right.key"),
            [(left_address, dir.path().join("left.pem"))],
            None,
        )
        .unwrap();
        wait_for_pair(&mut left, &mut right);
        let ping = protocol::encode(&Message::RequestVote {
            term: 2,
            last_log_index: 0,
            last_log_term: 0,
        })
        .unwrap();
        left.try_send(&[Datagram {
            destination: right_address,
            bytes: &ping,
        }])
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            if let Some(packet) = receive(&mut right).first() {
                assert_eq!(packet.source, left_address);
                assert_eq!(packet.bytes, ping);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "reauthenticated UDP vote was not delivered"
            );
            thread::sleep(Duration::from_millis(2));
        }
    }
}
