use std::collections::VecDeque;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use skiff_transport::protocol::MAX_DATAGRAM_BYTES;
use skiff_transport::{Datagram, DatagramTransport, Error, Frame, TcpTransport};

const TIMEOUT: Duration = Duration::from_secs(3);

struct Identity {
    cert: PathBuf,
    key: PathBuf,
}

fn credentials(dir: &Path) -> (PathBuf, Identity, Identity, Identity) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&key).unwrap();
    let root = dir.join("ca.pem");
    fs::write(&root, ca.pem()).unwrap();
    (
        root,
        leaf(dir, "first", &ca, &key),
        leaf(dir, "second", &ca, &key),
        leaf(dir, "third", &ca, &key),
    )
}

fn leaf(dir: &Path, name: &str, ca: &Certificate, ca_key: &KeyPair) -> Identity {
    let mut params = CertificateParams::new(vec!["127.0.0.1".into()]).unwrap();
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ClientAuth,
        ExtendedKeyUsagePurpose::ServerAuth,
    ];
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, ca, ca_key).unwrap();
    let identity = Identity {
        cert: dir.join(format!("{name}.pem")),
        key: dir.join(format!("{name}.key")),
    };
    fs::write(&identity.cert, cert.pem()).unwrap();
    fs::write(&identity.key, key.serialize_pem()).unwrap();
    identity
}

const LOOPBACK: &str = "127.0.0.1:0";

#[test]
fn tls_transfers_framed_data_in_both_directions() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, first, second, _) = credentials(dir.path());
    let first_port = TcpListener::bind(LOOPBACK).unwrap();
    let first_addr = first_port.local_addr().unwrap();
    let mut receiver = TcpTransport::bind_tls(
        LOOPBACK.parse().unwrap(),
        &ca,
        &second.cert,
        &second.key,
        [(first_addr, &first.cert)],
    )
    .unwrap();
    let second_addr = receiver.local_addr();
    drop(first_port);
    let mut sender = TcpTransport::bind_tls(
        first_addr,
        &ca,
        &first.cert,
        &first.key,
        [(second_addr, &second.cert)],
    )
    .unwrap();
    let small = Frame::from_static(b"next frame");
    let expected: Vec<_> = (0..64)
        .map(|index| Frame::from(vec![index; MAX_DATAGRAM_BYTES]))
        .chain([small.clone()])
        .collect();
    let batch: Vec<_> = expected
        .iter()
        .map(|bytes| Datagram {
            destination: second_addr,
            bytes,
        })
        .collect();
    sender.try_send(&batch).unwrap();
    receiver
        .try_send(&[Datagram {
            destination: first_addr,
            bytes: &small,
        }])
        .unwrap();

    let deadline = Instant::now() + TIMEOUT;
    let mut forward = Vec::new();
    let mut reverse = Vec::new();
    while forward.len() < expected.len() || reverse.is_empty() {
        forward.extend(receive(&mut receiver, first_addr));
        reverse.extend(receive(&mut sender, second_addr));
        assert!(Instant::now() < deadline, "TLS frames did not arrive");
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(forward, expected);
    assert_eq!(reverse, [small]);
}

#[test]
fn tls_rejects_a_ca_valid_certificate_for_the_wrong_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, first, second, third) = credentials(dir.path());
    let claimed = TcpListener::bind(LOOPBACK).unwrap();
    let claimed = claimed.local_addr().unwrap();
    let mut receiver = TcpTransport::bind_tls(
        LOOPBACK.parse().unwrap(),
        &ca,
        &second.cert,
        &second.key,
        [(claimed, &first.cert)],
    )
    .unwrap();
    let address = receiver.local_addr();
    let client = thread::spawn(move || {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_file(ca).unwrap())
            .unwrap();
        #[expect(deprecated, reason = "match the transport's ring provider")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(
                vec![CertificateDer::from_pem_file(third.cert).unwrap()],
                PrivateKeyDer::from_pem_file(third.key).unwrap(),
            )
            .unwrap();
        let connection =
            rustls::ClientConnection::new(Arc::new(config), ServerName::from(address.ip()))
                .unwrap();
        let socket = TcpStream::connect(address).unwrap();
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut stream = rustls::StreamOwned::new(connection, socket);
        let mut frame = b"SKTC".to_vec();
        frame.extend(claimed.port().to_be_bytes());
        frame.extend(b"\0\x01x");
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();
        let error = stream.read_exact(&mut [0]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    });

    let deadline = Instant::now() + TIMEOUT;
    while !client.is_finished() {
        assert_eq!(receive(&mut receiver, claimed), Vec::<Frame>::new());
        assert!(
            Instant::now() < deadline,
            "receiver did not close the unauthorized connection"
        );
        thread::sleep(Duration::from_millis(1));
    }
    client.join().unwrap();
    assert_eq!(receive(&mut receiver, claimed), Vec::<Frame>::new());
}

fn receive(transport: &mut TcpTransport, peer: SocketAddr) -> Vec<Frame> {
    let mut frames = VecDeque::new();
    match transport.try_receive(4, &mut frames) {
        Ok(()) => frames
            .into_iter()
            .map(|frame| {
                assert_eq!(frame.source, peer);
                assert!(!frame.truncated);
                frame.bytes
            })
            .collect(),
        Err(Error::WouldBlock) => Vec::new(),
        Err(error) => panic!("TCP receive failed: {error}"),
    }
}
