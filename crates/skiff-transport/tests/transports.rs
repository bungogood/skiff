use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::thread;
use std::time::{Duration, Instant};

use skiff_transport::{
    Datagram, DatagramTransport, Error, SimulatedNetwork, StreamTransport, TcpTransport,
    UdpTransport,
};

#[test]
fn simulated_network_controls_delivery_order_and_truncation() {
    let network = SimulatedNetwork::default();
    let sender_address = localhost(10_001);
    let receiver_address = localhost(10_002);
    let mut sender = network.bind(sender_address).unwrap();
    let mut receiver = network.bind(receiver_address).unwrap();

    sender
        .try_send(&[
            Datagram {
                destination: receiver_address,
                bytes: b"first",
            },
            Datagram {
                destination: receiver_address,
                bytes: b"second",
            },
        ])
        .unwrap();
    let pending = network.pending();
    network.deliver(pending[1].id).unwrap();
    network.deliver(pending[0].id).unwrap();

    let datagrams = receiver.try_receive(2, 5).unwrap();
    assert_eq!(datagrams[0].bytes, b"secon");
    assert!(datagrams[0].truncated);
    assert_eq!(datagrams[1].bytes, b"first");
    assert!(!datagrams[1].truncated);
    assert_eq!(datagrams[0].source, sender_address);
}

#[test]
fn simulated_multicast_fans_out_to_members() {
    let network = SimulatedNetwork::default();
    let sender_address = localhost(10_003);
    let first_address = localhost(10_004);
    let second_address = localhost(10_005);
    let group = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(239, 192, 0, 1)), 9_400);
    let mut sender = network.bind(sender_address).unwrap();
    let mut first = network.bind(first_address).unwrap();
    let mut second = network.bind(second_address).unwrap();
    first.join_multicast(group).unwrap();
    second.join_multicast(group).unwrap();

    sender
        .try_send(&[Datagram {
            destination: group,
            bytes: b"append",
        }])
        .unwrap();
    network.deliver(network.pending()[0].id).unwrap();

    assert_eq!(first.try_receive(1, 64).unwrap()[0].bytes, b"append");
    assert_eq!(second.try_receive(1, 64).unwrap()[0].bytes, b"append");
}

#[test]
fn duplicate_bind_preserves_the_original_endpoint() {
    let network = SimulatedNetwork::default();
    let address = localhost(10_006);
    let mut original = network.bind(address).unwrap();
    assert!(network.bind(address).is_err());
    let mut sender = network.bind(localhost(10_007)).unwrap();
    sender
        .try_send(&[Datagram {
            destination: address,
            bytes: b"still-bound",
        }])
        .unwrap();
    network.deliver(network.pending()[0].id).unwrap();
    assert_eq!(
        original.try_receive(1, 64).unwrap()[0].bytes,
        b"still-bound"
    );
}

#[test]
fn portable_udp_sends_and_receives_datagrams() {
    let mut receiver = UdpTransport::bind(localhost(0)).unwrap();
    let receiver_address = receiver.socket().local_addr().unwrap();
    let mut sender = UdpTransport::bind(localhost(0)).unwrap();
    sender
        .try_send(&[Datagram {
            destination: receiver_address,
            bytes: b"portable",
        }])
        .unwrap();

    let started = Instant::now();
    loop {
        match receiver.try_receive(1, 64) {
            Ok(datagrams) => {
                assert_eq!(datagrams[0].bytes, b"portable");
                break;
            }
            Err(Error::WouldBlock) if started.elapsed() < Duration::from_secs(1) => {
                thread::yield_now();
            }
            result => panic!("unexpected receive result: {result:?}"),
        }
    }
}

#[test]
fn tcp_transport_frames_stream_bytes() {
    let listener = TcpListener::bind(localhost(0)).unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut transport = TcpTransport::from_stream(stream);
        let request = transport.receive_frame(64).unwrap();
        assert_eq!(request, b"request");
        transport.send_frame(b"response").unwrap();
    });

    let mut client = TcpTransport::connect(address).unwrap();
    client.send_frame(b"request").unwrap();
    assert_eq!(client.receive_frame(64).unwrap(), b"response");
    server.join().unwrap();
}

fn localhost(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}
