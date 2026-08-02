use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::thread;
use std::time::{Duration, Instant};

use skiff_transport::{Datagram, DatagramTransport, Error, Frame, SimulatedNetwork, UdpTransport};

#[test]
fn simulated_network_controls_delivery_order_and_truncation() {
    let network = SimulatedNetwork::default();
    let sender_address = localhost(10_001);
    let receiver_address = localhost(10_002);
    let mut sender = network.bind(sender_address).unwrap();
    let mut receiver = network.bind(receiver_address).unwrap();
    let first = Frame::copy_from_slice(b"first");
    let second = Frame::copy_from_slice(b"second");

    sender
        .try_send(&[
            Datagram {
                destination: receiver_address,
                bytes: &first,
            },
            Datagram {
                destination: receiver_address,
                bytes: &second,
            },
        ])
        .unwrap();
    let pending = network.pending();
    network.deliver(pending[1].id).unwrap();
    network.deliver(pending[0].id).unwrap();

    let datagrams = receiver.try_receive(2, 5).unwrap();
    assert_eq!(datagrams[0].bytes.as_ref(), b"secon");
    assert!(datagrams[0].truncated);
    assert_eq!(datagrams[1].bytes.as_ref(), b"first");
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
    let append = Frame::copy_from_slice(b"append");
    first.join_multicast(group).unwrap();
    second.join_multicast(group).unwrap();

    sender
        .try_send(&[Datagram {
            destination: group,
            bytes: &append,
        }])
        .unwrap();
    network.deliver(network.pending()[0].id).unwrap();

    let first_frame = first.try_receive(1, 64).unwrap().remove(0).bytes;
    let second_frame = second.try_receive(1, 64).unwrap().remove(0).bytes;
    assert_eq!(first_frame.as_ref(), b"append");
    assert_eq!(second_frame.as_ref(), b"append");
    assert_eq!(first_frame.as_ref().as_ptr(), append.as_ref().as_ptr());
    assert_eq!(second_frame.as_ref().as_ptr(), append.as_ref().as_ptr());
}

#[test]
fn duplicate_bind_preserves_the_original_endpoint() {
    let network = SimulatedNetwork::default();
    let address = localhost(10_006);
    let mut original = network.bind(address).unwrap();
    assert!(network.bind(address).is_err());
    let mut sender = network.bind(localhost(10_007)).unwrap();
    let still_bound = Frame::copy_from_slice(b"still-bound");
    sender
        .try_send(&[Datagram {
            destination: address,
            bytes: &still_bound,
        }])
        .unwrap();
    network.deliver(network.pending()[0].id).unwrap();
    assert_eq!(
        original.try_receive(1, 64).unwrap()[0].bytes.as_ref(),
        b"still-bound"
    );
}

#[test]
fn portable_udp_sends_and_receives_datagrams() {
    let mut receiver = UdpTransport::bind(localhost(0)).unwrap();
    let receiver_address = receiver.socket().local_addr().unwrap();
    let mut sender = UdpTransport::bind(localhost(0)).unwrap();
    let portable = Frame::copy_from_slice(b"portable");
    sender
        .try_send(&[Datagram {
            destination: receiver_address,
            bytes: &portable,
        }])
        .unwrap();

    let started = Instant::now();
    loop {
        match receiver.try_receive(1, 64) {
            Ok(datagrams) => {
                assert_eq!(datagrams[0].bytes.as_ref(), b"portable");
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
fn multicast_transport_rejects_nonportable_listeners_and_groups() {
    let group = SocketAddrV4::new(Ipv4Addr::new(239, 192, 0, 1), 9_400);
    let interface = Ipv4Addr::LOCALHOST;

    assert!(UdpTransport::bind_multicast_v4(localhost(9_400), group, interface).is_err());
    assert!(
        UdpTransport::bind_multicast_v4("0.0.0.0:9401".parse().unwrap(), group, interface).is_err()
    );
    assert!(
        UdpTransport::bind_multicast_v4(
            "0.0.0.0:9400".parse().unwrap(),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9_400),
            interface
        )
        .is_err()
    );
    assert!(
        UdpTransport::bind_multicast_v4(
            "0.0.0.0:9400".parse().unwrap(),
            group,
            Ipv4Addr::UNSPECIFIED
        )
        .is_err()
    );
}

#[test]
fn multicast_transport_configures_local_scope_without_loopback() {
    let reservation = UdpSocket::bind(localhost(0)).unwrap();
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    let group = SocketAddrV4::new(Ipv4Addr::new(239, 192, 0, 1), port);

    let transport = UdpTransport::bind_multicast_v4(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port),
        group,
        Ipv4Addr::LOCALHOST,
    )
    .unwrap();

    assert_eq!(transport.socket().multicast_ttl_v4().unwrap(), 1);
    assert!(!transport.socket().multicast_loop_v4().unwrap());
    transport
        .leave_multicast_v4(*group.ip(), Ipv4Addr::LOCALHOST)
        .unwrap();
}

fn localhost(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}
