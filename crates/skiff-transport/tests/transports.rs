use std::collections::VecDeque;
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream, UdpSocket};
use std::thread;
use std::time::{Duration, Instant};

use skiff_core::{LogPosition, Message};
use skiff_transport::protocol::{MAX_DATAGRAM_BYTES, encode};
use skiff_transport::{
    Datagram, DatagramTransport, Error, Frame, ReceivedDatagram, SendProgress, SimulatedNetwork,
    TcpTransport, UdpTransport,
};

#[test]
fn tcp_retains_frames_across_partial_reads_and_reconnects() {
    let source = localhost(19_301);
    let mut receiver = TcpTransport::bind(localhost(0), [source]).unwrap();
    let mut stream = TcpStream::connect(receiver.local_addr()).unwrap();
    let mut batch = VecDeque::new();
    stream.write_all(b"SK").unwrap();
    assert!(receiver.try_receive(4, &mut batch).is_err());
    stream.write_all(b"TC").unwrap();
    stream.write_all(&source.port().to_be_bytes()).unwrap();
    stream.write_all(b"\0\x05ab").unwrap();
    assert!(receiver.try_receive(4, &mut batch).is_err());
    stream.write_all(b"cde\0\x01f").unwrap();
    let [first, second] = wait_for_tcp(&mut receiver, 2).try_into().unwrap();
    assert_eq!(
        first.bytes.as_ref().as_ptr_range().end,
        second.bytes.as_ptr()
    );

    // Force a buffer refill while both slices remain in use.
    let large = [0x42; MAX_DATAGRAM_BYTES];
    let length = u16::try_from(large.len()).unwrap();
    let frames = (16 * 1024_usize).div_ceil(large.len());
    for _ in 0..frames {
        stream.write_all(&length.to_be_bytes()).unwrap();
        stream.write_all(&large).unwrap();
    }
    for refill in wait_for_tcp(&mut receiver, frames) {
        assert_eq!(refill.bytes.as_ref(), large);
    }

    stream.write_all(b"\0\x06pa").unwrap();
    drop(stream);
    let mut stream = TcpStream::connect(receiver.local_addr()).unwrap();
    stream.write_all(b"SKTC").unwrap();
    stream.write_all(&source.port().to_be_bytes()).unwrap();
    stream.write_all(b"\0\x01g").unwrap();
    let [reconnected] = wait_for_tcp(&mut receiver, 1).try_into().unwrap();
    for (datagram, expected) in [
        (first, b"abcde".as_slice()),
        (second, b"f"),
        (reconnected, b"g"),
    ] {
        assert_eq!(datagram.source, source);
        assert_eq!(datagram.bytes.as_ref(), expected);
    }
}

#[test]
fn tcp_delivers_frames_to_a_healthy_peer_with_another_peer_offline() {
    let sender_port = TcpListener::bind(localhost(0)).unwrap();
    let address = sender_port.local_addr().unwrap();
    let offline_port = TcpListener::bind(localhost(0)).unwrap();
    let offline = offline_port.local_addr().unwrap();
    let mut receiver = TcpTransport::bind(localhost(0), [address]).unwrap();
    let destination = receiver.local_addr();
    drop(sender_port);
    drop(offline_port);
    let mut sender = TcpTransport::bind(address, [offline, destination]).unwrap();
    let frame = Frame::copy_from_slice(b"command");
    assert_eq!(
        sender
            .try_send(&[
                Datagram {
                    destination: offline,
                    bytes: &frame
                },
                Datagram {
                    destination,
                    bytes: &frame
                },
            ])
            .unwrap(),
        SendProgress::Queued(2)
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut batch = VecDeque::new();
    loop {
        let _ = sender.try_receive(4, &mut batch);
        if receiver.try_receive(4, &mut batch).is_ok() {
            assert_eq!(batch[0].source, address);
            assert_eq!(batch[0].bytes, frame);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "healthy TCP peer did not get its frame"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

fn wait_for_tcp(receiver: &mut TcpTransport, count: usize) -> Vec<ReceivedDatagram> {
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut frames = Vec::new();
    let mut batch = VecDeque::new();
    while frames.len() < count {
        match receiver.try_receive(count, &mut batch) {
            Ok(_) => frames.extend(batch.drain(..)),
            Err(Error::WouldBlock) => thread::sleep(Duration::from_millis(1)),
            Err(error) => panic!("TCP receive failed: {error}"),
        }
        assert!(Instant::now() < deadline, "TCP frames did not arrive");
    }
    frames
}

#[test]
fn simulated_network_drops_oversized_datagrams_before_delivery() {
    let network = SimulatedNetwork::default();
    let sender_address = localhost(10_001);
    let receiver_address = localhost(10_002);
    let mut sender = network.bind(sender_address).unwrap();
    let mut receiver = network.bind(receiver_address).unwrap();
    let first = Frame::copy_from_slice(b"first");
    let second = Frame::from(vec![b's'; MAX_DATAGRAM_BYTES + 1]);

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

    let mut datagrams = VecDeque::new();
    assert_eq!(
        receiver.try_receive(1, &mut datagrams).unwrap().oversized,
        1
    );
    assert_eq!(datagrams, []);
    assert_eq!(
        receiver.try_receive(1, &mut datagrams).unwrap().oversized,
        0
    );
    assert_eq!(datagrams[0].bytes.as_ref(), b"first");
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

    let mut batch = VecDeque::new();
    first.try_receive(1, &mut batch).unwrap();
    let first_frame = batch.pop_front().unwrap().bytes;
    second.try_receive(1, &mut batch).unwrap();
    let second_frame = batch.pop_front().unwrap().bytes;
    assert_eq!(first_frame.as_ref(), b"append");
    assert_eq!(second_frame.as_ref(), b"append");
    assert_eq!(first_frame.as_ref().as_ptr(), append.as_ref().as_ptr());
    assert_eq!(second_frame.as_ref().as_ptr(), append.as_ref().as_ptr());
}

#[test]
fn snapshot_offers_use_the_directed_path_only() {
    let network = SimulatedNetwork::default();
    let mut sender = network.bind(localhost(10_003)).unwrap();
    let destination = localhost(10_004);
    let group = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(239, 192, 0, 1)), 9_400);
    let offer = encode(&Message::SnapshotOffer {
        term: 12,
        position: LogPosition {
            index: 50,
            term: 10,
        },
    })
    .unwrap();
    let directed = Datagram {
        destination,
        bytes: &offer,
    };
    let multicast = Datagram {
        destination: group,
        bytes: &offer,
    };
    assert_eq!(
        sender.try_send(&[directed, multicast]).unwrap(),
        SendProgress::Sent(1)
    );
    assert!(matches!(
        sender.try_send(&[multicast]),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(network.pending()[0].destination, destination);

    let mut udp = UdpTransport::bind(localhost(0)).unwrap();
    assert!(matches!(
        udp.try_send(&[multicast]),
        Err(Error::InvalidInput(_))
    ));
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
    let mut batch = VecDeque::new();
    original.try_receive(1, &mut batch).unwrap();
    assert_eq!(batch[0].bytes.as_ref(), b"still-bound");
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
    let mut datagrams = VecDeque::new();
    loop {
        match receiver.try_receive(1, &mut datagrams) {
            Ok(_) => {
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
fn udp_reports_only_the_oversized_datagram_and_keeps_the_rest_sendable() {
    let first = UdpSocket::bind(localhost(0)).unwrap();
    let last = UdpSocket::bind(localhost(0)).unwrap();
    for socket in [&first, &last] {
        socket
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
    }
    let mut sender = UdpTransport::bind(localhost(0)).unwrap();
    let payload = Frame::from_static(b"okay");
    // Larger than IPv4 can represent, including on loopback with a large MTU.
    let oversized = Frame::from(vec![0; 65_536]);
    let batch = [
        Datagram {
            destination: first.local_addr().unwrap(),
            bytes: &payload,
        },
        Datagram {
            destination: first.local_addr().unwrap(),
            bytes: &oversized,
        },
        Datagram {
            destination: last.local_addr().unwrap(),
            bytes: &payload,
        },
    ];
    assert_eq!(sender.try_send(&batch).unwrap(), SendProgress::Sent(1));
    assert_eq!(
        sender.try_send(&batch[1..]).unwrap(),
        SendProgress::MtuExceeded
    );
    assert_eq!(sender.try_send(&batch[2..]).unwrap(), SendProgress::Sent(1));

    let mut buffer = [0; 4];
    for socket in [first, last] {
        assert_eq!(socket.recv(&mut buffer).unwrap(), payload.len());
        assert_eq!(&buffer, payload.as_ref());
    }
}

#[test]
fn udp_batches_keep_order_and_count_oversized_datagrams_across_polls() {
    let mut sender = UdpTransport::bind(localhost(0)).unwrap();
    let source = sender.socket().local_addr().unwrap();
    let mut receivers = [
        UdpTransport::bind(localhost(0)).unwrap(),
        UdpTransport::bind(localhost(0)).unwrap(),
    ];
    let destinations = receivers
        .each_ref()
        .map(|r| r.socket().local_addr().unwrap());
    let frames: Vec<_> = (0u8..80)
        .map(|index| {
            let length = if index % 3 == 0 {
                MAX_DATAGRAM_BYTES + 2
            } else {
                4
            };
            Frame::from(vec![index; length])
        })
        .collect();
    let datagrams: Vec<_> = frames
        .iter()
        .enumerate()
        .map(|(index, bytes)| Datagram {
            destination: destinations[index % 2],
            bytes,
        })
        .collect();
    assert_eq!(
        sender.try_send(&datagrams).unwrap(),
        SendProgress::Sent(datagrams.len())
    );

    for (receiver_index, receiver) in receivers.iter_mut().enumerate() {
        let started = Instant::now();
        let mut received = Vec::new();
        let mut batch = VecDeque::new();
        let mut oversized = 0;
        let limit = [7, 35][receiver_index];
        while received.len() + oversized < 40 {
            match receiver.try_receive(limit, &mut batch) {
                Ok(progress) => {
                    assert!(batch.len() + progress.oversized <= limit);
                    oversized += progress.oversized;
                    received.extend(batch.drain(..));
                }
                Err(Error::WouldBlock) if started.elapsed() < Duration::from_secs(1) => {
                    thread::yield_now();
                }
                result => panic!("unexpected receive result: {result:?}"),
            }
        }
        let expected = frames.iter().skip(receiver_index).step_by(2);
        assert_eq!(
            oversized,
            expected
                .clone()
                .filter(|frame| frame.len() > MAX_DATAGRAM_BYTES)
                .count()
        );
        let complete = expected.filter(|frame| frame.len() <= MAX_DATAGRAM_BYTES);
        assert!(received.iter().map(|datagram| &datagram.bytes).eq(complete));
        for datagram in received {
            assert_eq!(datagram.source, source);
        }
        let Err(Error::WouldBlock) = receiver.try_receive(limit, &mut batch) else {
            panic!("expected the receive queue to be empty");
        };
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
        .socket()
        .leave_multicast_v4(group.ip(), &Ipv4Addr::LOCALHOST)
        .unwrap();
}

fn localhost(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}
