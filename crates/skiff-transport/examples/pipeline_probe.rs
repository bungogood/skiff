//! Isolated costs of command generation, append codec, and follower processing.

use std::collections::VecDeque;
use std::hint::black_box;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use skiff_core::{Effect, Entry, Event, HardState, Message, Node};
use skiff_transport::protocol::{AppendBatch, MAX_DATAGRAM_BYTES, decode_packet};
use skiff_transport::{Datagram, DatagramTransport, Error, Frame, UdpTransport};

const COMMAND_BYTES: usize = 256;
const ENTRIES: u64 = 16_384;
const GROUP: u64 = 256;

fn commands() -> Bytes {
    let mut bytes =
        BytesMut::with_capacity(usize::try_from(ENTRIES).expect("bounded corpus") * COMMAND_BYTES);
    for index in 1..=ENTRIES {
        for word in 0..32 {
            bytes.put_u64_le(index.rotate_left(word * 11));
        }
    }
    bytes.freeze()
}

fn append(commands: &Bytes, index: u64) -> Message {
    let offset = (usize::try_from(index).expect("bounded corpus") - 1) * COMMAND_BYTES;
    Message::AppendEntries {
        term: 1,
        prev_log_index: index - 1,
        prev_log_term: u64::from(index > 1),
        leader_commit: (index - 1) / GROUP * GROUP,
        entry: Some(Entry {
            index,
            term: 1,
            command: commands.slice(offset..offset + COMMAND_BYTES),
        }),
    }
}

fn encode(commands: &Bytes, compress: bool) -> Vec<(Frame, usize)> {
    let mut packets = Vec::new();
    let new_batch = |message| {
        let batch = AppendBatch::new(message).expect("valid append");
        if compress {
            batch.with_compression()
        } else {
            batch
        }
    };
    let mut batch = new_batch(append(commands, 1));
    for index in 2..=ENTRIES {
        let message = append(commands, index);
        if !batch.try_push(&message) {
            packets.extend(batch.finish());
            batch = new_batch(message);
        }
    }
    packets.extend(batch.finish());
    packets
}

fn decode(packets: &[(Frame, usize)]) {
    let mut index = 0;
    for (frame, count) in packets {
        let (first, rest) = decode_packet(frame.clone()).expect("valid frame");
        let previous = index;
        for message in std::iter::once(first).chain(rest) {
            index += 1;
            let Message::AppendEntries {
                entry: Some(entry), ..
            } = message
            else {
                panic!("expected append");
            };
            assert_eq!(entry.index, index);
            black_box(entry.command);
        }
        assert_eq!(index - previous, *count as u64);
    }
    assert_eq!(index, ENTRIES);
}

fn complete_apply(node: &mut Node, effects: Vec<Effect>) {
    for effect in effects {
        if let Effect::Apply(entries) = effect {
            let through = entries.last().expect("nonempty application batch").index;
            black_box(entries);
            black_box(node.step(Event::ApplicationCompleted(through)));
        }
    }
}

fn follower(messages: impl IntoIterator<Item = Message>) {
    let mut node = Node::new(2, [1, 3]).expect("valid peers");
    let _ = node.step(Event::Received {
        from: 1,
        message: Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entry: None,
        },
    });
    let _ = node.step(Event::HardStatePersisted(HardState {
        current_term: 1,
        voted_for: None,
    }));
    for message in messages {
        let (revision, entry) = node
            .accept_next_append(1, message)
            .expect("in-order append");
        let through = entry.index;
        black_box(entry);
        if through % GROUP == 0 {
            let effects = node.step(Event::LogDurable { revision, through });
            complete_apply(&mut node, effects);
        }
    }
    let effects = node.step(Event::Received {
        from: 1,
        message: Message::AppendEntries {
            term: 1,
            prev_log_index: ENTRIES,
            prev_log_term: 1,
            leader_commit: ENTRIES,
            entry: None,
        },
    });
    complete_apply(&mut node, effects);
    assert_eq!(node.applied_index(), ENTRIES);
}

fn decode_messages(packets: &[(Frame, usize)]) -> impl Iterator<Item = Message> + '_ {
    packets
        .iter()
        .flat_map(|(frame, _)| frame_messages(frame.clone()))
}

fn frame_messages(frame: Frame) -> impl Iterator<Item = Message> {
    let (first, rest) = decode_packet(frame).expect("valid frame");
    std::iter::once(first).chain(rest)
}

fn udp_follower(
    sender: &mut UdpTransport,
    receiver: &mut UdpTransport,
    datagrams: &[Datagram<'_>],
) {
    const BATCH: usize = 16;
    let mut outbound = datagrams.chunks(BATCH);
    let mut inbound = VecDeque::with_capacity(BATCH);
    let mut in_flight = 0;
    let mut deadline = Instant::now();
    let frames = std::iter::from_fn(|| {
        if inbound.is_empty() {
            if in_flight == 0 {
                let ready = outbound.next()?;
                assert_eq!(
                    sender.try_send(ready).expect("send loopback batch"),
                    ready.len()
                );
                in_flight = ready.len();
                deadline = Instant::now() + Duration::from_secs(1);
            }
            loop {
                match receiver.try_receive_into(in_flight, MAX_DATAGRAM_BYTES, &mut inbound) {
                    Ok(()) if !inbound.is_empty() => break,
                    Ok(()) | Err(Error::WouldBlock) => {
                        assert!(Instant::now() < deadline, "loopback batch did not arrive");
                        std::thread::yield_now();
                    }
                    Err(error) => panic!("receive loopback batch: {error}"),
                }
            }
            in_flight -= inbound.len();
        }
        let packet = inbound.pop_front()?;
        assert!(!packet.truncated);
        Some(packet.bytes)
    });
    follower(frames.flat_map(frame_messages));
}

fn measure(label: &str, minimum: Duration, mut run: impl FnMut()) {
    let start = Instant::now();
    let mut iterations = 0_u32;
    while start.elapsed() < minimum {
        run();
        iterations += 1;
    }
    let seconds = start.elapsed().as_secs_f64();
    let entries = u64::from(iterations) * ENTRIES;
    #[allow(clippy::cast_precision_loss)]
    let rate = entries as f64 / seconds;
    println!(
        "{label}: {rate:.0} commands/s, {:.1} user MB/s ({seconds:.3} s)",
        rate * f64::from(u32::try_from(COMMAND_BYTES).expect("bounded command")) / 1e6
    );
}

fn main() {
    let seconds = std::env::args()
        .nth(1)
        .map_or(3, |value| value.parse::<u64>().expect("seconds"));
    assert!(seconds > 0);
    let minimum = Duration::from_secs(seconds);
    let corpus = commands();
    measure("generation only", minimum, || {
        black_box(commands());
    });
    measure("follower core + no-op apply (mock WAL)", minimum, || {
        follower((1..=ENTRIES).map(|index| append(&corpus, index)));
    });
    let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let mut sender = UdpTransport::bind(bind).expect("bind loopback sender");
    let mut receiver = UdpTransport::bind(bind).expect("bind loopback receiver");
    let destination = receiver
        .socket()
        .local_addr()
        .expect("get loopback address");
    for (codec, compress) in [("plain", false), ("LZ4", true)] {
        let packets = encode(&corpus, compress);
        println!(
            "{codec} corpus: {} packets, {} wire bytes",
            packets.len(),
            packets.iter().map(|(frame, _)| frame.len()).sum::<usize>()
        );
        measure(&format!("{codec} encode"), minimum, || {
            black_box(encode(&corpus, compress));
        });
        measure(&format!("{codec} decode"), minimum, || decode(&packets));
        measure(
            &format!("{codec} decode + follower (mock WAL)"),
            minimum,
            || {
                follower(decode_messages(&packets));
            },
        );
        measure(
            &format!("{codec} encode + decode + follower (mock WAL)"),
            minimum,
            || {
                follower(decode_messages(&encode(&corpus, compress)));
            },
        );
        let datagrams = packets
            .iter()
            .map(|(bytes, _)| Datagram { destination, bytes })
            .collect::<Vec<_>>();
        measure(
            &format!("{codec} loopback UDP + decode + follower (mock WAL)"),
            minimum,
            || udp_follower(&mut sender, &mut receiver, &datagrams),
        );
    }
}
