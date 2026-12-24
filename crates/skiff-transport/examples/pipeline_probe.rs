//! Isolated costs of command generation, append codec, and follower processing.

use std::collections::VecDeque;
use std::hint::black_box;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use skiff_core::{Effect, Entry, Event, HardState, Message, Node, NodeId};
use skiff_storage::{Config, FileStorage, Storage, WalCompression, wal_record_bytes};
use skiff_transport::protocol::{AppendBatch, MAX_DATAGRAM_BYTES, decode_packet};
use skiff_transport::{Datagram, DatagramTransport, Error, Frame, UdpTransport};
use socket2::{Domain, Protocol, SockRef, Socket, Type};

const COMMAND_BYTES: usize = 256;
const ENTRIES: u64 = 16_384;
const GROUP: u64 = 256;
const SOCKET_BATCH: usize = 16;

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

fn start_follower(id: NodeId) -> Node {
    let mut node = Node::new(id, [1, 5 - id]).expect("valid peers");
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
    node
}

fn accept(node: &mut Node, message: Message, sync: impl FnOnce(Entry) -> Option<u64>) {
    let (revision, entry) = node
        .accept_next_append(1, message)
        .expect("in-order append");
    if let Some(through) = sync(entry) {
        let effects = node.step(Event::LogDurable { revision, through });
        complete_apply(node, effects);
    }
}

fn mock_sync(entry: Entry) -> Option<u64> {
    let through = entry.index;
    black_box(entry);
    (through % GROUP == 0).then_some(through)
}

fn finish_follower(mut node: Node) {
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

fn follower(messages: impl IntoIterator<Item = Message>) {
    let mut node = start_follower(2);
    for message in messages {
        accept(&mut node, message, mock_sync);
    }
    finish_follower(node);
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

struct SocketTrial {
    sender: UdpTransport,
    receivers: Vec<UdpTransport>,
    destination: SocketAddr,
}

impl SocketTrial {
    fn unicast() -> Self {
        let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let sender = UdpTransport::bind(bind).expect("bind loopback sender");
        let receiver = UdpTransport::bind(bind).expect("bind loopback receiver");
        let destination = receiver
            .socket()
            .local_addr()
            .expect("get loopback address");
        Self {
            sender,
            receivers: vec![receiver],
            destination,
        }
    }

    fn multicast() -> Self {
        let interface = Ipv4Addr::LOCALHOST;
        let group = Ipv4Addr::new(239, 192, 0, 30);
        let sender = UdpTransport::bind(SocketAddr::from((interface, 0))).expect("bind sender");
        SockRef::from(sender.socket())
            .set_multicast_if_v4(&interface)
            .expect("use loopback only");
        sender
            .socket()
            .set_multicast_loop_v4(true)
            .expect("enable loopback");
        sender
            .socket()
            .set_multicast_ttl_v4(1)
            .expect("set multicast TTL");
        let mut port = 0;
        let receivers = (0..2)
            .map(|_| {
                let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
                    .expect("open receiver socket");
                socket
                    .set_reuse_address(true)
                    .expect("reuse multicast port");
                #[cfg(target_os = "macos")]
                socket
                    .set_reuse_port(true)
                    .expect("reuse multicast port on macOS");
                socket
                    .bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())
                    .expect("bind group listener");
                let transport =
                    UdpTransport::from_socket(socket.into()).expect("configure receiver");
                port = transport
                    .socket()
                    .local_addr()
                    .expect("get loopback port")
                    .port();
                transport
                    .join_multicast_v4(group, interface)
                    .expect("join loopback group");
                transport
            })
            .collect();
        Self {
            sender,
            receivers,
            destination: SocketAddr::from((group, port)),
        }
    }

    fn run(&mut self, datagrams: &[Datagram<'_>], mut sync: impl FnMut(Entry) -> Option<u64>) {
        let mut nodes = (2..)
            .take(self.receivers.len())
            .map(start_follower)
            .collect::<Vec<_>>();
        let mut inbound = VecDeque::with_capacity(SOCKET_BATCH);
        for batch in datagrams.chunks(SOCKET_BATCH) {
            assert_eq!(
                self.sender.try_send(batch).expect("send loopback batch"),
                batch.len()
            );
            for (socket, node) in self.receivers.iter_mut().zip(&mut nodes) {
                receive_batch(socket, node, &mut inbound, batch.len(), &mut sync);
            }
        }
        nodes.into_iter().for_each(finish_follower);
    }

    fn run_parallel<S: FnMut(Entry) -> Option<u64> + Send>(
        &mut self,
        datagrams: &[Datagram<'_>],
        syncs: Vec<S>,
    ) {
        assert_eq!(syncs.len(), self.receivers.len());
        thread::scope(|scope| {
            let mut workers = Vec::new();
            for (id, (socket, mut sync)) in (2..).zip(self.receivers.iter_mut().zip(syncs)) {
                let (submit, batches) = mpsc::sync_channel(0);
                let (complete, completions) = mpsc::sync_channel(0);
                scope.spawn(move || {
                    let mut node = start_follower(id);
                    let mut inbound = VecDeque::with_capacity(SOCKET_BATCH);
                    for count in batches {
                        receive_batch(socket, &mut node, &mut inbound, count, &mut sync);
                        if complete.send(()).is_err() {
                            return;
                        }
                    }
                    finish_follower(node);
                });
                workers.push((submit, completions));
            }
            for batch in datagrams.chunks(SOCKET_BATCH) {
                assert_eq!(
                    self.sender.try_send(batch).expect("send loopback batch"),
                    batch.len()
                );
                for (submit, _) in &workers {
                    submit.send(batch.len()).expect("submit batch to follower");
                }
                for (_, complete) in &workers {
                    complete.recv().expect("receive follower batch completion");
                }
            }
        });
    }
}

fn receive_batch(
    socket: &mut UdpTransport,
    node: &mut Node,
    inbound: &mut VecDeque<skiff_transport::ReceivedDatagram>,
    mut remaining: usize,
    mut sync: impl FnMut(Entry) -> Option<u64>,
) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while remaining != 0 {
        match socket.try_receive_into(remaining, MAX_DATAGRAM_BYTES, inbound) {
            Ok(()) if !inbound.is_empty() => {
                remaining -= inbound.len();
                for packet in inbound.drain(..) {
                    assert!(!packet.truncated);
                    for message in frame_messages(packet.bytes) {
                        accept(node, message, &mut sync);
                    }
                }
            }
            Ok(()) | Err(Error::WouldBlock) => {
                assert!(Instant::now() < deadline, "loopback batch did not arrive");
                thread::yield_now();
            }
            Err(error) => panic!("receive loopback batch: {error}"),
        }
    }
}

#[derive(Default)]
struct WalTiming {
    append: Duration,
    sync: Duration,
    groups: u32,
}

fn wal_sync<'a>(
    storage: &'a mut FileStorage,
    timing: &'a mut WalTiming,
    target_bytes: u64,
) -> impl FnMut(Entry) -> Option<u64> + 'a {
    let mut batch = Vec::new();
    let mut bytes = 0;
    move |entry: Entry| {
        let through = entry.index;
        bytes += u64::from(wal_record_bytes(entry.command.len()).expect("valid WAL record"));
        batch.push(entry);
        if bytes < target_bytes && through != ENTRIES {
            return None;
        }
        let start = Instant::now();
        storage.append_log(&batch).expect("append WAL group");
        timing.append += start.elapsed();
        let start = Instant::now();
        let durable = storage.sync_log().expect("sync WAL group");
        timing.sync += start.elapsed();
        assert_eq!(durable, through);
        timing.groups += 1;
        batch.clear();
        bytes = 0;
        Some(durable)
    }
}

fn measure_wal(
    directory: &Path,
    sockets: &mut SocketTrial,
    datagrams: &[Datagram<'_>],
    target_bytes: u64,
) {
    let mut samples = Vec::new();
    let replicas = sockets.receivers.len();
    for _ in 0..5 {
        let directories = (0..replicas)
            .map(|_| tempfile::tempdir_in(directory).expect("create WAL directory"))
            .collect::<Vec<_>>();
        let mut storages = directories
            .iter()
            .map(|path| {
                let mut storage = FileStorage::open_with_compression(
                    path.path(),
                    Config::default(),
                    WalCompression::Lz4,
                )
                .expect("create WAL");
                storage
                    .persist_hard_state(HardState {
                        current_term: 1,
                        voted_for: None,
                    })
                    .expect("persist benchmark leader term");
                storage
            })
            .collect::<Vec<_>>();
        let mut times = (0..replicas)
            .map(|_| WalTiming::default())
            .collect::<Vec<_>>();
        let start = Instant::now();
        if replicas == 1 {
            sockets.run(
                datagrams,
                wal_sync(&mut storages[0], &mut times[0], target_bytes),
            );
        } else {
            let syncs = storages
                .iter_mut()
                .zip(&mut times)
                .map(|(storage, timing)| wal_sync(storage, timing, target_bytes))
                .collect();
            sockets.run_parallel(datagrams, syncs);
        }
        samples.push((start.elapsed(), times));
        drop(storages);
        for (id, path) in (2..).zip(directories) {
            let reopened = FileStorage::open(path.path(), Config::default()).expect("reopen WAL");
            let follower = reopened.recover_node(id, [1, 5 - id]).expect("recover WAL");
            assert_eq!(follower.durable_index(), ENTRIES);
        }
    }
    samples.sort_unstable_by_key(|(elapsed, _)| *elapsed);
    let (elapsed, times) = &samples[samples.len() / 2];
    let seconds = elapsed.as_secs_f64();
    let bytes = u32::try_from(ENTRIES).expect("bounded corpus")
        * u32::try_from(COMMAND_BYTES).expect("bounded command");
    println!(
        "LZ4 UDP + {replicas} follower(s) (prebuilt frames, real LZ4 WAL): {:.1} user MB/s \
         (group target={target_bytes} logical WAL bytes, median of {} short trials, {seconds:.3} s)",
        f64::from(bytes) / seconds / 1e6,
        samples.len(),
    );
    for (voter, timing) in times.iter().enumerate() {
        println!(
            "  follower {}: {} groups, append mean {:.3} ms, sync mean {:.3} ms",
            voter + 2,
            timing.groups,
            timing.append.as_secs_f64() * 1e3 / f64::from(timing.groups),
            timing.sync.as_secs_f64() * 1e3 / f64::from(timing.groups),
        );
    }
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
    let mut args = std::env::args_os().skip(1);
    let seconds = args.next().map_or(3, |value| {
        value
            .to_str()
            .expect("seconds")
            .parse::<u64>()
            .expect("seconds")
    });
    let wal_directory = args.next();
    assert!(
        args.next().is_none(),
        "usage: pipeline_probe [seconds] [WAL_DIRECTORY]"
    );
    assert!(seconds > 0);
    let minimum = Duration::from_secs(seconds);
    let corpus = commands();
    measure("generation only", minimum, || {
        black_box(commands());
    });
    measure("follower core + no-op apply (mock WAL)", minimum, || {
        follower((1..=ENTRIES).map(|index| append(&corpus, index)));
    });
    let mut unicast = SocketTrial::unicast();
    let mut multicast = SocketTrial::multicast();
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
        for (name, sockets) in [
            ("UDP unicast + one follower", &mut unicast),
            ("UDP multicast + two followers", &mut multicast),
        ] {
            let datagrams = packets
                .iter()
                .map(|(bytes, _)| Datagram {
                    destination: sockets.destination,
                    bytes,
                })
                .collect::<Vec<_>>();
            measure(
                &format!("{codec} {name} (prebuilt frames, mock WAL)"),
                minimum,
                || {
                    sockets.run(&datagrams, mock_sync);
                },
            );
            if compress && sockets.receivers.len() == 2 {
                measure(
                    "LZ4 UDP multicast + two concurrent followers (prebuilt frames, mock WAL)",
                    minimum,
                    || sockets.run_parallel(&datagrams, vec![mock_sync; 2]),
                );
            }
            if compress && let Some(directory) = &wal_directory {
                for target_bytes in [64 * 1024, 256 * 1024, 1024 * 1024] {
                    measure_wal(Path::new(directory), sockets, &datagrams, target_bytes);
                }
            }
        }
    }
}
