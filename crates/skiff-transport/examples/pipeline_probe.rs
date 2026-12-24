//! Isolated costs of command generation, append codec, and follower processing.

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use skiff_core::{Effect, Entry, Event, HardState, LogRevision, Message, Node};
use skiff_transport::Frame;
use skiff_transport::protocol::{AppendBatch, decode_packet};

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

fn follower(commands: &Bytes) {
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
    for index in 1..=ENTRIES {
        black_box(
            node.accept_next_append(1, append(commands, index))
                .expect("in-order append"),
        );
        if index % GROUP == 0 {
            let effects = node.step(Event::LogDurable {
                revision: LogRevision::INITIAL,
                through: index,
            });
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
    for (encoder, decoder, compress) in [
        ("plain encode", "plain decode", false),
        ("LZ4 encode", "LZ4 decode", true),
    ] {
        let packets = encode(&corpus, compress);
        println!(
            "{encoder} corpus: {} packets, {} wire bytes",
            packets.len(),
            packets.iter().map(|(frame, _)| frame.len()).sum::<usize>()
        );
        measure(encoder, minimum, || {
            black_box(encode(&corpus, compress));
        });
        measure(decoder, minimum, || decode(&packets));
    }
    measure(
        "follower core + no-op apply (synthetic durability)",
        minimum,
        || follower(&corpus),
    );
}
