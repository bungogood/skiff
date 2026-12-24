//! One paced producer, three synced file writers, and three bounded consumers.

use std::fs::File;
use std::io::{Cursor, Seek, SeekFrom};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::{
    BLOCK_RECORDS, CHECKPOINT_ROOM, Offer, ProbeError, cpu_seconds, deadline, decode_block,
    encode_block, get_maximum_output_size, pace, persist_group,
};

const QUEUE_GROUPS: usize = 2;

enum SyncedGroup {
    Encoded(Bytes),
    Decoded(Vec<u8>),
}

struct WriterResult {
    stored_bytes: u64,
    latest_sync: Instant,
    synced_during_offer: u64,
    syncs: Vec<Duration>,
}

pub(super) fn run(
    files: &mut [File],
    corpus: &[u8],
    offer: Offer,
    mode: &str,
    command_bytes: usize,
) -> Result<(), ProbeError> {
    let opaque = mode == "opaque";
    let start = Instant::now() + Duration::from_millis(100);
    let offer_end = deadline(offer, start, offer.groups)?;
    let cpu = cpu_seconds()?;
    let (results, verified) = thread::scope(|scope| {
        let mut writers = Vec::new();
        let mut consumers = Vec::new();
        let mut outputs = Vec::new();
        for file in files {
            let (send, receive) = sync_channel(QUEUE_GROUPS);
            let (send_synced, receive_synced) = sync_channel(QUEUE_GROUPS);
            outputs.push(send);
            writers.push(
                scope.spawn(move || write(file, &receive, &send_synced, offer, offer_end, opaque)),
            );
            consumers.push(scope.spawn(move || consume(&receive_synced, corpus, offer, offer_end)));
        }
        let produced = produce(&outputs, corpus, offer, start);
        drop(outputs);
        let results = writers
            .into_iter()
            .map(|writer| writer.join().expect("writer thread"))
            .collect::<Result<Vec<_>, _>>()?;
        let verified = consumers
            .into_iter()
            .map(|consumer| consumer.join().expect("consumer thread"))
            .collect::<Result<Vec<_>, _>>()?;
        produced?;
        Ok::<_, ProbeError>((results, verified))
    })?;

    let cpu = cpu_seconds()? - cpu;
    let synced = results
        .iter()
        .map(|r| r.latest_sync)
        .max()
        .ok_or("no writer")?;
    let verified_at_offer = verified
        .iter()
        .map(|&(_, groups)| groups)
        .min()
        .unwrap_or(0);
    let verified = verified
        .into_iter()
        .map(|(time, _)| time)
        .max()
        .ok_or("no consumer")?;
    let at_offer = results
        .iter()
        .map(|r| r.synced_during_offer)
        .min()
        .unwrap_or(0);
    let bytes = results.iter().map(|r| r.stored_bytes).sum::<u64>();
    let mut syncs: Vec<_> = results
        .into_iter()
        .flat_map(|result| result.syncs)
        .collect();
    syncs.sort_unstable();
    let p99 = syncs[(syncs.len() - 1) * 99 / 100].as_secs_f64() * 1000.0;
    let user_bytes_per_group = command_bytes as u64 * (BLOCK_RECORDS * offer.group_blocks) as u64;
    println!(
        "{mode} groups={} min_synced_groups_at_offer_end={at_offer} \
         min_verified_groups_at_offer_end={verified_at_offer} user_bytes={} \
         stored_bytes={bytes} synced_s={:.3} verified_s={:.3} cpu_s={cpu:.3} sync_p99_ms={p99:.3}",
        offer.groups,
        user_bytes_per_group * offer.groups,
        (synced - start).as_secs_f64(),
        (verified - start).as_secs_f64(),
    );
    Ok(())
}

fn produce(
    outputs: &[SyncSender<Bytes>],
    corpus: &[u8],
    offer: Offer,
    start: Instant,
) -> Result<(), ProbeError> {
    let mut input = corpus.chunks_exact(offer.block_bytes).cycle();
    let mut scratch = vec![0; get_maximum_output_size(offer.block_bytes)];
    for index in 1..=offer.groups {
        pace(offer, start, index)?;
        let mut encoded = Vec::with_capacity(offer.group_blocks * (offer.block_bytes + 8));
        for block in input.by_ref().take(offer.group_blocks) {
            encode_block(block, &mut encoded, &mut scratch)?;
        }
        let encoded = Bytes::from(encoded);
        for writer in outputs {
            writer.send(encoded.clone())?;
        }
    }
    Ok(())
}

fn write(
    file: &mut File,
    input: &Receiver<Bytes>,
    output: &SyncSender<SyncedGroup>,
    offer: Offer,
    offer_end: Instant,
    opaque: bool,
) -> Result<WriterResult, ProbeError> {
    file.seek(SeekFrom::Start(CHECKPOINT_ROOM))?;
    let mut stored_bytes = 0;
    let mut syncs = Vec::new();
    let mut latest_sync = Instant::now();
    let mut synced_during_offer = 0;
    let mut codec = Decoder::new(offer.block_bytes);
    let mut scratch = vec![0; get_maximum_output_size(offer.block_bytes)];
    let mut reencoded = Vec::new();
    for index in 1..=offer.groups {
        let encoded = input.recv()?;
        let synced = if opaque {
            SyncedGroup::Encoded(encoded)
        } else {
            let mut plain = Vec::with_capacity(offer.group_blocks * offer.block_bytes);
            codec.visit(&encoded, offer.group_blocks, |block| {
                plain.extend_from_slice(block);
                Ok(())
            })?;
            reencoded.clear();
            for block in plain.chunks_exact(offer.block_bytes) {
                encode_block(block, &mut reencoded, &mut scratch)?;
            }
            SyncedGroup::Decoded(plain)
        };
        let to_write = match &synced {
            SyncedGroup::Encoded(encoded) => &encoded[..],
            SyncedGroup::Decoded(_) => &reencoded[..],
        };
        syncs.push(persist_group(file, to_write, index, &mut stored_bytes)?);
        latest_sync = Instant::now();
        synced_during_offer += u64::from(latest_sync <= offer_end);
        output.send(synced)?;
    }
    Ok(WriterResult {
        stored_bytes: stored_bytes + offer.groups * 128,
        latest_sync,
        synced_during_offer,
        syncs,
    })
}

fn consume(
    input: &Receiver<SyncedGroup>,
    corpus: &[u8],
    offer: Offer,
    offer_end: Instant,
) -> Result<(Instant, u64), ProbeError> {
    let mut codec = Decoder::new(offer.block_bytes);
    let mut expected = corpus.chunks_exact(offer.block_bytes).cycle();
    let mut verify = |block: &[u8]| {
        if expected.next() != Some(block) {
            return Err("consumer received unexpected bytes".into());
        }
        Ok(())
    };
    let mut verified_at_offer = 0;
    for _ in 0..offer.groups {
        match input.recv()? {
            SyncedGroup::Encoded(group) => codec.visit(&group, offer.group_blocks, &mut verify)?,
            SyncedGroup::Decoded(group) => {
                for block in group.chunks_exact(offer.block_bytes) {
                    verify(block)?;
                }
            }
        }
        verified_at_offer += u64::from(Instant::now() <= offer_end);
    }
    Ok((Instant::now(), verified_at_offer))
}

struct Decoder {
    payload: Vec<u8>,
    expanded: Vec<u8>,
}

impl Decoder {
    fn new(block_bytes: usize) -> Self {
        Self {
            payload: vec![0; block_bytes],
            expanded: vec![0; block_bytes],
        }
    }

    fn visit(
        &mut self,
        group: &[u8],
        blocks: usize,
        mut visit: impl FnMut(&[u8]) -> Result<(), ProbeError>,
    ) -> Result<(), ProbeError> {
        let mut input = Cursor::new(group);
        for _ in 0..blocks {
            visit(decode_block(
                &mut input,
                &mut self.payload,
                &mut self.expanded,
            )?)?;
        }
        if input.position() != group.len() as u64 {
            return Err("trailing data in encoded group".into());
        }
        Ok(())
    }
}
