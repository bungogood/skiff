//! Storage-only LZ4 measurement using bytes emitted by the v2 WAL encoder.
//! The block envelope here is for measurement; it is not a Skiff WAL format.

use std::error::Error;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use crc32c::crc32c;
use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};
use skiff_core::Entry;
use skiff_storage::{Config, SegmentedWal, wal_record_bytes};

#[path = "wal_block_probe/opaque.rs"]
mod opaque;

const WRITERS: usize = 3;
const BLOCK_RECORDS: usize = 256;
const CHECKPOINT_ROOM: u64 = 4096;
const GROUP_BUDGET: usize = 1024 * 1024;

type ProbeError = Box<dyn Error + Send + Sync>;

fn main() -> Result<(), ProbeError> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [directory, mode, command_bytes, rate, seconds] = args.as_slice() else {
        return Err(
            "usage: wal_block_probe DIRECTORY off|lz4|reencode|opaque COMMAND_BYTES MB_PER_WRITER SECONDS".into(),
        );
    };
    let compressed = match mode.as_str() {
        "off" => false,
        "lz4" | "reencode" | "opaque" => true,
        _ => return Err("unknown probe mode".into()),
    };
    let command_bytes: usize = command_bytes.parse()?;
    if ![32, 128, 256].contains(&command_bytes) {
        return Err("use 32-, 128-, or 256-byte commands".into());
    }
    let bytes_per_second = rate
        .parse::<u64>()?
        .checked_mul(1_000_000)
        .ok_or("invalid rate")?;
    let seconds: u64 = seconds.parse()?;
    let corpus = corpus(command_bytes)?;
    let block_bytes =
        wal_record_bytes(command_bytes).ok_or("invalid record length")? as usize * BLOCK_RECORDS;
    let group_blocks = GROUP_BUDGET / block_bytes;
    let group_bytes = (group_blocks * block_bytes) as u64;
    let groups = bytes_per_second
        .checked_mul(seconds)
        .ok_or("invalid offer size")?
        / group_bytes;
    if groups == 0 {
        return Err("offer at least one group".into());
    }

    let folder = tempfile::tempdir_in(directory)?;
    let mut files = Vec::with_capacity(WRITERS);
    for id in 0..WRITERS {
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(folder.path().join(format!("stream-{id}")))?;
        files.push(file);
    }
    let parameters = Offer {
        bytes_per_second,
        groups,
        group_blocks,
        block_bytes,
        compressed,
    };
    if ["reencode", "opaque"].contains(&mode.as_str()) {
        return opaque::run(&mut files, &corpus, parameters, mode, command_bytes);
    }
    let start = Instant::now() + Duration::from_millis(100);
    let cpu = cpu_seconds()?;
    let results = thread::scope(|scope| {
        let workers: Vec<_> = files
            .iter_mut()
            .map(|file| {
                let corpus = &corpus;
                scope.spawn(move || write_stream(file, corpus, parameters, start))
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().expect("writer thread"))
            .collect::<Result<Vec<_>, _>>()
    })?;
    let write_cpu = cpu_seconds()? - cpu;
    let elapsed = start.elapsed().as_secs_f64();
    let bytes_written = results.iter().map(|&(bytes, _)| bytes).sum::<u64>();
    let mut syncs: Vec<_> = results.into_iter().flat_map(|(_, syncs)| syncs).collect();
    syncs.sort_unstable();
    let p99 = syncs[(syncs.len() - 1) * 99 / 100].as_secs_f64() * 1000.0;
    let logical_bytes = group_bytes * groups * WRITERS as u64;

    let started_replay = Instant::now();
    let cpu = cpu_seconds()?;
    for file in &mut files {
        replay(file, &corpus, parameters)?;
    }
    let replay_cpu = cpu_seconds()? - cpu;
    println!(
        "{mode} command_bytes={command_bytes} logical_bytes={logical_bytes} bytes_written={bytes_written} \
         finish_s={elapsed:.3} write_cpu_s={write_cpu:.3} sync_p99_ms={p99:.3} \
         warm_replay_s={:.3} replay_cpu_s={replay_cpu:.3}",
        started_replay.elapsed().as_secs_f64()
    );
    Ok(())
}

fn corpus(command_bytes: usize) -> Result<Vec<u8>, ProbeError> {
    let folder = tempfile::tempdir()?;
    let entries: Vec<_> = (1_u64..=4096)
        .map(|index| {
            let mut command = Vec::with_capacity(command_bytes);
            for word in 0..u32::try_from(command_bytes / 8).expect("bounded command size") {
                command.extend_from_slice(&index.rotate_left(word * 11).to_le_bytes());
            }
            Entry {
                index,
                term: 1,
                command: Bytes::from(command),
            }
        })
        .collect();
    let bytes =
        wal_record_bytes(command_bytes).ok_or("invalid record length")? as usize * entries.len();
    let config = Config {
        segment_bytes: CHECKPOINT_ROOM + bytes as u64,
        ..Config::default()
    };
    let (mut wal, _) = SegmentedWal::open(folder.path(), config)?;
    wal.append_batch(&entries)?;
    wal.sync()?;
    read_body(folder.path(), bytes)
}

fn read_body(directory: &Path, bytes: usize) -> Result<Vec<u8>, ProbeError> {
    let mut file = File::open(directory.join("segment-00000000000000000000.wal"))?;
    let mut records = vec![0; bytes];
    file.seek(SeekFrom::Start(CHECKPOINT_ROOM))?;
    file.read_exact(&mut records)?;
    Ok(records)
}

#[derive(Clone, Copy)]
struct Offer {
    bytes_per_second: u64,
    groups: u64,
    group_blocks: usize,
    block_bytes: usize,
    compressed: bool,
}

fn write_stream(
    file: &mut File,
    corpus: &[u8],
    offer: Offer,
    start: Instant,
) -> Result<(u64, Vec<Duration>), ProbeError> {
    let blocks: Vec<_> = corpus.chunks_exact(offer.block_bytes).collect();
    let mut stream = blocks.iter().copied().cycle();
    let mut group = Vec::with_capacity(offer.group_blocks * (offer.block_bytes + 8));
    let mut scratch = vec![0; get_maximum_output_size(offer.block_bytes)];
    let mut syncs = Vec::new();
    let mut written = 0;
    file.seek(SeekFrom::Start(CHECKPOINT_ROOM))?;
    for index in 1..=offer.groups {
        pace(offer, start, index)?;
        group.clear();
        for _ in 0..offer.group_blocks {
            let raw = stream.next().expect("nonempty corpus");
            if offer.compressed {
                encode_block(raw, &mut group, &mut scratch)?;
            } else {
                group.extend_from_slice(raw);
            }
        }
        syncs.push(persist_group(file, &group, index, &mut written)?);
    }
    Ok((written + offer.groups * 128, syncs))
}

fn pace(offer: Offer, start: Instant, index: u64) -> Result<(), ProbeError> {
    thread::sleep(deadline(offer, start, index)?.saturating_duration_since(Instant::now()));
    Ok(())
}

fn deadline(offer: Offer, start: Instant, index: u64) -> Result<Instant, ProbeError> {
    let offered = index * (offer.group_blocks * offer.block_bytes) as u64;
    let elapsed_ns = u128::from(offered) * 1_000_000_000 / u128::from(offer.bytes_per_second);
    Ok(start + Duration::from_nanos(u64::try_from(elapsed_ns)?))
}

fn persist_group(
    file: &mut File,
    group: &[u8],
    index: u64,
    written: &mut u64,
) -> Result<Duration, ProbeError> {
    file.write_all(group)?;
    *written += group.len() as u64;
    let mut checkpoint = [0; 128];
    checkpoint[..8].copy_from_slice(&written.to_le_bytes());
    file.write_all_at(&checkpoint, index % 2 * 128)?;
    let started = Instant::now();
    file.sync_data()?;
    Ok(started.elapsed())
}

fn encode_block(raw: &[u8], output: &mut Vec<u8>, scratch: &mut [u8]) -> Result<(), ProbeError> {
    let size = compress_into(raw, scratch)?;
    let (length, payload) = if size + 8 < raw.len() {
        (
            u32::try_from(size).expect("bounded block"),
            &scratch[..size],
        )
    } else {
        (0, raw)
    };
    output.extend_from_slice(&length.to_le_bytes());
    output.extend_from_slice(&crc32c(payload).to_le_bytes());
    output.extend_from_slice(payload);
    Ok(())
}

fn decode_block<'a>(
    reader: &mut impl Read,
    payload: &'a mut [u8],
    unpacked: &'a mut [u8],
) -> Result<&'a [u8], ProbeError> {
    let mut header = [0; 8];
    reader.read_exact(&mut header)?;
    let encoded = u32::from_le_bytes(header[..4].try_into()?) as usize;
    let checksum = u32::from_le_bytes(header[4..].try_into()?);
    let stored = if encoded == 0 {
        unpacked.len()
    } else {
        encoded
    };
    let payload = payload.get_mut(..stored).ok_or("invalid block length")?;
    reader.read_exact(payload)?;
    if crc32c(payload) != checksum {
        return Err("block checksum mismatch".into());
    }
    if encoded == 0 {
        return Ok(payload);
    }
    if decompress_into(payload, unpacked)? != unpacked.len() {
        return Err("wrong expanded block size".into());
    }
    Ok(unpacked)
}

fn replay(file: &mut File, corpus: &[u8], offer: Offer) -> Result<(), ProbeError> {
    file.seek(SeekFrom::Start(CHECKPOINT_ROOM))?;
    let mut reader = BufReader::new(file);
    let mut payload = vec![0; offer.block_bytes];
    let mut unpacked = vec![0; offer.block_bytes];
    let blocks = offer.groups * offer.group_blocks as u64;
    for expected in corpus
        .chunks_exact(offer.block_bytes)
        .cycle()
        .zip(0..blocks)
        .map(|(block, _)| block)
    {
        let actual: &[u8] = if offer.compressed {
            decode_block(&mut reader, &mut payload, &mut unpacked)?
        } else {
            reader.read_exact(&mut payload)?;
            &payload
        };
        if actual != expected {
            return Err("replayed bytes differ from WAL corpus".into());
        }
    }
    Ok(())
}

fn cpu_seconds() -> Result<f64, ProbeError> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is writable for the duration of the call.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &raw mut time) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(Duration::new(time.tv_sec.try_into()?, time.tv_nsec.try_into()?).as_secs_f64())
}
