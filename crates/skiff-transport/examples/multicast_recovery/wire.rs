use bytes::Bytes;
use skiff_transport::Frame;

pub const WINDOW: u32 = u128::BITS;
pub const DATA_BYTES: usize = 1_024;
pub const BODY_MARKER: usize = DATA_BYTES - size_of::<u32>();
const LIVE: u8 = 1;
const REPAIR: u8 = 2;
const PROBE: u8 = 3;
const REPORT: u8 = 4;
pub const REPORT_BYTES: usize = 33;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Report {
    pub serial: u32,
    pub prefix: u32,
    pub observed: u32,
    pub limit: u32,
    pub retained: u128,
}

impl Report {
    pub fn contains(self, index: u32) -> bool {
        index < self.prefix
            || (index - self.prefix < WINDOW && self.retained & (1 << (index - self.prefix)) != 0)
    }

    pub fn encode(self) -> Frame {
        let mut data = [0; REPORT_BYTES];
        data[0] = REPORT;
        data[1..5].copy_from_slice(&self.serial.to_be_bytes());
        data[5..9].copy_from_slice(&self.prefix.to_be_bytes());
        data[9..13].copy_from_slice(&self.observed.to_be_bytes());
        data[13..17].copy_from_slice(&self.limit.to_be_bytes());
        data[17..].copy_from_slice(&self.retained.to_be_bytes());
        Frame::copy_from_slice(&data)
    }
}

pub enum Packet {
    Data { index: u32, repair: bool },
    Probe(u32),
    Report(Report),
}

pub fn decode(data: &[u8]) -> Option<Packet> {
    let index = u32::from_be_bytes(data.get(1..5)?.try_into().ok()?);
    match data[0] {
        LIVE | REPAIR if data.len() == DATA_BYTES => Some(Packet::Data {
            index,
            repair: data[0] == REPAIR,
        }),
        PROBE if data.len() == 5 => Some(Packet::Probe(index)),
        REPORT if data.len() == REPORT_BYTES => Some(Packet::Report(Report {
            serial: index,
            prefix: u32::from_be_bytes(data[5..9].try_into().ok()?),
            observed: u32::from_be_bytes(data[9..13].try_into().ok()?),
            limit: u32::from_be_bytes(data[13..17].try_into().ok()?),
            retained: u128::from_be_bytes(data[17..].try_into().ok()?),
        })),
        _ => None,
    }
}

pub fn probe(tip: u32) -> Frame {
    let mut data = [PROBE; 5];
    data[1..].copy_from_slice(&tip.to_be_bytes());
    Frame::copy_from_slice(&data)
}

pub fn data_frames(indexes: impl ExactSizeIterator<Item = u32>, repair: bool) -> Bytes {
    let mut bytes = vec![0x5a; indexes.len() * DATA_BYTES];
    for (chunk, index) in bytes.chunks_exact_mut(DATA_BYTES).zip(indexes) {
        chunk[0] = if repair { REPAIR } else { LIVE };
        chunk[1..5].copy_from_slice(&index.to_be_bytes());
        chunk[BODY_MARKER..].copy_from_slice(&index.to_le_bytes());
    }
    bytes.into()
}
