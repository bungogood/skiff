use std::io;
use std::time::Duration;

use crate::platform::monotonic_ns;

pub(crate) const PHYSICAL_PACKET_BYTES: u64 = 1542;

pub(crate) fn deadline_ns(start: u64, sequence: u64, bits_per_second: u64) -> u64 {
    let offset = u128::from(sequence) * u128::from(PHYSICAL_PACKET_BYTES) * 8 * 1_000_000_000
        / u128::from(bits_per_second);
    start.saturating_add(u64::try_from(offset).unwrap_or(u64::MAX))
}

pub(crate) fn start_elapsed(start_ns: u64) -> io::Result<Duration> {
    Ok(Duration::from_nanos(
        monotonic_ns()?.saturating_sub(start_ns),
    ))
}
