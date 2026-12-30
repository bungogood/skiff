use std::time::{Duration, Instant};

use skiff_core::{NodeId, Timer};

use super::{RuntimeConfig, RuntimeError};

pub(super) struct Timers {
    election_min: Duration,
    election_span_ms: u128,
    heartbeat_interval: Duration,
    pub(super) election_generation: u64,
    pub(super) election_deadline: Instant,
    pub(super) heartbeat_deadline: Instant,
}

impl Timers {
    pub(super) fn new(config: RuntimeConfig, node: NodeId) -> Result<Self, RuntimeError> {
        let (election_min, election_max) = config.election_timeout;
        let heartbeat_interval = config.heartbeat_interval;
        if election_min.is_zero()
            || election_min > election_max
            || election_max > Duration::from_secs(60)
            || heartbeat_interval.is_zero()
            || heartbeat_interval >= election_min
        {
            return Err(RuntimeError::new("invalid runtime timer configuration"));
        }
        let now = Instant::now();
        let mut timers = Self {
            election_min,
            election_span_ms: election_max.saturating_sub(election_min).as_millis() + 1,
            heartbeat_interval,
            election_generation: 0,
            election_deadline: now,
            heartbeat_deadline: now + heartbeat_interval,
        };
        timers.reset(Timer::Election, node, now);
        Ok(timers)
    }

    pub(super) fn reset(&mut self, timer: Timer, node: NodeId, now: Instant) {
        match timer {
            Timer::Election => {
                self.election_generation = self.election_generation.wrapping_add(1);
                let mixed = u64::from(node)
                    .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    .wrapping_add(self.election_generation.wrapping_mul(0xbf58_476d_1ce4_e5b9));
                let jitter_ms = u128::from(mixed) % self.election_span_ms;
                let jitter = Duration::from_millis(u64::try_from(jitter_ms).unwrap_or(u64::MAX));
                self.election_deadline = now + self.election_min + jitter;
            }
            Timer::Heartbeat => self.heartbeat_deadline = now + self.heartbeat_interval,
        }
    }
}
