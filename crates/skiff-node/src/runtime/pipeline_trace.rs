use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use skiff_core::{LogIndex, NodeId};

const SAMPLE_STRIDE: LogIndex = 1_000_000;
const LAST_SAMPLE: LogIndex = 128 * SAMPLE_STRIDE;

pub(super) struct FrontierSample {
    stage: &'static str,
    peer: Option<NodeId>,
    next: LogIndex,
}

impl FrontierSample {
    const fn new(stage: &'static str, peer: Option<NodeId>) -> Self {
        Self {
            stage,
            peer,
            next: SAMPLE_STRIDE,
        }
    }

    pub(super) fn record(&mut self, through: LogIndex, age: Duration) {
        if through < self.next || self.next > LAST_SAMPLE {
            return;
        }
        // Convert the monotonic completion age to a wall timestamp so the
        // events from the three on-box processes can be joined by index.
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .saturating_sub(age)
            .as_nanos();
        while self.next <= through.min(LAST_SAMPLE) {
            eprintln!(
                "pipeline_trace unix_ns={timestamp} stage={} peer={:?} index={} through={through}",
                self.stage, self.peer, self.next,
            );
            self.next += SAMPLE_STRIDE;
        }
    }
}

pub(super) struct PipelineTrace {
    pub(super) eligible: FrontierSample,
    pub(super) queued: FrontierSample,
    pub(super) handed_off: FrontierSample,
    pub(super) received: FrontierSample,
    pub(super) synced: FrontierSample,
    acknowledgements: BTreeMap<NodeId, FrontierSample>,
}

impl Default for PipelineTrace {
    fn default() -> Self {
        Self {
            eligible: FrontierSample::new("live_eligible", None),
            queued: FrontierSample::new("live_queued", None),
            handed_off: FrontierSample::new("live_handed_off", None),
            received: FrontierSample::new("follower_admitted", None),
            synced: FrontierSample::new("wal_completed", None),
            acknowledgements: BTreeMap::new(),
        }
    }
}

impl PipelineTrace {
    pub(super) fn acknowledged(&mut self, peer: NodeId, index: LogIndex) {
        self.acknowledgements
            .entry(peer)
            .or_insert_with(|| FrontierSample::new("follower_durable_ack", Some(peer)))
            .record(index, Duration::ZERO);
    }
}
