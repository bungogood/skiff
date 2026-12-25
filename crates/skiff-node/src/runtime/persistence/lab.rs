use std::time::Instant;

use skiff_core::{Event, LogIndex};
use skiff_storage::MemoryStorage;
use skiff_transport::protocol::WireDomain;

use super::{Completion, Persistence, RuntimeError, Write, persist_one};

// Volatile nodes cannot evict history without losing entries needed for repair.
const LAB_LOG_ENTRIES: LogIndex = 262_144;

pub(crate) enum LabPersistence {
    Memory(MemoryStorage),
    None,
}

impl Persistence for LabPersistence {
    fn wire_domain(&self) -> WireDomain {
        match self {
            Self::Memory(_) => WireDomain::Memory,
            Self::None => WireDomain::NoStorage,
        }
    }

    fn submit(&mut self, write: Write) -> Result<Option<Completion>, RuntimeError> {
        if let Write::Append(_, entry) | Write::ReplaceSuffix(_, entry) = &write
            && entry.index > LAB_LOG_ENTRIES
        {
            return Err(RuntimeError::new(
                "volatile lab log reached its entry limit",
            ));
        }
        if let Self::Memory(storage) = self {
            let mut completion = persist_one(storage, write)?;
            completion.elapsed = None;
            return Ok(Some(completion));
        }
        // The core keeps the live log. Complete the write without keeping a second copy.
        let event = match write {
            Write::HardState(state) => Event::HardStatePersisted(state),
            Write::Append(revision, entry) => Event::LogDurable {
                revision,
                through: entry.index,
            },
            Write::ReplaceSuffix(revision, _) => Event::LogSuffixReplaced(revision),
        };
        Ok(Some(Completion {
            event,
            elapsed: None,
            writes: 0,
            bytes: 0,
            checkpoint_sync_ns: None,
            finished: Instant::now(),
            collection: None,
        }))
    }
}
