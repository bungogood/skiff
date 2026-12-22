use skiff_core::Entry;

use super::format::{encode_record, record_len};
use crate::Error;

/// An encoded WAL group that can be prepared without access to the file.
#[derive(Default)]
pub struct PreparedLog {
    entries: Vec<Entry>,
    pub(super) records: Vec<u8>,
    pub(super) checksums: Vec<u8>,
}

impl PreparedLog {
    /// Allocates a reusable buffer for a group of encoded WAL records.
    #[must_use]
    pub fn with_capacity(entries: usize, bytes: usize) -> Self {
        Self {
            entries: Vec::with_capacity(entries),
            records: Vec::with_capacity(bytes),
            checksums: Vec::with_capacity(entries.saturating_mul(size_of::<u32>())),
        }
    }

    /// Encodes the next record and retains its entry for the storage index.
    ///
    /// # Errors
    ///
    /// Returns an error if the indexes are not contiguous or a length overflows.
    pub fn push(&mut self, entry: Entry) -> Result<(), Error> {
        if let Some(last) = self.entries.last()
            && last.index.checked_add(1) != Some(entry.index)
        {
            return Err(Error::NonContiguous {
                expected: last.index.saturating_add(1),
                actual: entry.index,
            });
        }
        let length = record_len(&entry)?;
        self.checksums
            .extend_from_slice(&encode_record(&entry, length, &mut self.records).to_be_bytes());
        self.entries.push(entry);
        Ok(())
    }

    /// Discards the group and retains the allocated buffers.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.records.clear();
        self.checksums.clear();
    }

    /// Entries represented by this group in log order.
    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }
}
