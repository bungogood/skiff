pub(crate) mod format;
mod segment;
mod truncate;

use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use skiff_core::{Entry, LogIndex};

use crate::fs::{acquire_lock, duration_ns, sync_directory, sync_with_timing};
use crate::{CheckpointTiming, Config, Error, Stats};

use format::{HEADER_SLOT_BYTES, SegmentHeader, encode_header_slot, encode_record, record_len};
use segment::{ActiveSegment, PreparedSegment};

pub(crate) fn has_committed_segments(directory: &Path) -> Result<bool, Error> {
    Ok(!segment::committed(directory)?.is_empty())
}

pub struct SegmentedWal {
    _lock_file: File,
    directory: PathBuf,
    config: Config,
    active: ActiveSegment,
    last_index: LogIndex,
    durable_index: LogIndex,
    preparation: Option<JoinHandle<Result<PreparedSegment, Error>>>,
    write_buffer: Vec<u8>,
    last_checkpoint_timing: Option<CheckpointTiming>,
    poisoned: bool,
    stats: Stats,
}

impl SegmentedWal {
    /// Opens an existing WAL or creates its first preallocated segment.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration is invalid, storage operations fail,
    /// or an existing segment fails format, checksum, or continuity validation.
    pub fn open(directory: impl AsRef<Path>, config: Config) -> Result<(Self, Vec<Entry>), Error> {
        let config = config.validate()?;
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;
        let lock_file = acquire_lock(&directory, "writer.lock")?;
        sync_directory(&directory)?;
        truncate::resume(&directory)?;

        let mut segment_paths = segment::committed(&directory)?;
        segment_paths.sort_by_key(|(id, _)| *id);
        let mut recovered = Vec::new();

        let active = if segment_paths.is_empty() {
            let prepared = segment::prepare(&directory, config.segment_bytes, 0)?;
            segment::activate(prepared, &directory, 1, config.segment_bytes)?.0
        } else {
            let mut last = None;
            for (position, (id, path)) in segment_paths.iter().enumerate() {
                let (header, entries, write_offset) = segment::recover(path)?;
                if header.id != *id {
                    return Err(Error::corruption(
                        path,
                        0,
                        "segment ID does not match filename",
                    ));
                }
                if header.capacity != config.segment_bytes {
                    return Err(Error::corruption(
                        path,
                        0,
                        "segment capacity does not match configuration",
                    ));
                }
                let expected_first = recovered.last().map_or(1, |entry: &Entry| entry.index + 1);
                if header.first_index != expected_first {
                    return Err(Error::corruption(
                        path,
                        0,
                        "segment first index is not contiguous",
                    ));
                }
                recovered.extend(entries);
                if position + 1 == segment_paths.len() {
                    last = Some(ActiveSegment {
                        id: header.id,
                        first_index: header.first_index,
                        file: segment::reopen(path)?,
                        write_offset,
                        generation: header.generation,
                    });
                }
            }
            last.ok_or_else(|| {
                Error::corruption(&directory, 0, "no active segment after recovery")
            })?
        };

        let last_index = recovered.last().map_or(0, |entry| entry.index);
        let mut wal = Self {
            _lock_file: lock_file,
            directory,
            config,
            active,
            last_index,
            durable_index: last_index,
            preparation: None,
            write_buffer: Vec::new(),
            last_checkpoint_timing: None,
            poisoned: false,
            stats: Stats::default(),
        };
        wal.maybe_prepare_next();
        Ok((wal, recovered))
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.last_index
    }

    #[must_use]
    pub fn durable_index(&self) -> LogIndex {
        self.durable_index
    }

    #[must_use]
    pub fn stats(&self) -> Stats {
        self.stats
    }

    pub(crate) fn last_checkpoint_timing(&self) -> Option<CheckpointTiming> {
        self.last_checkpoint_timing
    }

    /// Appends a contiguous batch without making it durable.
    ///
    /// # Errors
    ///
    /// Returns an error for noncontiguous indexes, oversized records, failed
    /// storage operations, or segment preparation and rotation failures.
    pub fn append_batch(&mut self, entries: &[Entry]) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let mut bytes = 0_u64;
        for (expected, entry) in (self.last_index + 1..).zip(entries) {
            if entry.index != expected {
                return Err(Error::NonContiguous {
                    expected,
                    actual: entry.index,
                });
            }
            bytes = bytes.saturating_add(u64::from(self.checked_record_len(entry)?));
        }

        let result = self.append_validated(entries, bytes);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn checked_record_len(&self, entry: &Entry) -> Result<u32, Error> {
        let length = record_len(entry)?;
        if format::SEGMENT_HEADER_BYTES + u64::from(length) > self.config.segment_bytes {
            return Err(Error::RecordTooLarge { index: entry.index });
        }
        Ok(length)
    }

    pub(crate) fn replace_suffix(
        &mut self,
        retained: &[Entry],
        entry: &Entry,
    ) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if self.durable_index != self.last_index {
            return Err(Error::InvalidSuffixReplacement(entry.index));
        }
        let length = self.checked_record_len(entry)?;
        let result = self.cut_and_append(retained, entry, length);
        self.poisoned = result.is_err();
        result
    }

    fn cut_and_append(
        &mut self,
        retained: &[Entry],
        entry: &Entry,
        length: u32,
    ) -> Result<(), Error> {
        if let Some(preparation) = self.preparation.take()
            && let Ok(Ok(prepared)) = preparation.join()
        {
            prepared.discard()?;
        }
        let header = truncate::plan(&self.directory, retained)?;
        let file = truncate::publish(&self.directory, header)?;
        self.active = ActiveSegment {
            id: header.id,
            first_index: header.first_index,
            file,
            write_offset: header.write_offset,
            generation: header.generation,
        };
        self.last_index = header.durable_index;
        self.durable_index = header.durable_index;
        self.append_validated(std::slice::from_ref(entry), u64::from(length))?;
        self.sync()?;
        Ok(())
    }

    fn append_validated(&mut self, entries: &[Entry], mut bytes: u64) -> Result<(), Error> {
        let mut position = 0;
        while position < entries.len() {
            let available = self.config.segment_bytes - self.active.write_offset;
            self.write_buffer.clear();
            self.write_buffer
                .reserve(usize::try_from(available.min(bytes)).map_err(|_| {
                    Error::RecordTooLarge {
                        index: entries[position].index,
                    }
                })?);
            let mut accepted = 0;
            for entry in &entries[position..] {
                let length = record_len(entry).expect("validated WAL record length");
                if self.write_buffer.len() as u64 + u64::from(length) > available {
                    break;
                }
                encode_record(entry, length, &mut self.write_buffer);
                accepted += 1;
            }

            if accepted == 0 {
                self.rotate(entries[position].index)?;
                continue;
            }

            self.active
                .file
                .seek(SeekFrom::Start(self.active.write_offset))?;
            self.active.file.write_all(&self.write_buffer)?;
            let written = self.write_buffer.len() as u64;
            self.active.write_offset += written;
            self.last_index += accepted as u64;
            self.stats.appended_entries += accepted as u64;
            self.stats.appended_bytes += written;
            position += accepted;
            bytes -= written;
            self.maybe_prepare_next();
        }
        Ok(())
    }

    /// Makes all entries through [`Self::last_index`] durable.
    ///
    /// # Errors
    ///
    /// Returns an error when the active segment cannot be synchronized.
    pub fn sync(&mut self) -> Result<LogIndex, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if let Err(error) = self.checkpoint_active() {
            self.poisoned = true;
            return Err(error);
        }
        Ok(self.durable_index)
    }

    fn rotate(&mut self, first_index: LogIndex) -> Result<(), Error> {
        let started = Instant::now();
        self.checkpoint_active()?;
        let prepared = if let Some(preparation) = self.preparation.take() {
            preparation
                .join()
                .map_err(|_| Error::PreparationPanicked)??
        } else {
            segment::prepare(
                &self.directory,
                self.config.segment_bytes,
                self.active.id + 1,
            )?
        };
        let (active, activation_sync_ns) = segment::activate(
            prepared,
            &self.directory,
            first_index,
            self.config.segment_bytes,
        )?;
        self.active = active;
        self.record_fdatasync(activation_sync_ns);
        self.stats.rotations += 1;
        let elapsed = duration_ns(started);
        self.stats.rotation_total_ns = self.stats.rotation_total_ns.saturating_add(elapsed);
        self.stats.rotation_max_ns = self.stats.rotation_max_ns.max(elapsed);
        Ok(())
    }

    fn checkpoint_active(&mut self) -> Result<(), Error> {
        let generation = self.active.generation.checked_add(1).ok_or_else(|| {
            Error::corruption(
                &segment::path(&self.directory, self.active.id),
                0,
                "segment header generation is exhausted",
            )
        })?;
        let data_sync_ns = sync_with_timing(&self.active.file)?;
        self.record_fdatasync(data_sync_ns);
        let header = encode_header_slot(SegmentHeader {
            id: self.active.id,
            first_index: self.active.first_index,
            capacity: self.config.segment_bytes,
            durable_index: self.last_index,
            write_offset: self.active.write_offset,
            generation,
        });
        let slot_offset = generation % 2 * HEADER_SLOT_BYTES as u64;
        self.active.file.seek(SeekFrom::Start(slot_offset))?;
        self.active.file.write_all(&header)?;
        let header_sync_ns = sync_with_timing(&self.active.file)?;
        self.record_fdatasync(header_sync_ns);
        self.active.generation = generation;
        self.durable_index = self.last_index;
        self.stats.syncs += 1;
        self.last_checkpoint_timing = Some(CheckpointTiming {
            data_sync_ns,
            header_sync_ns,
        });
        Ok(())
    }

    fn record_fdatasync(&mut self, elapsed_ns: u64) {
        self.stats.fdatasyncs += 1;
        self.stats.fdatasync_total_ns = self.stats.fdatasync_total_ns.saturating_add(elapsed_ns);
        self.stats.fdatasync_max_ns = self.stats.fdatasync_max_ns.max(elapsed_ns);
    }

    fn maybe_prepare_next(&mut self) {
        if self.preparation.is_some() {
            return;
        }
        let threshold = self.config.segment_bytes * u64::from(self.config.prepare_at_percent) / 100;
        if self.active.write_offset < threshold {
            return;
        }
        let directory = self.directory.clone();
        let segment_bytes = self.config.segment_bytes;
        let id = self.active.id + 1;
        self.preparation = Some(thread::spawn(move || {
            segment::prepare(&directory, segment_bytes, id)
        }));
    }
}

impl Drop for SegmentedWal {
    fn drop(&mut self) {
        if let Some(preparation) = self.preparation.take() {
            let _ = preparation.join();
        }
    }
}
