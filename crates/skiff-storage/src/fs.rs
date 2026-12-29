use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use crate::Error;

pub(crate) fn lock_directory(directory: &Path) -> Result<Arc<File>, Error> {
    let path = directory.join("hard-state.lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    #[cfg(unix)]
    match file.try_lock() {
        Ok(()) => {
            sync_directory(directory)?;
            Ok(Arc::new(file))
        }
        Err(std::fs::TryLockError::WouldBlock) => Err(Error::Locked),
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
    #[cfg(not(unix))]
    Err(Error::InvalidConfig("WAL locking requires Unix"))
}

pub(crate) fn sync_with_timing(file: &File) -> io::Result<u64> {
    let started = Instant::now();
    file.sync_data()?;
    Ok(duration_ns(started))
}

pub(crate) fn write_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    return file.write_all_at(bytes, offset);
    #[cfg(not(unix))]
    {
        let _ = (file, bytes, offset);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "storage pwrite requires Unix",
        ))
    }
}

pub(crate) fn duration_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) fn preallocate(file: &File, capacity: u64) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;

        let length = libc::off_t::try_from(capacity)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "segment is too large"))?;
        // SAFETY: the file descriptor is valid and the requested range is non-negative.
        let result = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, length) };
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result));
        }
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;

        let length = libc::off_t::try_from(capacity)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "segment is too large"))?;
        let mut store = libc::fstore_t {
            fst_flags: libc::F_ALLOCATECONTIG,
            fst_posmode: libc::F_PEOFPOSMODE,
            fst_offset: 0,
            fst_length: length,
            fst_bytesalloc: 0,
        };
        // Physical allocation is an optimization: retry without the contiguous
        // requirement, then fall back to set_len if the filesystem rejects both.
        // SAFETY: store points to a valid fstore_t for the duration of each call.
        let result = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &store) };
        if result == -1 {
            store.fst_flags = libc::F_ALLOCATEALL;
            // SAFETY: store and the file descriptor remain valid.
            unsafe {
                libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &store);
            }
        }
        // F_PREALLOCATE reserves blocks but does not move the logical EOF.
        // This error is fatal because the segment must have the configured size.
        file.set_len(capacity)?;
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    file.set_len(capacity)?;
    Ok(())
}

pub(crate) fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

pub(crate) fn publish_file(
    directory: &Path,
    name: &str,
    prep_name: &str,
    bytes: &[u8],
) -> io::Result<()> {
    let prep = directory.join(prep_name);
    let mut file = File::create(&prep)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(prep, directory.join(name))?;
    sync_directory(directory)
}
