use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::time::Instant;

#[cfg(unix)]
use std::os::fd::AsRawFd;

use crate::Error;

pub(crate) fn acquire_lock(directory: &Path, name: &str) -> Result<File, Error> {
    let path = directory.join(name);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    #[cfg(unix)]
    {
        // SAFETY: the caller retains ownership of the descriptor for the lock lifetime.
        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if result != 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EWOULDBLOCK)
                || error.raw_os_error() == Some(libc::EAGAIN)
            {
                return Err(Error::Locked);
            }
            return Err(Error::Io(error));
        }
    }
    #[cfg(not(unix))]
    return Err(Error::InvalidConfig("WAL locking requires Unix"));
    Ok(file)
}

pub(crate) fn sync_with_timing(file: &File) -> io::Result<u64> {
    let started = Instant::now();
    file.sync_data()?;
    Ok(duration_ns(started))
}

pub(crate) fn duration_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) fn preallocate(file: &File, capacity: u64) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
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

pub(crate) fn publish_file(directory: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let prep = directory.join(format!("{name}.prep"));
    let mut file = File::create(&prep)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(prep, directory.join(name))?;
    sync_directory(directory)
}
