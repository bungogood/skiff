use std::{fs, io, path::Path};

use crc32c::crc32c;

use crate::{Error, fs::publish_file};

const FILE_NAME: &str = "wal.head";
const MAGIC: &[u8; 8] = b"SKIFFWH1";

pub(super) fn read(directory: &Path, required: bool) -> Result<Option<u64>, Error> {
    let path = directory.join(FILE_NAME);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound && !required => return Ok(None),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(Error::corruption(&path, 0, "voter WAL head is missing"));
        }
        Err(err) => return Err(err.into()),
    };
    if bytes.len() != 20
        || &bytes[..8] != MAGIC
        || bytes[16..] != crc32c(&bytes[..16]).to_be_bytes()
    {
        return Err(Error::corruption(&path, 0, "invalid WAL head"));
    }
    Ok(Some(u64::from_be_bytes(
        bytes[8..16].try_into().expect("validated WAL head length"),
    )))
}

pub(super) fn publish(directory: &Path, id: u64) -> Result<(), Error> {
    let mut bytes = [0; 20];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..16].copy_from_slice(&id.to_be_bytes());
    let checksum = crc32c(&bytes[..16]);
    bytes[16..].copy_from_slice(&checksum.to_be_bytes());
    publish_file(directory, FILE_NAME, &bytes)?;
    Ok(())
}
