use std::io::{self, Read};

use bytes::Bytes;
use im::OrdMap;
use skiff_node::SnapshotWriter;

const SNAPSHOT_MAGIC: [u8; 4] = *b"SKV1";

#[derive(Default)]
pub(crate) struct State {
    entries: OrdMap<Bytes, Bytes>,
}

impl State {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
    pub(crate) fn snapshot(&self) -> SnapshotWriter {
        // Share the root in O(1). Later writes copy only the changed B-tree
        // path, and the keys and values in copied nodes share their buffers.
        let entries = self.entries.clone();
        Box::new(move |writer| {
            // Header, entry count, then sorted records. Integers are big-endian.
            writer.write_all(&SNAPSHOT_MAGIC)?;
            writer.write_all(&(entries.len() as u64).to_be_bytes())?;
            for (key, value) in &entries {
                let key_len = u16::try_from(key.len()).expect("SET bounds the key length");
                writer.write_all(&key_len.to_be_bytes())?;
                writer.write_all(&(value.len() as u64).to_be_bytes())?;
                writer.write_all(key)?;
                writer.write_all(value)?;
            }
            Ok(())
        })
    }

    pub(crate) fn decode_snapshot(reader: &mut dyn Read) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid KV snapshot");
        let mut magic = [0; SNAPSHOT_MAGIC.len()];
        reader.read_exact(&mut magic)?;
        if magic != SNAPSHOT_MAGIC {
            return Err(invalid());
        }

        let mut count = [0; 8];
        reader.read_exact(&mut count)?;
        let mut entries = OrdMap::new();
        for _ in 0..u64::from_be_bytes(count) {
            let mut key_len = [0; 2];
            let mut value_len = [0; 8];
            reader.read_exact(&mut key_len)?;
            reader.read_exact(&mut value_len)?;
            let key = read_bytes(reader, u64::from(u16::from_be_bytes(key_len)))?;
            if entries
                .get_max()
                .is_some_and(|(previous, _)| previous >= &key)
            {
                return Err(invalid());
            }
            let value = read_bytes(reader, u64::from_be_bytes(value_len))?;
            entries.insert(key, value);
        }

        if io::copy(&mut reader.take(1), &mut io::sink())? != 0 {
            return Err(invalid());
        }
        Ok(Self { entries })
    }
}

fn read_bytes(reader: &mut dyn Read, len: u64) -> io::Result<Bytes> {
    // Grow only as bytes arrive; a corrupt length cannot trigger a large
    // up-front allocation or consume beyond this field.
    let mut bytes = Vec::new();
    if io::copy(&mut reader.take(len), &mut bytes)? != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated KV snapshot field",
        ));
    }
    Ok(Bytes::from(bytes))
}

#[derive(Clone, Copy)]
pub(crate) enum Command<'a> {
    Set(&'a [u8], &'a [u8]),
    Get(&'a [u8]),
    Del(&'a [u8]),
}

#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(crate) enum Reply {
    Stored,
    Value(Option<Bytes>),
    Deleted(bool),
}

impl<'a> Command<'a> {
    pub(crate) fn encode(self) -> Option<Vec<u8>> {
        Some(match self {
            Self::Set(key, value) => {
                let len = u16::try_from(key.len()).ok()?.to_be_bytes();
                [b"S", len.as_slice(), key, value].concat()
            }
            Self::Get(key) => [b"G", key].concat(),
            Self::Del(key) => [b"D", key].concat(),
        })
    }

    pub(crate) fn decode(bytes: &'a [u8]) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid KV command");
        Ok(match bytes {
            [b'S', high, low, body @ ..] => {
                let len = usize::from(u16::from_be_bytes([*high, *low]));
                let (key, value) = body.split_at_checked(len).ok_or_else(invalid)?;
                Self::Set(key, value)
            }
            [b'G', key @ ..] => Self::Get(key),
            [b'D', key @ ..] => Self::Del(key),
            _ => return Err(invalid()),
        })
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Set(..) => "set",
            Self::Get(_) => "get",
            Self::Del(_) => "del",
        }
    }

    pub(crate) fn apply(self, state: &mut State) -> Reply {
        match self {
            Self::Set(key, value) => {
                state
                    .entries
                    .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
                Reply::Stored
            }
            Self::Get(key) => Reply::Value(state.entries.get(key).cloned()),
            Self::Del(key) => Reply::Deleted(state.entries.remove(key).is_some()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(state: &mut State, command: Command<'_>) -> Reply {
        Command::decode(&command.encode().unwrap())
            .unwrap()
            .apply(state)
    }

    fn snapshot(state: &State) -> Vec<u8> {
        let mut bytes = Vec::new();
        state.snapshot()(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn restored_prefix_matches_replay_after_suffix() {
        let mut state = State::new();
        // Fill multiple B-tree nodes before capturing the shared root.
        for key in 0..=255 {
            assert_eq!(
                apply(&mut state, Command::Set(&[key, 0], &[0, key])),
                Reply::Stored
            );
        }
        apply(&mut state, Command::Set(b"", b""));
        apply(&mut state, Command::Set(b"\xff", b"\0\xff"));
        let prefix = snapshot(&state);
        let captured = state.snapshot();

        let suffix = [
            Command::Get(b""),
            Command::Get(b"\xff"),
            Command::Set(b"\xff", b""),
            Command::Del(b""),
            Command::Del(b""),
            Command::Set(b"\0", b"\xff\0"),
            Command::Get(b"\xff"),
            Command::Get(b""),
        ];
        let replies = suffix.map(|command| apply(&mut state, command));
        assert_eq!(replies[0], Reply::Value(Some(Bytes::new())));
        assert_eq!(
            replies[1],
            Reply::Value(Some(Bytes::from_static(b"\0\xff")))
        );
        assert_eq!(replies[7], Reply::Value(None));

        let mut bytes = Vec::new();
        captured(&mut bytes).unwrap();
        assert_eq!(bytes, prefix);
        let mut restored = State::decode_snapshot(&mut bytes.as_slice()).unwrap();
        assert_eq!(restored.len(), 258);
        assert_eq!(suffix.map(|command| apply(&mut restored, command)), replies);
        assert_eq!(snapshot(&restored), snapshot(&state));
    }

    #[test]
    fn malformed_snapshot_is_rejected() {
        let mut state = State::new();
        apply(&mut state, Command::Set(b"key", b"value"));
        let bytes = snapshot(&state);
        let check = |mut invalid: &[u8], kind| {
            assert!(
                matches!(State::decode_snapshot(&mut invalid), Err(error) if error.kind() == kind)
            );
        };
        for end in 0..bytes.len() {
            check(&bytes[..end], io::ErrorKind::UnexpectedEof);
        }

        let mut oversized = bytes.clone();
        oversized[14..22].copy_from_slice(&u64::MAX.to_be_bytes());
        check(&oversized, io::ErrorKind::UnexpectedEof);
        oversized = bytes.clone();
        oversized[4..12].copy_from_slice(&u64::MAX.to_be_bytes());
        check(&oversized, io::ErrorKind::UnexpectedEof);

        let mut duplicate = bytes.clone();
        duplicate[4..12].copy_from_slice(&2_u64.to_be_bytes());
        duplicate.extend_from_slice(&bytes[12..]);
        check(&duplicate, io::ErrorKind::InvalidData);

        let mut trailing = bytes.clone();
        trailing.push(0);
        check(&trailing, io::ErrorKind::InvalidData);

        let mut wrong_version = bytes.clone();
        wrong_version[3] = b'2';
        check(&wrong_version, io::ErrorKind::InvalidData);
    }
}
