use std::{collections::BTreeMap, io};

use bytes::Bytes;

pub(crate) type State = BTreeMap<Vec<u8>, Bytes>;

#[derive(Clone, Copy)]
pub(crate) enum Command<'a> {
    Set(&'a [u8], &'a [u8]),
    Get(&'a [u8]),
    Del(&'a [u8]),
}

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
                state.insert(key.to_vec(), Bytes::copy_from_slice(value));
                Reply::Stored
            }
            Self::Get(key) => Reply::Value(state.get(key).cloned()),
            Self::Del(key) => Reply::Deleted(state.remove(key).is_some()),
        }
    }
}
