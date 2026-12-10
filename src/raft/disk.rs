use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::{Command, DurableState, Entry, Storage};
use crate::{record::crc32, sidecar, sync_parent};

const MAGIC: &[u8; 8] = b"METRAFT1";

/// An atomic, checksummed state file. Each update rewrites the log.
pub struct FileStorage {
    path: PathBuf,
    _lock: File,
}

impl FileStorage {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let filename = path
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing Raft filename"))?;
        let path = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .canonicalize()?
            .join(filename);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(sidecar(&path, ".lock"))?;
        lock.try_lock().map_err(io::Error::from)?;
        Ok(Self { path, _lock: lock })
    }
}

impl Storage for FileStorage {
    fn load(&mut self) -> io::Result<Option<DurableState>> {
        match fs::read(&self.path) {
            Ok(bytes) => decode(&bytes).map(Some),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn save(&mut self, state: &DurableState) -> io::Result<()> {
        let data = encode(state);
        let temp = sidecar(&self.path, ".tmp");
        let mut file = File::create(&temp)?;
        file.write_all(&data)?;
        file.sync_all()?;
        drop(file);
        fs::rename(temp, &self.path)?;
        sync_parent(&self.path)
    }
}

fn encode(state: &DurableState) -> Vec<u8> {
    let mut bytes = MAGIC.to_vec();
    for field in [
        state.node,
        state.term,
        state.voted_for.unwrap_or(0),
        state.commit as u64,
        state.members.len() as u64,
    ] {
        bytes.extend(field.to_le_bytes());
    }
    for id in &state.members {
        bytes.extend(id.to_le_bytes());
    }
    for entry in &state.log {
        write_entry(&mut bytes, entry);
    }
    bytes.extend(crc32(&[&bytes]).to_le_bytes());
    bytes
}

pub(super) fn write_entry(bytes: &mut Vec<u8>, entry: &Entry) {
    bytes.extend(entry.term.to_le_bytes());
    match &entry.command {
        None => bytes.push(0),
        Some(Command::Put { key, value }) => {
            bytes.push(1);
            write_bytes(bytes, key);
            write_bytes(bytes, value);
        }
        Some(Command::Delete { key }) => {
            bytes.push(2);
            write_bytes(bytes, key);
        }
    }
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u64).to_le_bytes());
    out.extend(bytes);
}

fn decode(bytes: &[u8]) -> io::Result<DurableState> {
    let end = bytes.len().checked_sub(4).ok_or_else(invalid)?;
    let (body, checksum) = bytes.split_at(end);
    if crc32(&[body]).to_le_bytes() != checksum {
        return Err(invalid());
    }
    let mut body = body.strip_prefix(MAGIC).ok_or_else(invalid)?;
    let node = read_u64(&mut body)?;
    let term = read_u64(&mut body)?;
    let vote = read_u64(&mut body)?;
    let voted_for = (vote > 0).then_some(vote);
    let commit = read_len(&mut body)?;
    let member_count = read_len(&mut body)?;
    if member_count > body.len() / 8 {
        return Err(invalid());
    }
    let members = (0..member_count)
        .map(|_| read_u64(&mut body))
        .collect::<io::Result<Vec<_>>>()?;
    if members.first() == Some(&0)
        || members.windows(2).any(|pair| pair[0] >= pair[1])
        || members.binary_search(&node).is_err()
        || voted_for.is_some_and(|id| term == 0 || members.binary_search(&id).is_err())
    {
        return Err(invalid());
    }

    let mut log = Vec::new();
    let mut prior_term = 0;
    while !body.is_empty() {
        let entry = read_entry(&mut body)?;
        if entry.term == 0 || entry.term < prior_term || entry.term > term {
            return Err(invalid());
        }
        prior_term = entry.term;
        log.push(entry);
    }
    if commit > log.len() {
        return Err(invalid());
    }
    Ok(DurableState {
        node,
        members,
        term,
        voted_for,
        log,
        commit,
    })
}

pub(super) fn read_entry(body: &mut &[u8]) -> io::Result<Entry> {
    let term = read_u64(body)?;
    let command = match take(body, 1)?[0] {
        0 => None,
        1 => Some(Command::Put {
            key: read_bytes(body)?,
            value: read_bytes(body)?,
        }),
        2 => Some(Command::Delete {
            key: read_bytes(body)?,
        }),
        _ => return Err(invalid()),
    };
    Ok(Entry { term, command })
}

fn take<'a>(input: &mut &'a [u8], length: usize) -> io::Result<&'a [u8]> {
    let (prefix, suffix) = input.split_at_checked(length).ok_or_else(invalid)?;
    *input = suffix;
    Ok(prefix)
}

pub(super) fn read_u64(input: &mut &[u8]) -> io::Result<u64> {
    Ok(u64::from_le_bytes(take(input, 8)?.try_into().unwrap()))
}

pub(super) fn read_len(input: &mut &[u8]) -> io::Result<usize> {
    read_u64(input)?.try_into().map_err(|_| invalid())
}

fn read_bytes(input: &mut &[u8]) -> io::Result<Vec<u8>> {
    let len = read_len(input)?;
    Ok(take(input, len)?.to_vec())
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Raft state file")
}
