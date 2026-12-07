use std::fs;
use std::io;
use std::path::Path;

use crate::record::crc32;

const V1: &[u8; 8] = b"METIS001";
const V2: &[u8; 8] = b"METIS002";

#[derive(Default)]
pub(crate) struct Manifest {
    pub(crate) wal: Option<u64>,
    pub(crate) checkpoint: u64,
    pub(crate) tables: Vec<(u64, u64)>,
}

impl Manifest {
    pub(crate) fn read(path: &Path) -> io::Result<Self> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid manifest");
        if bytes.len() < 20 {
            return Err(invalid());
        }
        let (body, checksum) = bytes.split_at(bytes.len() - 4);
        if crc32(&[body]).to_le_bytes() != checksum {
            return Err(invalid());
        }

        let number = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap());
        let (wal, checkpoint, entries) = match &body[..8] {
            magic if magic == V1 => (None, number(&body[8..16]), &body[16..]),
            magic if magic == V2 && body.len() >= 16 => {
                let id = number(&body[8..16]);
                if id == 0 {
                    return Err(invalid());
                }
                (Some(id), 0, &body[16..])
            }
            _ => return Err(invalid()),
        };
        let entries = entries.chunks_exact(16);
        if !entries.remainder().is_empty() {
            return Err(invalid());
        }
        let mut tables = Vec::new();
        let mut previous = 0;
        for entry in entries {
            let id = number(&entry[..8]);
            if id <= previous {
                return Err(invalid());
            }
            tables.push((id, number(&entry[8..])));
            previous = id;
        }
        Ok(Self {
            wal,
            checkpoint,
            tables,
        })
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = if self.wal.is_some() { V2 } else { V1 }.to_vec();
        bytes.extend(self.wal.unwrap_or(self.checkpoint).to_le_bytes());
        for (id, len) in &self.tables {
            bytes.extend(id.to_le_bytes());
            bytes.extend(len.to_le_bytes());
        }
        bytes.extend(crc32(&[&bytes]).to_le_bytes());
        bytes
    }
}
