use std::fs;
use std::io;
use std::path::Path;

use crate::record::crc32;

const MAGIC: &[u8; 8] = b"METIS001";

#[derive(Default)]
pub(crate) struct Manifest {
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
        if bytes.len() < 20 || !bytes.starts_with(MAGIC) {
            return Err(invalid());
        }
        let (body, checksum) = bytes.split_at(bytes.len() - 4);
        if crc32(&[body]).to_le_bytes() != checksum {
            return Err(invalid());
        }

        let number = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap());
        let checkpoint = number(&body[8..16]);
        let entries = body[16..].chunks_exact(16);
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
        Ok(Self { checkpoint, tables })
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend(self.checkpoint.to_le_bytes());
        for (id, len) in &self.tables {
            bytes.extend(id.to_le_bytes());
            bytes.extend(len.to_le_bytes());
        }
        bytes.extend(crc32(&[&bytes]).to_le_bytes());
        bytes
    }
}
