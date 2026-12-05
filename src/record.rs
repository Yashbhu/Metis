use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

const HEADER_LEN: usize = 9;
const PUT: u8 = 1;
const DELETE: u8 = 2;

const CHECKSUMMED_PUT: u8 = 3;
const CHECKSUMMED_DELETE: u8 = 4;

// Current records check the header before trusting its lengths, then check the payload.
pub(crate) enum Record<'a> {
    Put { key: &'a [u8], value: &'a [u8] },
    Delete { key: &'a [u8] },
}

impl Record<'_> {
    pub(crate) fn write_to(&self, file: &mut File) -> io::Result<()> {
        let (tag, key, value) = match self {
            Self::Put { key, value } => (CHECKSUMMED_PUT, *key, *value),
            Self::Delete { key } => (CHECKSUMMED_DELETE, *key, &[][..]),
        };
        let key_len = encode_len(key.len())?;
        let value_len = encode_len(value.len())?;

        let mut header = [0; HEADER_LEN];
        header[0] = tag;
        header[1..5].copy_from_slice(&key_len);
        header[5..9].copy_from_slice(&value_len);
        file.write_all(&header)?;
        file.write_all(&crc32(&[&header]).to_le_bytes())?;
        file.write_all(key)?;
        file.write_all(value)?;
        file.write_all(&crc32(&[key, value]).to_le_bytes())
    }
}

pub(crate) struct StoredRecord {
    pub(crate) key: Vec<u8>,
    pub(crate) value: Option<Vec<u8>>,
}

impl StoredRecord {
    pub(crate) fn read_at(file: &mut File, offset: u64) -> io::Result<Self> {
        file.seek(SeekFrom::Start(offset))?;
        let mut header = [0; HEADER_LEN];
        file.read_exact(&mut header)?;

        let key_len = u32::from_le_bytes(header[1..5].try_into().unwrap());
        let value_len = u32::from_le_bytes(header[5..9].try_into().unwrap());
        let is_put = match header[0] {
            PUT | CHECKSUMMED_PUT => true,
            DELETE | CHECKSUMMED_DELETE if value_len == 0 => false,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid record header",
                ));
            }
        };

        let checksummed = matches!(header[0], CHECKSUMMED_PUT | CHECKSUMMED_DELETE);
        if checksummed {
            verify_checksum(file, &[&header])?;
        }

        let remaining = file
            .metadata()?
            .len()
            .saturating_sub(file.stream_position()?);
        let trailer_len = if checksummed { 4 } else { 0 };
        if u64::from(key_len) + u64::from(value_len) + trailer_len > remaining {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incomplete record body",
            ));
        }

        let key = read_bytes(file, key_len)?;
        let value = if is_put {
            Some(read_bytes(file, value_len)?)
        } else {
            None
        };
        if checksummed {
            verify_checksum(file, &[&key, value.as_deref().unwrap_or_default()])?;
        }
        Ok(Self { key, value })
    }
}

fn encode_len(len: usize) -> io::Result<[u8; 4]> {
    u32::try_from(len).map(u32::to_le_bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "record field exceeds u32 length",
        )
    })
}

fn read_bytes(file: &mut File, len: u32) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len as usize)
        .map_err(io::Error::other)?;
    bytes.resize(len as usize, 0);
    file.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn verify_checksum(file: &mut File, parts: &[&[u8]]) -> io::Result<()> {
    let mut expected = [0; 4];
    file.read_exact(&mut expected)?;
    if u32::from_le_bytes(expected) != crc32(parts) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "log checksum mismatch",
        ));
    }
    Ok(())
}

pub(crate) fn crc32(parts: &[&[u8]]) -> u32 {
    let mut crc = u32::MAX;
    for &part in parts {
        for &byte in part {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let polynomial = if crc & 1 == 0 { 0 } else { 0xedb88320 };
                crc = (crc >> 1) ^ polynomial;
            }
        }
    }
    !crc
}
