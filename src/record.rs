use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

const HEADER_LEN: usize = 9;
const PUT: u8 = 1;
const DELETE: u8 = 2;

// Each record is a tag, two little-endian u32 lengths, then key and value bytes.
pub(crate) enum Record<'a> {
    Put { key: &'a [u8], value: &'a [u8] },
    Delete { key: &'a [u8] },
}

impl Record<'_> {
    pub(crate) fn write_to(&self, file: &mut File) -> io::Result<()> {
        let (tag, key, value) = match self {
            Self::Put { key, value } => (PUT, *key, *value),
            Self::Delete { key } => (DELETE, *key, &[][..]),
        };
        let key_len = encode_len(key.len())?;
        let value_len = encode_len(value.len())?;

        let mut header = [0; HEADER_LEN];
        header[0] = tag;
        header[1..5].copy_from_slice(&key_len);
        header[5..9].copy_from_slice(&value_len);
        file.write_all(&header)?;
        file.write_all(key)?;
        file.write_all(value)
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
            PUT => true,
            DELETE if value_len == 0 => false,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid record header",
                ));
            }
        };

        let remaining = file
            .metadata()?
            .len()
            .saturating_sub(file.stream_position()?);
        if u64::from(key_len) + u64::from(value_len) > remaining {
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
