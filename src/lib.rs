//! A single-node, append-only key-value store.

mod record;

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::path::Path;

use record::{Record, StoredRecord};

/// Stores byte keys and values in a log with an in-memory offset index.
pub struct Store {
    file: File,
    index: HashMap<Vec<u8>, u64>,
    end: u64,
}

impl Store {
    /// Creates a fresh log. Returns an error if the path already exists.
    pub fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        file.try_lock().map_err(io::Error::from)?;
        file.sync_all()?;
        #[cfg(unix)]
        {
            let parent = path.parent().filter(|dir| !dir.as_os_str().is_empty());
            File::open(parent.unwrap_or(Path::new(".")))?.sync_all()?;
        }
        Ok(Self {
            file,
            index: HashMap::new(),
            end: 0,
        })
    }

    /// Opens an existing log and rebuilds the index.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        file.try_lock().map_err(io::Error::from)?;
        let len = file.metadata()?.len();
        let mut index = HashMap::new();
        let mut end = 0;
        while end < len {
            let record = match StoredRecord::read_at(&mut file, end) {
                Ok(record) => record,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    file.set_len(end)?;
                    file.sync_all()?;
                    break;
                }
                Err(error) => return Err(error),
            };
            if record.value.is_some() {
                index.insert(record.key, end);
            } else {
                index.remove(&record.key);
            }
            end = file.stream_position()?;
        }
        Ok(Self { file, index, end })
    }

    /// Appends a value and makes it visible to subsequent reads.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        let offset = self.append(Record::Put { key, value })?;
        self.index.insert(key.to_vec(), offset);
        Ok(())
    }

    /// Reads the current value from its offset in the log.
    pub fn get(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let Some(&offset) = self.index.get(key) else {
            return Ok(None);
        };
        let record = StoredRecord::read_at(&mut self.file, offset)?;
        if record.key == key && record.value.is_some() {
            Ok(record.value)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "index points to the wrong record",
            ))
        }
    }

    /// Appends a deletion marker and removes the key from the index.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.append(Record::Delete { key })?;
        self.index.remove(key);
        Ok(())
    }

    fn append(&mut self, record: Record<'_>) -> io::Result<u64> {
        let offset = self.end;
        // A failed write may leave trailing bytes after the last complete record.
        self.file.set_len(offset)?;
        self.file.seek(SeekFrom::Start(offset))?;
        record.write_to(&mut self.file)?;
        let end = self.file.stream_position()?;
        self.file.sync_all()?;
        self.end = end;
        Ok(offset)
    }
}

#[cfg(test)]
mod tests;
