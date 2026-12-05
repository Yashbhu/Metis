use std::fs::{File, OpenOptions};
use std::io::{self, Seek};
use std::path::Path;

use crate::record::{Record, StoredRecord};

pub(crate) struct Table {
    file: File,
    len: u64,
}

impl Table {
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        Ok(Self { file, len: 0 })
    }

    pub(crate) fn append(&mut self, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        let record = match value {
            Some(value) => Record::Put { key, value },
            None => Record::Delete { key },
        };
        record.write_to(&mut self.file)?;
        self.len = self.file.stream_position()?;
        Ok(())
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    pub(crate) fn get(&mut self, key: &[u8]) -> io::Result<Option<StoredRecord>> {
        let mut offset = 0;
        while offset < self.len {
            let record = StoredRecord::read_at(&mut self.file, offset)?;
            match record.key.as_slice().cmp(key) {
                std::cmp::Ordering::Equal => return Ok(Some(record)),
                std::cmp::Ordering::Greater => break,
                std::cmp::Ordering::Less => offset = self.file.stream_position()?,
            }
        }
        Ok(None)
    }
}
