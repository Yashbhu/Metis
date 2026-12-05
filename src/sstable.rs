use std::fs::{File, OpenOptions};
use std::io::{self, Seek};
use std::path::Path;

use crate::record::{Record, StoredRecord};

const INDEX_STRIDE: usize = 16;

pub(crate) struct Table {
    file: File,
    len: u64,
    entries: usize,
    index: Vec<(Vec<u8>, u64)>,
}

impl Table {
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        Ok(Self {
            file,
            len: 0,
            entries: 0,
            index: Vec::new(),
        })
    }

    pub(crate) fn append(&mut self, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        let record = match value {
            Some(value) => Record::Put { key, value },
            None => Record::Delete { key },
        };
        record.write_to(&mut self.file)?;
        let end = self.file.stream_position()?;
        self.index_key(key, self.len);
        self.len = end;
        Ok(())
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    fn index_key(&mut self, key: &[u8], offset: u64) {
        if self.entries.is_multiple_of(INDEX_STRIDE) {
            self.index.push((key.to_vec(), offset));
        }
        self.entries += 1;
    }

    fn offset_for(&self, key: &[u8]) -> u64 {
        let next = self
            .index
            .partition_point(|(sample, _)| sample.as_slice() <= key);
        self.index[..next].last().map_or(0, |(_, offset)| *offset)
    }

    pub(crate) fn get(&mut self, key: &[u8]) -> io::Result<Option<StoredRecord>> {
        let mut offset = self.offset_for(key);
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
