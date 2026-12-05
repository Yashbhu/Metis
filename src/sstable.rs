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

    pub(crate) fn open(path: &Path, expected_len: u64) -> io::Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid sorted table");
        if len != expected_len {
            return Err(invalid());
        }
        let mut table = Self {
            file,
            len,
            entries: 0,
            index: Vec::new(),
        };
        let mut previous: Option<Vec<u8>> = None;
        let mut offset = 0;
        while offset < len {
            let record = StoredRecord::read_at(&mut table.file, offset)?;
            if previous.as_ref().is_some_and(|key| *key >= record.key) {
                return Err(invalid());
            }
            table.index_key(&record.key, offset);
            previous = Some(record.key);
            offset = table.file.stream_position()?;
        }
        Ok(table)
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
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
        self.iter_from(key)
            .find(|record| {
                !record
                    .as_ref()
                    .is_ok_and(|record| record.key.as_slice() < key)
            })
            .transpose()
            .map(|record| record.filter(|record| record.key == key))
    }

    pub(crate) fn iter_from(
        &mut self,
        key: &[u8],
    ) -> impl Iterator<Item = io::Result<StoredRecord>> + use<'_> {
        let mut offset = self.offset_for(key);
        std::iter::from_fn(move || {
            if offset >= self.len {
                return None;
            }
            let result = StoredRecord::read_at(&mut self.file, offset).and_then(|record| {
                offset = self.file.stream_position()?;
                Ok(record)
            });
            if result.is_err() {
                offset = self.len;
            }
            Some(result)
        })
    }
}
