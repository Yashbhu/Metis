//! A single-node, append-only key-value store.

mod merge;
mod record;
mod sstable;

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use record::{Record, StoredRecord};
use sstable::Table;

/// Stores byte keys and values in a log with a sorted in-memory table.
pub struct Store {
    file: File,
    memtable: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    end: u64,
    path: PathBuf,
    tables: Vec<(u64, Table)>,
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
            memtable: BTreeMap::new(),
            end: 0,
            path: path.canonicalize()?,
            tables: Vec::new(),
        })
    }

    /// Opens an existing log and rebuilds the memtable.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().canonicalize()?;
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        file.try_lock().map_err(io::Error::from)?;
        let len = file.metadata()?.len();
        let mut memtable = BTreeMap::new();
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
            memtable.insert(record.key, record.value);
            end = file.stream_position()?;
        }
        Ok(Self {
            file,
            memtable,
            end,
            path,
            tables: Vec::new(),
        })
    }

    /// Appends a value and makes it visible to subsequent reads.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.append(Record::Put { key, value })?;
        self.memtable.insert(key.to_vec(), Some(value.to_vec()));
        Ok(())
    }

    /// Reads the current value, checking newer data first.
    pub fn get(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        if let Some(value) = self.memtable.get(key) {
            return Ok(value.clone());
        }
        for (_, table) in self.tables.iter_mut().rev() {
            if let Some(record) = table.get(key)? {
                return Ok(record.value);
            }
        }
        Ok(None)
    }

    /// Returns live entries in bytewise key order for the half-open range.
    pub fn scan(&mut self, start: &[u8], end: &[u8]) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if start > end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reversed scan bounds",
            ));
        }
        let memory = self
            .memtable
            .range::<[u8], _>((
                std::ops::Bound::Included(start),
                std::ops::Bound::Excluded(end),
            ))
            .map(|(key, value)| {
                Ok(StoredRecord {
                    key: key.clone(),
                    value: value.clone(),
                })
            });
        let mut sources: Vec<merge::Source<'_>> = vec![Box::new(memory)];
        for (_, table) in self.tables.iter_mut().rev() {
            sources.push(Box::new(table.iter_from(start).skip_while(|record| {
                record
                    .as_ref()
                    .is_ok_and(|record| record.key.as_slice() < start)
            })));
        }

        let mut rows = Vec::new();
        merge::visit(sources, Some(end), |key, value| {
            if let Some(value) = value {
                rows.push((key, value));
            }
            Ok(())
        })?;
        Ok(rows)
    }

    /// Flushes the current memtable to an immutable sorted file.
    pub fn flush(&mut self) -> io::Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }
        let (id, mut table) = self.create_table()?;
        for (key, value) in &self.memtable {
            table.append(key, value.as_deref())?;
        }
        table.sync()?;
        self.tables.push((id, table));
        self.memtable.clear();
        Ok(())
    }

    fn create_table(&self) -> io::Result<(u64, Table)> {
        let mut id = self.tables.last().map_or(0, |(id, _)| *id);
        loop {
            id = id
                .checked_add(1)
                .ok_or_else(|| io::Error::other("table IDs exhausted"))?;
            match Table::create(&self.table_path(id)) {
                Ok(table) => return Ok((id, table)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
    }

    fn table_path(&self, id: u64) -> PathBuf {
        self.sidecar(&format!(".sst.{id}"))
    }

    fn sidecar(&self, suffix: &str) -> PathBuf {
        let mut path = self.path.as_os_str().to_owned();
        path.push(suffix);
        path.into()
    }

    /// Appends a deletion marker and records the tombstone in the memtable.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.append(Record::Delete { key })?;
        self.memtable.insert(key.to_vec(), None);
        Ok(())
    }

    fn append(&mut self, record: Record<'_>) -> io::Result<()> {
        let offset = self.end;
        // A failed write may leave trailing bytes after the last complete record.
        self.file.set_len(offset)?;
        self.file.seek(SeekFrom::Start(offset))?;
        record.write_to(&mut self.file)?;
        let end = self.file.stream_position()?;
        self.file.sync_all()?;
        self.end = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
