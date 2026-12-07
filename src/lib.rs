//! A single-node LSM key-value store.

mod manifest;
mod merge;
mod record;
mod sstable;

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use manifest::Manifest;
use record::{Record, StoredRecord};
use sstable::Table;

const FLUSH_BYTES: u64 = 4 * 1024 * 1024;
const COMPACT_TABLES: usize = 4;

/// Stores byte keys and values in a log with a sorted in-memory table.
pub struct Store {
    base: File,
    file: File,
    wal: Option<u64>,
    publication_failed: bool,
    flush_bytes: u64,
    memtable: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    end: u64,
    checkpoint: u64,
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
        sync_parent(path)?;
        Ok(Self {
            base: file.try_clone()?,
            file,
            wal: None,
            publication_failed: false,
            flush_bytes: FLUSH_BYTES,
            memtable: BTreeMap::new(),
            end: 0,
            checkpoint: 0,
            path: path.canonicalize()?,
            tables: Vec::new(),
        })
    }

    /// Opens an existing log and rebuilds the memtable.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().canonicalize()?;
        let base = OpenOptions::new().read(true).write(true).open(&path)?;
        base.try_lock().map_err(io::Error::from)?;
        let manifest = Manifest::read(&sidecar(&path, ".manifest"))?;
        let mut file = match manifest.wal {
            Some(id) => OpenOptions::new()
                .read(true)
                .write(true)
                .open(wal_path(&path, id))?,
            None => base.try_clone()?,
        };
        let len = file.metadata()?.len();
        let mut memtable = BTreeMap::new();
        if manifest.checkpoint > len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL is shorter than its checkpoint",
            ));
        }
        let mut tables = Vec::new();
        for (id, length) in manifest.tables {
            let table = Table::open(&table_path(&path, id), length)?;
            tables.push((id, table));
        }
        let mut end = manifest.checkpoint;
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
        let store = Self {
            base,
            file,
            wal: manifest.wal,
            publication_failed: false,
            flush_bytes: FLUSH_BYTES,
            memtable,
            end,
            checkpoint: manifest.checkpoint,
            path,
            tables,
        };
        if store.wal.is_some() && sync_parent(&store.path).is_ok() {
            store.reclaim_wals();
        }
        Ok(store)
    }

    /// Appends a value and makes it visible to subsequent reads.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.append(Record::Put { key, value })?;
        self.memtable.insert(key.to_vec(), Some(value.to_vec()));
        self.after_write()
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
        self.check_publication()?;
        if self.end == 0 {
            return Ok(());
        }
        if self.end == self.checkpoint {
            return self.rotate_wal(None);
        }
        let (id, mut table) = self.create_table()?;
        for (key, value) in &self.memtable {
            table.append(key, value.as_deref())?;
        }
        table.sync()?;
        self.rotate_wal(Some((id, table)))
    }

    fn rotate_wal(&mut self, table: Option<(u64, Table)>) -> io::Result<()> {
        let mut id = self.wal.unwrap_or(0);
        let file = loop {
            id = id
                .checked_add(1)
                .ok_or_else(|| io::Error::other("WAL IDs exhausted"))?;
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(wal_path(&self.path, id))
            {
                Ok(file) => break file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        };
        file.sync_all()?;
        let tables = self
            .tables
            .iter()
            .chain(table.iter())
            .map(|(id, table)| (*id, table.len()))
            .collect();
        self.publish(Manifest {
            wal: Some(id),
            checkpoint: 0,
            tables,
        })?;
        self.file = file;
        self.wal = Some(id);
        self.tables.extend(table);
        self.end = 0;
        self.checkpoint = 0;
        self.memtable.clear();
        self.reclaim_wals();
        Ok(())
    }

    fn reclaim_wals(&self) {
        // The base inode remains locked even after its legacy contents are reclaimed.
        if self
            .base
            .metadata()
            .is_ok_and(|metadata| metadata.len() != 0)
            && self.base.set_len(0).is_ok()
        {
            let _ = self.base.sync_all();
        }

        // Sweep inactive generations, including files from interrupted rotations.
        let prefix_path = sidecar(&self.path, ".wal.");
        let prefix = prefix_path.file_name().unwrap().as_encoded_bytes();
        if let Ok(entries) = fs::read_dir(self.path.parent().unwrap()) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let id = name
                    .as_encoded_bytes()
                    .strip_prefix(prefix)
                    .and_then(|suffix| std::str::from_utf8(suffix).ok())
                    .and_then(|suffix| suffix.parse::<u64>().ok());
                if let Some(id) = id
                    && Some(id) != self.wal
                    && entry.path() == wal_path(&self.path, id)
                {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
    }

    /// Merges all active sorted files into one. Unflushed writes stay in memory and the WAL.
    pub fn compact(&mut self) -> io::Result<()> {
        self.check_publication()?;
        if self.tables.len() < 2 {
            return Ok(());
        }
        let (id, table) = self.build_compaction()?;
        self.publish(Manifest {
            wal: self.wal,
            checkpoint: self.checkpoint,
            tables: vec![(id, table.len())],
        })?;
        let old_tables = std::mem::replace(&mut self.tables, vec![(id, table)]);
        for (old_id, old_table) in old_tables {
            drop(old_table);
            // Cleanup can be retried independently. Recovery only opens manifest entries.
            let _ = fs::remove_file(table_path(&self.path, old_id));
        }
        Ok(())
    }

    fn build_compaction(&mut self) -> io::Result<(u64, Table)> {
        let (id, mut output) = self.create_table()?;
        let sources = self
            .tables
            .iter_mut()
            .rev()
            .map(|(_, table)| Box::new(table.iter_from(b"")) as merge::Source<'_>)
            .collect();
        merge::visit(sources, None, |key, value| {
            // All older tables participate, so a deleted key cannot reappear.
            if let Some(value) = value {
                output.append(&key, Some(&value))?;
            }
            Ok(())
        })?;
        output.sync()?;
        Ok((id, output))
    }

    fn create_table(&self) -> io::Result<(u64, Table)> {
        let mut id = self.tables.last().map_or(0, |(id, _)| *id);
        loop {
            id = id
                .checked_add(1)
                .ok_or_else(|| io::Error::other("table IDs exhausted"))?;
            match Table::create(&table_path(&self.path, id)) {
                Ok(table) => return Ok((id, table)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
    }

    fn publish(&mut self, manifest: Manifest) -> io::Result<()> {
        // A durable manifest must never point to a table whose directory entry can disappear.
        sync_parent(&self.path)?;
        let temporary = sidecar(&self.path, ".manifest.tmp");
        let mut file = File::create(&temporary)?;
        file.write_all(&manifest.encode())?;
        file.sync_all()?;
        drop(file);
        fs::rename(temporary, sidecar(&self.path, ".manifest"))?;
        let result = sync_parent(&self.path);
        // The rename may survive a failed directory sync. Reopen before any further writes.
        self.publication_failed = result.is_err();
        result
    }

    fn check_publication(&self) -> io::Result<()> {
        if self.publication_failed {
            return Err(io::Error::other(
                "manifest publication uncertain, reopen the store",
            ));
        }
        Ok(())
    }

    fn after_write(&mut self) -> io::Result<()> {
        let maintenance = (|| -> io::Result<()> {
            if self.end >= self.flush_bytes {
                self.flush()?;
            }
            if self.tables.len() >= COMPACT_TABLES {
                self.compact()?;
            }
            Ok(())
        })();
        maintenance.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("write synced, maintenance failed: {error}"),
            )
        })
    }

    /// Appends a deletion marker and records the tombstone in the memtable.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.append(Record::Delete { key })?;
        self.memtable.insert(key.to_vec(), None);
        self.after_write()
    }

    fn append(&mut self, record: Record<'_>) -> io::Result<()> {
        self.check_publication()?;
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

fn wal_path(path: &Path, id: u64) -> PathBuf {
    sidecar(path, &format!(".wal.{id}"))
}

fn table_path(path: &Path, id: u64) -> PathBuf {
    sidecar(path, &format!(".sst.{id}"))
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut result = path.as_os_str().to_owned();
    result.push(suffix);
    result.into()
}

fn sync_parent(_path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = _path.parent().filter(|dir| !dir.as_os_str().is_empty());
        File::open(parent.unwrap_or(Path::new(".")))?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
