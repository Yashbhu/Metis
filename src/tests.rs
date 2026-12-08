use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use super::Store;

struct TestLog(PathBuf);

impl TestLog {
    fn new(name: &str) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "metis-{name}-{}-{timestamp}.log",
            std::process::id()
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir.join("store.log"))
    }
}

impl Drop for TestLog {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.parent().unwrap());
    }
}

#[test]
fn interleaved_reads_writes_and_deletes_return_latest_value() {
    let log = TestLog::new("offsets");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"old").unwrap();
    store.put(b"b", b"keep").unwrap();
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"old"[..]));

    store.put(b"a", b"new").unwrap();
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"new"[..]));
    store.delete(b"a").unwrap();
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"keep"[..]));

    store.put(b"a", b"back").unwrap();
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"back"[..]));
}

#[test]
fn log_encodes_binary_values_empty_values_and_deletions() {
    let log = TestLog::new("records");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"\0", b"\xff").unwrap();
    assert_eq!(store.get(b"\0").unwrap().as_deref(), Some(&[255][..]));
    store.put(b"", b"").unwrap();
    assert_eq!(store.get(b"").unwrap().as_deref(), Some(&[][..]));
    store.delete(b"\0").unwrap();

    drop(store);
    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(store.get(b"\0").unwrap(), None);
    assert_eq!(store.get(b"").unwrap().as_deref(), Some(&[][..]));
    assert_eq!(
        Store::create(&log.0).err().unwrap().kind(),
        ErrorKind::AlreadyExists
    );
}

#[test]
fn reopening_replays_overwrites_and_deletions() {
    let log = TestLog::new("replay");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"old").unwrap();
    store.put(b"a", b"new").unwrap();
    store.put(b"b", b"gone").unwrap();
    store.delete(b"b").unwrap();
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(store.get(b"b").unwrap(), None);
    store.put(b"c", b"appended").unwrap();
    drop(store);
    assert_eq!(
        Store::open(&log.0).unwrap().get(b"c").unwrap().as_deref(),
        Some(&b"appended"[..])
    );
}

#[test]
fn reads_legacy_records_and_recovers_every_partial_tail() {
    let log = TestLog::new("tail");
    let legacy = [1, 1, 0, 0, 0, 1, 0, 0, 0, b'a', b'v'];
    fs::write(&log.0, legacy).unwrap();
    let mut store = Store::open(&log.0).unwrap();
    store.put(b"b", b"new").unwrap();
    drop(store);
    let complete = fs::read(&log.0).unwrap();

    for cut in legacy.len() + 1..complete.len() {
        fs::write(&log.0, &complete[..cut]).unwrap();
        let mut store = Store::open(&log.0).unwrap();
        assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"v"[..]));
        assert_eq!(store.get(b"b").unwrap(), None);
        assert_eq!(fs::read(&log.0).unwrap(), legacy);
    }
}

#[test]
fn rejects_corrupt_header_and_payload_without_truncating() {
    let log = TestLog::new("corrupt");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"v").unwrap();
    store.put(b"b", b"other").unwrap();
    drop(store);
    let original = fs::read(&log.0).unwrap();
    for offset in [1, 14] {
        let mut corrupt = original.clone();
        corrupt[offset] ^= 0x80;
        fs::write(&log.0, &corrupt).unwrap();
        assert_eq!(
            Store::open(&log.0).err().unwrap().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(fs::read(&log.0).unwrap(), corrupt);
    }
}

#[test]
fn replay_restores_sorted_values_and_tombstones() {
    let log = TestLog::new("memtable");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"z", b"old").unwrap();
    store.put(b"a", b"").unwrap();
    store.delete(b"z").unwrap();
    store.put(b"m", b"new").unwrap();
    drop(store);

    let store = Store::open(&log.0).unwrap();
    let entries: Vec<_> = store.memtable.iter().collect();
    assert_eq!(
        entries,
        vec![
            (&b"a"[..], Some(&b""[..])),
            (&b"m"[..], Some(&b"new"[..])),
            (&b"z"[..], None),
        ]
    );
}

#[test]
fn flush_reads_values_and_tombstones_from_sorted_files() {
    let log = TestLog::new("flush");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"z", b"last").unwrap();
    store.put(b"a", b"first").unwrap();
    store.flush().unwrap();
    assert!(store.memtable.iter().next().is_none());
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"first"[..]));
    assert_eq!(store.get(b"z").unwrap().as_deref(), Some(&b"last"[..]));
    store.delete(b"a").unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(b"a").unwrap(), None);
}

#[test]
fn sparse_index_reads_across_sample_boundaries() {
    let log = TestLog::new("sparse");
    let mut store = Store::create(&log.0).unwrap();
    for key in 1..=40 {
        store.put(&[key * 2], &[key]).unwrap();
    }
    store.flush().unwrap();
    for key in 1..=40 {
        assert_eq!(store.get(&[key * 2]).unwrap(), Some(vec![key]));
        assert_eq!(store.get(&[key * 2 - 1]).unwrap(), None);
    }
    assert_eq!(store.get(&[81]).unwrap(), None);
}

#[test]
fn scan_merges_tables_and_memtable_with_half_open_bounds() {
    let log = TestLog::new("scan");
    let mut store = Store::create(&log.0).unwrap();
    for key in b"abcdf" {
        store.put(&[*key], b"old").unwrap();
    }
    store.flush().unwrap();
    store.put(b"b", b"new").unwrap();
    store.delete(b"c").unwrap();
    store.flush().unwrap();
    store.delete(b"d").unwrap();
    store.put(b"e", b"memory").unwrap();

    assert_eq!(
        store.scan(b"b", b"f").unwrap(),
        vec![
            (b"b".to_vec(), b"new".to_vec()),
            (b"e".to_vec(), b"memory".to_vec()),
        ]
    );
    assert!(store.scan(b"b", b"b").unwrap().is_empty());
    assert_eq!(
        store.scan(b"z", b"a").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn interrupted_flush_leaves_the_manifest_and_wal_authoritative() {
    let log = TestLog::new("flush-recovery");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"flushed").unwrap();
    store.flush().unwrap();
    store.put(b"b", b"wal").unwrap();
    store.delete(b"a").unwrap();

    let (orphan, mut table) = store.create_table().unwrap();
    table.append(b"b", Some(b"unpublished")).unwrap();
    table.sync().unwrap();
    fs::write(super::sidecar(&store.path, ".manifest.tmp"), b"partial").unwrap();
    drop(table);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(store.tables.len(), 1);
    assert_eq!(store.memtable.iter().count(), 2);
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"wal"[..]));
    store.flush().unwrap();
    assert!(store.tables.last().unwrap().0 > orphan);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert!(store.memtable.iter().next().is_none());
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"wal"[..]));
}

#[test]
fn compaction_preserves_reads_and_eliminates_obsolete_tables() {
    let log = TestLog::new("compact");
    let mut store = Store::create(&log.0).unwrap();
    for key in [b"a", b"b", b"c", b"d"] {
        store.put(key, b"first").unwrap();
    }
    store.flush().unwrap();
    store.delete(b"a").unwrap();
    store.put(b"b", b"second").unwrap();
    store.flush().unwrap();
    store.delete(b"c").unwrap();
    store.put(b"d", b"memory").unwrap();
    let expected = store.scan(b"", b"z").unwrap();
    let old_paths: Vec<_> = store
        .tables
        .iter()
        .map(|(id, _)| super::table_path(&store.path, *id))
        .collect();

    store.compact().unwrap();
    assert_eq!(store.tables.len(), 1);
    assert!(old_paths.iter().all(|path| !path.exists()));
    assert!(store.tables[0].1.get(b"a").unwrap().is_none());
    assert_eq!(store.scan(b"", b"z").unwrap(), expected);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(store.tables.len(), 1);
    assert_eq!(store.scan(b"", b"z").unwrap(), expected);
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"c").unwrap(), None);
}

#[test]
fn compaction_recovers_on_each_side_of_manifest_publication() {
    let log = TestLog::new("compact-recovery");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"old").unwrap();
    store.put(b"b", b"disk").unwrap();
    store.flush().unwrap();
    store.delete(b"a").unwrap();
    store.flush().unwrap();
    store.put(b"c", b"wal").unwrap();
    let expected = store.scan(b"", b"z").unwrap();

    let (id, output) = store.build_compaction().unwrap();
    let len = output.len();
    drop(output);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(store.tables.len(), 2);
    assert_eq!(store.scan(b"", b"z").unwrap(), expected);

    // Publish the replacement but leave both old files on disk, as a crash could.
    store
        .publish(super::Manifest {
            wal: store.wal,
            checkpoint: store.checkpoint,
            tables: vec![(id, len)],
        })
        .unwrap();
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(store.tables.len(), 1);
    assert_eq!(store.tables[0].0, id);
    assert_eq!(store.scan(b"", b"z").unwrap(), expected);
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"disk"[..]));
    assert_eq!(store.get(b"c").unwrap().as_deref(), Some(&b"wal"[..]));
}

#[test]
fn rejects_a_table_truncated_at_a_record_boundary() {
    let log = TestLog::new("table-truncation");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"one").unwrap();
    store.flush().unwrap();
    let path = super::table_path(&store.path, store.tables[0].0);
    drop(store);
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(0)
        .unwrap();
    assert_eq!(
        Store::open(&log.0).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn rotates_legacy_wal_and_preserves_the_lock_and_unflushed_suffix() {
    let log = TestLog::new("legacy-rotation");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"checkpointed").unwrap();

    // A v1 manifest refers to a checkpoint in the original WAL.
    let (id, mut table) = store.create_table().unwrap();
    table.append(b"a", Some(b"checkpointed")).unwrap();
    table.sync().unwrap();
    let checkpoint = store.end;
    store
        .publish(super::Manifest {
            wal: None,
            checkpoint,
            tables: vec![(id, table.len())],
        })
        .unwrap();
    drop(table);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert!(store.memtable.iter().next().is_none());
    store.delete(b"a").unwrap();
    store.put(b"b", b"new").unwrap();
    store.flush().unwrap();
    assert_eq!(fs::metadata(&log.0).unwrap().len(), 0);
    assert!(Store::open(&log.0).is_err());

    let old = super::wal_path(&store.path, store.wal.unwrap());
    store.put(b"c", b"rotate again").unwrap();
    store.flush().unwrap();
    assert!(!old.exists());

    let current = super::wal_path(&store.path, store.wal.unwrap());
    store.put(b"d", b"unflushed").unwrap();
    let orphan = super::wal_path(&store.path, store.wal.unwrap() + 1);
    fs::write(&orphan, b"unpublished generation").unwrap();
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert!(!orphan.exists());
    assert!(current.exists());
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(
        store.get(b"c").unwrap().as_deref(),
        Some(&b"rotate again"[..])
    );
    assert_eq!(store.get(b"d").unwrap().as_deref(), Some(&b"unflushed"[..]));
}

#[test]
fn flushes_and_compacts_automatically_at_thresholds() {
    let log = TestLog::new("automatic-maintenance");
    let mut store = Store::create(&log.0).unwrap();
    store.flush_bytes = 1;
    store.put(b"a", b"old").unwrap();
    assert!(store.memtable.iter().next().is_none());
    assert_eq!(store.tables.len(), 1);
    store.put(b"b", b"keep").unwrap();
    store.put(b"a", b"new").unwrap();
    store.delete(b"a").unwrap();
    assert_eq!(store.tables.len(), 1);
    assert_eq!(store.file.metadata().unwrap().len(), 0);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(
        store.scan(b"", b"z").unwrap(),
        vec![(b"b".to_vec(), b"keep".to_vec())]
    );
}

#[test]
fn failed_wal_publication_keeps_acknowledged_data_recoverable() {
    let log = TestLog::new("failed-publication");
    let mut store = Store::create(&log.0).unwrap();
    store.put(b"a", b"acknowledged").unwrap();
    let previous = fs::read(&log.0).unwrap();
    let temporary = super::sidecar(&store.path, ".manifest.tmp");
    fs::create_dir(&temporary).unwrap();
    assert!(store.flush().is_err());
    assert_eq!(fs::read(&log.0).unwrap(), previous);
    drop(store);

    let mut store = Store::open(&log.0).unwrap();
    assert_eq!(
        store.get(b"a").unwrap().as_deref(),
        Some(&b"acknowledged"[..])
    );
    fs::remove_dir(temporary).unwrap();
    store.flush().unwrap();
    assert_eq!(fs::metadata(&log.0).unwrap().len(), 0);
}
