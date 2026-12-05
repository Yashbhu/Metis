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
        Self(std::env::temp_dir().join(format!(
            "metis-{name}-{}-{timestamp}.log",
            std::process::id()
        )))
    }
}

impl Drop for TestLog {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[test]
fn interleaved_reads_writes_and_deletes_preserve_offsets() {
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

    assert_eq!(
        fs::read(&log.0).unwrap(),
        [
            &[1, 1, 0, 0, 0, 1, 0, 0, 0, 0, 255][..],
            &[1, 0, 0, 0, 0, 0, 0, 0, 0],
            &[2, 1, 0, 0, 0, 0, 0, 0, 0, 0],
        ]
        .concat()
    );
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
