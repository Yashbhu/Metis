use std::hint::black_box;
use std::io;
use std::path::Path;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use metis::Store;

const KEYS: u32 = 512;
const POINT_READS: u32 = 10_000;
const SCANS: u32 = 200;
const SCAN_WIDTH: u32 = 128;

fn main() -> io::Result<()> {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("metis-bench-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let result = benchmark(&dir.join("store.log"));
    let cleanup = std::fs::remove_dir_all(dir);
    result.and(cleanup)
}

fn benchmark(path: &Path) -> io::Result<()> {
    let mut store = Store::create(path)?;
    let value = [7; 128];
    let start = Instant::now();
    for key in 0..KEYS {
        store.put(&key.to_be_bytes(), &value)?;
    }
    report("synced writes", KEYS, start);
    store.flush()?;

    for key in (0..KEYS).step_by(2) {
        store.put(&key.to_be_bytes(), &value)?;
    }
    store.flush()?;
    reads(&mut store, "two tables")?;
    store.compact()?;
    reads(&mut store, "after compaction")
}

fn reads(store: &mut Store, label: &str) -> io::Result<()> {
    let start = Instant::now();
    for i in 0..POINT_READS {
        let key = ((i * 97) % KEYS).to_be_bytes();
        black_box(store.get(&key)?);
    }
    report(&format!("point reads ({label})"), POINT_READS, start);

    let start = Instant::now();
    for i in 0..SCANS {
        let low = (i * 97) % (KEYS - SCAN_WIDTH + 1);
        black_box(store.scan(&low.to_be_bytes(), &(low + SCAN_WIDTH).to_be_bytes())?);
    }
    report(&format!("128-key scans ({label})"), SCANS, start);
    Ok(())
}

fn report(label: &str, operations: u32, start: Instant) {
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "{label}: {:.0} ops/s ({operations} operations)",
        f64::from(operations) / elapsed
    );
}
