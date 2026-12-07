# Metis

Metis is a single-node Rust key-value database with a write-ahead log and sorted disk files.

Run a session with a new or existing log path:

```sh
cargo run -- demo.log
```

```text
put fruit mango
get fruit
put fruit pear
delete fruit
get fruit
quit
```

The CLI takes whitespace-separated tokens. The Rust library accepts arbitrary byte keys and values, including empty ones.

New records use tag 3 for puts and tag 4 for deletions. Each stores a tag and two little-endian 32-bit lengths, a CRC-32 of that header, the key and value bytes, and a CRC-32 of those bytes. Metis can still read the original unchecked tags 1 and 2.

On reopen, Metis rebuilds its sparse indexes, replays complete records from the active WAL, and trims an incomplete final record. It refuses to open a log with a checksum mismatch. One process owns the store path at a time.

Metis syncs each put or delete before acknowledging it. A failed write or sync can leave the outcome uncertain after a restart. If the write synced and subsequent maintenance failed, the error says so.

Metis flushes when the WAL reaches 4 MiB and compacts when a write leaves at least four active sorted files. Maintenance runs inline, so a triggering write can take longer. You can also run `flush` and `compact` manually. `scan <start> <end>` returns live entries in bytewise key order for a half-open range.

Keep the original store path and its `.manifest`, `.wal.*`, and `.sst.*` sidecars together. Flush syncs the sorted file and a fresh WAL before publishing a manifest that references both. It then reclaims older WAL generations. The original path remains the lock file and its legacy WAL contents are truncated after migration. Older stores open directly and migrate on flush. A binary that predates WAL rotation cannot open a migrated store. Interrupted maintenance can leave unreferenced sorted files.

Run `cargo bench --bench storage` for synced writes, point reads, and 128-key scans before and after compaction.
