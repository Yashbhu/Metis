# Metis

Metis is a single-node Rust key-value database with a write-ahead log, sorted disk files, and a TCP server.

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

The local shell takes whitespace-separated tokens. The Rust library accepts arbitrary byte keys and values, including empty ones.

## TCP server and client

Start the server in one terminal.

```sh
cargo run -- serve demo.log
```

Run commands from another terminal.

```sh
cargo run -- client 127.0.0.1:7411 put fruit mango
cargo run -- client 127.0.0.1:7411 get fruit
cargo run -- client
```

The default address is `127.0.0.1:7411`. Pass an address after the log path to choose another bind address. The protocol uses plaintext without authentication, so bind only to interfaces you trust. The server accepts up to 64 concurrent connections and executes one storage operation at a time. A slow client receiving a response does not hold the storage lock.

TCP requests use the same commands as the local shell, with one newline-terminated command per request and a 1 MiB limit including the newline. Each response has a status byte (0 for success, 1 for error), an unsigned 64-bit big-endian payload length, and that many payload bytes. An empty scan returns a zero-length success response. `quit` replies and closes that connection.

## Storage

The memtable stores values in one byte arena. It reclaims space from overwritten and deleted values once obsolete bytes reach 64 KiB and account for at least half the arena. Flush releases the arena after publishing the new WAL and sorted file.

New records use tag 3 for puts and tag 4 for deletions. Each stores a tag and two little-endian 32-bit lengths, a CRC-32 of that header, the key and value bytes, and a CRC-32 of those bytes. Metis can still read the original unchecked tags 1 and 2.

On reopen, Metis rebuilds its sparse indexes, replays complete records from the active WAL, and trims an incomplete final record. It refuses to open a log with a checksum mismatch. One process owns the store path at a time.

Metis syncs each put or delete before acknowledging it. A failed write or sync can leave the outcome uncertain after a restart. If the write synced and subsequent maintenance failed, the error says so.

Metis flushes when the WAL reaches 4 MiB and compacts when a write leaves at least four active sorted files. Maintenance runs inline, so a triggering write can take longer. You can also run `flush` and `compact` manually. `scan <start> <end>` returns live entries in bytewise key order for a half-open range.

Keep the original store path and its `.manifest`, `.wal.*`, and `.sst.*` sidecars together. Flush syncs the sorted file and a fresh WAL before publishing a manifest that references both. It then reclaims older WAL generations. The original path remains the lock file and its legacy WAL contents are truncated after migration. Older stores open directly and migrate on flush. A binary that predates WAL rotation cannot open a migrated store. Interrupted maintenance can leave unreferenced sorted files.

Run `cargo bench --bench storage` for synced writes, point reads, and 128-key scans before and after compaction.

## Raft core

The `metis::raft` library elects a leader, replicates a log, and commits entries after durable replication to a majority. Membership is fixed. On election, the leader appends a no-op in its term so it can safely commit entries inherited from earlier terms.

The caller drives `campaign` and `heartbeat`, delivers `Message` values, and uses `Step::reset_election_timer` to update election deadlines. A driver should apply `committed()` entries in order and acknowledge a proposal only after `is_committed` succeeds and the command has been applied. The existing TCP server still runs on one node.

`FileStorage` stores terms, votes, log entries, and the commit index in a checksummed file. It rewrites and syncs the full log on a durable change. Raft snapshots and log compaction will be needed for long-running clusters.

Run `cargo test --locked raft::tests` to exercise election and failover with deterministic message delivery, restart from disk, and healing after a partition.
