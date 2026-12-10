# Metis

Metis is a key-value database built from scratch in Rust. Run it locally, serve one node over TCP, or start a fixed-membership Raft cluster. The three-process integration test verifies that the cluster keeps acknowledged writes after the leader is killed.

| Component | Status |
| --- | --- |
| Storage engine | Durable writes, WAL recovery and reclamation, ordered scans, automatic flush and compaction, and a memtable value arena |
| TCP server and CLI | Multiple concurrent clients. The server executes one storage operation at a time. |
| Raft core | Fixed membership, durable votes and log entries, majority commit, and follower catch-up |
| Cluster mode | Separate TCP endpoints for peers and clients, automatic elections, replicated writes, and linearizable reads |

## Quick start

Open a local session with a new or existing log path.

```sh
cargo run -- demo.log
```

```text
put fruit mango
put herb basil
get fruit
scan a z
delete herb
quit
```

The local shell takes whitespace-separated tokens. The Rust library accepts arbitrary byte keys and values, including empty ones. `scan <start> <end>` prints live entries in bytewise key order. The start is inclusive and the end is exclusive.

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

## Run a three-node cluster

Run one command per terminal. Use the same membership list for all three processes, with a separate data directory and node ID for each.

```sh
cargo run -- cluster ./node-1 1 1=127.0.0.1:7411,127.0.0.1:7511 2=127.0.0.1:7412,127.0.0.1:7512 3=127.0.0.1:7413,127.0.0.1:7513
cargo run -- cluster ./node-2 2 1=127.0.0.1:7411,127.0.0.1:7511 2=127.0.0.1:7412,127.0.0.1:7512 3=127.0.0.1:7413,127.0.0.1:7513
cargo run -- cluster ./node-3 3 1=127.0.0.1:7411,127.0.0.1:7511 2=127.0.0.1:7412,127.0.0.1:7512 3=127.0.0.1:7413,127.0.0.1:7513
```

Each member is written as `ID=CLIENT_ADDR,PEER_ADDR`. Use concrete IP addresses and distinct ports. Use a dedicated directory for each node. Both listeners use plaintext and belong on a trusted network.

Use `status` to find the leader. Send reads and writes to its client address. A follower returns the leader's client address when it knows it.

```sh
cargo run -- client 127.0.0.1:7411 status
cargo run -- client 127.0.0.1:7411 put fruit mango
cargo run -- client 127.0.0.1:7411 get fruit
```

Replace `7411` in the last two commands with the elected leader's port. Stop that process, wait for a new leader, then run `get fruit` on its port. Restart a node with the same ID and data directory to rejoin.

The leader acknowledges writes after a majority durably replicates them and the local store applies them. Each read commits a no-op before reading so an isolated leader cannot serve stale data. A timeout can leave the outcome unknown. `flush` and `compact` run on the replica you connect to.

## Storage

The memtable stores values in one byte arena. It reclaims space from overwritten and deleted values once obsolete bytes reach 64 KiB and account for at least half the arena. Flush releases the arena after publishing the new WAL and sorted file.

New records use tag 3 for puts and tag 4 for deletions. Each stores a tag and two little-endian 32-bit lengths, a CRC-32 of that header, the key and value bytes, and a CRC-32 of those bytes. Metis can still read the original unchecked tags 1 and 2.

On reopen, Metis rebuilds its sparse indexes, replays complete records from the active WAL, and trims an incomplete final record. It refuses to open a log with a checksum mismatch. One process owns the store path at a time.

Metis syncs each put or delete before acknowledging it. A failed write or sync can leave the outcome uncertain after a restart. If the write synced and subsequent maintenance failed, the error says so.

Metis flushes when the WAL reaches 4 MiB and compacts when a write leaves at least four active sorted files. Maintenance runs inline, so a triggering write can take longer. You can also run `flush` and `compact` manually.

Keep the original store path and its `.manifest`, `.wal.*`, and `.sst.*` sidecars together. Flush syncs the sorted file and a fresh WAL before publishing a manifest that references both. It then reclaims older WAL generations. The original path remains the lock file and its legacy WAL contents are truncated after migration. Older stores open directly and migrate on flush. A binary that predates WAL rotation cannot open a migrated store. Interrupted maintenance can leave unreferenced sorted files.

## Raft core

The [Raft core](src/raft/mod.rs) elects a leader, replicates a log, and commits entries after durable replication to a majority. Membership is fixed. On election, the leader appends a no-op in its term so it can safely commit entries inherited from earlier terms.

The caller drives `campaign` and `heartbeat`, delivers `Message` values, and uses `Step::reset_election_timer` to update election deadlines. A driver should apply `committed()` entries in order and acknowledge a proposal only after `is_committed` succeeds and the command has been applied.

[`FileStorage`](src/raft/disk.rs) stores terms, votes, log entries, and the commit index in a checksummed file. It rewrites and syncs the full log on a durable change. Raft snapshots and log compaction will be needed for long-running clusters.

## Tests and benchmarks

```sh
cargo test --locked
cargo test --locked raft::tests
cargo test --locked --test cluster
cargo bench --bench storage
```

The full suite covers crash recovery and concurrent TCP clients. The Raft unit tests simulate message reordering and partitions. The cluster integration test starts three real processes, kills the leader, reopens their state, and verifies that an isolated leader cannot acknowledge a write or answer a read. The storage benchmark measures synced writes, point reads, and 128-key scans before and after compaction.

## Roadmap

1. Add Raft snapshots and log compaction so followers can catch up without replaying the entire log.
2. Model-check the Rust Raft state machine with Stateright and expand the fault tests.
3. Add request deduplication and improve the read path so it can check a quorum without appending a no-op for every read.
4. Explore sharding and rebalancing.
