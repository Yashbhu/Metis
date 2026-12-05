# Metis

Metis is a Rust key-value database built in stages. It currently supports one process, one log file, and a sorted in-memory table backed by a write-ahead log.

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

On reopen, Metis replays complete records and trims an incomplete final record. A checksum mismatch fails open. Each log supports one open handle at a time.

Metis syncs each put or delete before acknowledging it. A failed write or sync can leave the outcome uncertain after a restart.
