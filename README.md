# Metis

Metis is a Rust key-value database built in stages. It currently supports one process, one log file, and an in-memory key-to-offset index.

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

Each record contains a one-byte tag, little-endian 32-bit key and value lengths, then the key and value bytes. Tag `1` represents a put and tag `2` represents a deletion with zero value bytes. Reads use the in-memory index to seek to the current record.

On reopen, Metis replays the log to rebuild its index. Syncing writes before acknowledgement arrives on Day 6.
