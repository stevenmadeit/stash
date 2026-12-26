# Stash

Stash is a small key-value server written with Go's standard library. Its in-memory data is rebuilt from a write-ahead log when it starts.

## Run the server

From this directory, start the server:

```powershell
go run . -wal stash.wal
```

It listens on TCP port `6380`. Leave this terminal open. The `-wal` flag selects the log file path.
Automatic compaction starts at 10 MiB by default. Change the threshold in bytes with `-compact-size`, or disable automatic compaction with `-compact-size 0`.

By default, Stash writes each change to the WAL before updating memory, but does not force the operating system to flush it to stable storage. This is faster, but a power loss or system crash can lose recently acknowledged writes. To request a disk sync after every write, start it with:

```powershell
go run . -wal stash.wal -fsync
```

Syncing each write improves durability after an `OK` response, at the cost of slower writes. The filesystem and storage hardware still determine the exact durability guarantees.

## Run the test client

In a second PowerShell terminal, run:

```powershell
go run ./cmd/client
```

Enter one command per line:

```text
SET greeting hello from Stash
GET greeting
DEL greeting
```

The client prints one response per command. Press Ctrl+Z, then Enter, to end input in PowerShell.

## Protocol

- `SET key value` stores the value; values may contain spaces. Response: `OK`.
- `SETEX key seconds value` stores a value with a relative TTL in seconds. The distinct `SETEX` command keeps the TTL syntax unambiguous when the value contains spaces.
- `GET key` returns `VALUE value` or `NOT_FOUND`.
- `DEL key` returns `DELETED` or `NOT_FOUND`.
- `EXPIRE key seconds` sets or replaces a key's TTL. A non-positive TTL expires it immediately.
- `TTL key` returns remaining whole seconds, `TTL -1` for a key without an expiry, or `TTL -2` for a missing or expired key.
- `COMPACT` rewrites the WAL to contain only current, unexpired keys.
- Invalid or unknown commands return an `ERR` response.

## Tests

Run all tests with:

```powershell
go test ./...
```

On supported Windows/amd64 setups, also run the race detector:

```powershell
go test -race ./...
```

The WAL uses length-prefixed binary records with a checksum, so values can safely contain spaces. New records include the absolute expiry timestamp; old records without one still load as keys without expiry. On startup, Stash replays complete records in order and truncates an incomplete final record left by a crash. `GET` and `TTL` check expiry immediately, and a background cleaner removes expired entries periodically. Press Ctrl+C to stop the server cleanly.

Compaction writes and syncs a temporary WAL beside the current one, closes the old WAL handle (required before replacement on Windows), replaces the old file, and reopens it. Startup ignores any leftover `.compact.tmp` file. The store lock is held for the whole operation, so writes briefly wait; none can be lost between the compacted snapshot and subsequent appends. Automatic compaction also waits for the log to grow substantially beyond the last compaction, avoiding repeated rewrites when the live data itself is large.
