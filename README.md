# Bitcask (Go)

A persistent key-value store in Go, built on the log-structured design from the Bitcask paper. Every write is appended to a log file, and an in-memory hash index maps each key to the exact position of its latest value on disk. A read is one map lookup and one disk read.

**Status:** working single-file engine with crash recovery, a configurable fsync policy, a test suite, and benchmarks. Segments, compaction, and a network server are not built yet (see [Roadmap](#roadmap)).

## Quick start

```bash
go run main.go write          # writes name, city, surname
go run main.go read name      # get "name" = "ayush"
go run main.go delete city
go run main.go dump           # shows the index rebuilt from the file
```

Each command is a separate process, so `read` after `write` exercises recovery: the index is rebuilt from the log on every start.

Using it from Go:

```go
db, err := OpenWithOptions("data.log", Options{
	SyncPolicy:   SyncInterval,
	SyncInterval: 100 * time.Millisecond,
})
if err != nil { ... }
defer db.Close()

db.Put("name", "ayush")
v, err := db.Get("name")      // ErrNotFound if the key does not exist
db.Delete("name")             // ErrNotFound if the key does not exist
```

`Open(path)` is shorthand for `OpenWithOptions(path, Options{})`, which uses `SyncNever`.

## How it works

1. **Writes only append.** `Put` and `Delete` add a record to the end of the log. Nothing in the file is ever modified in place. Sequential appends are the fastest thing a disk does.
2. **An in-memory index finds values.** A `map[string]Index` holds, for every live key, the file position and size of its latest value. `Get` looks up the key, then does one `ReadAt` at that position.
3. **Old versions become garbage.** Overwriting a key appends a new record and leaves the old one in the file. Deleting appends a *tombstone* record. Reclaiming that space is the job of compaction, which is not built yet.
4. **The file is the source of truth.** The index lives only in RAM. On startup the log is replayed from offset 0 to rebuild it. A later record for a key replaces an earlier one, and a tombstone removes the key.
5. **A CRC protects every record.** If the process dies mid-write, the last record is incomplete or fails its checksum. Recovery stops at the last good record and truncates the file there.

### On-disk record format

All integers are little-endian. The header is a fixed 21 bytes (`headerSize`).

| Bytes | Field | Notes |
|---|---|---|
| 0–3 | CRC32 | Covers bytes 4 to the end of the record |
| 4–11 | Timestamp | Unix nanoseconds |
| 12–15 | Key length | `uint32` |
| 16–19 | Value length | `uint32` |
| 20 | Tombstone flag | `1` for a delete, `0` otherwise |
| 21… | Key bytes, then value bytes | A tombstone has an empty value |

Record size is `21 + len(key) + len(value)`. The record does not store its own total size: a reader reads the 21-byte header, then reads `keyLen + valueLen` more bytes.

### Worked example

| Step | Offset | Size | File afterwards |
|---|---|---|---|
| `Put("name","ayush")` | 0 | 30 | `name→ayush` |
| `Put("city","agra")` | 30 | 29 | + `city→agra` |
| `Put("surname","khandelwal")` | 59 | 38 | + `surname→khandelwal` (file is 97 bytes) |
| `Delete("city")` | 97 | 25 | + tombstone for `city` (file is 122 bytes) |

The index at that point holds two entries: `name` with `valuePos=25, valueSize=5`, and `surname` with `valuePos=87, valueSize=10`. `city` has no entry, but its two records are still in the file as garbage until compaction exists.

`valuePos` is where the *value* starts, not the record: `recordOffset + 21 + len(key)`. For `name`, that is `0 + 21 + 4 = 25`.

## Data structures

| Type | Fields | Role |
|---|---|---|
| `SyncPolicy` | `SyncNever`, `SyncAlways`, `SyncInterval` | When the log is fsynced to disk |
| `Options` | `SyncPolicy`, `SyncInterval` | Passed to `OpenWithOptions`. A zero interval under `SyncInterval` defaults to 1 second |
| `Record` | `timestamp`, `key`, `value`, `tombstone` | One log entry in memory. `Encode()` turns it into bytes, `DecodeRecord()` parses bytes back, verifying the CRC |
| `Index` | `valuePos`, `valueSize`, `timestamp` | Where one key's latest value lives. This is the map value |
| `Log` | `file`, `nextOffset` | The open log file and the offset where the next record will be written. `Append` writes a record and returns its start offset |
| `DB` | `log`, `index`, `mu`, `policy`, `done`, `wg`, `closeOnce` | The store. Owns the log and the index, and the machinery for locking and shutdown |

**Record versus Index entry.** A `Record` is what is written to disk: it holds the value bytes and the CRC, and there is one per write. An `Index` entry lives in RAM and only says where to find the latest record's value: there is exactly one per live key, and it is rebuilt from the file on every start.

## Operations

**Open / recovery** (`OpenWithOptions`)
1. Open (or create) the file in append mode and read all of it.
2. `ReAdd` replays it: decode each record in turn, update or delete the index entry, and advance the offset. It stops at the first record that is short or fails its CRC.
3. If bytes remain after the last good record (a torn or corrupt tail), truncate the file to that point.
4. Set `nextOffset` to the end of the last good record, so new writes continue from there.
5. Under `SyncInterval`, start the background sync goroutine.

**Put**: take the write lock, build a `Record`, append it via `appendRecord` (which also fsyncs under `SyncAlways`), then set the index entry to `recordStart + 21 + len(key)`.

**Get**: take the read lock, look up the key (`ErrNotFound` if missing), `ReadAt` `valueSize` bytes at `valuePos`.

**Delete**: take the write lock, return `ErrNotFound` if the key is not in the index, append a tombstone via `appendRecord`, *then* remove the key from the index. The order matters: if the write fails, the index has not changed.

**Close**: signal the sync goroutine to stop (`close(done)`), wait for it to exit (`wg.Wait()`), then fsync and close the file. Safe to call twice.

## Durability

`write()` only hands bytes to the OS page cache. They reach the disk later, unless `fsync` forces them. The sync policy controls that tradeoff:

| Policy | Behavior | Lost on power cut or kernel crash |
|---|---|---|
| `SyncNever` | No fsync from the store. The OS flushes on its own schedule | Whatever the OS had not flushed yet |
| `SyncInterval` | A background goroutine fsyncs every N ms | Up to about N ms of writes |
| `SyncAlways` | fsync before each `Put` or `Delete` returns | Nothing that was acknowledged |

- **A process crash** loses no acknowledged writes under any policy, because the kernel still owns the written bytes.
- **A torn write** (a crash mid-record) is detected by the CRC and the length check, and truncated away on the next open.
- If `fsync` fails under `SyncAlways`, the call returns an error, but the record is already in the file and will reappear after a restart.

## Concurrency

One `sync.RWMutex` protects the index and `nextOffset`. `Put` and `Delete` take the write lock and hold it across both the append and the index update, so the file order and the index always agree. `Get` takes the read lock, so reads run in parallel. The background fsync goroutine does not take the lock, because `os.File` is safe for concurrent use and a slow fsync must not block reads and writes.

## Testing

```bash
go test -race -count=3 ./...
```

The suite covers:

- Put, Get, Overwrite, Delete, and exact file sizes
- Restart recovery: data, deletes, and overwrites all survive a reopen
- A torn tail (file cut mid-record) and a flipped byte mid-file
- The record codec: round trip, every truncation point, any single flipped byte, and absurd lengths in a header
- All three sync policies, including closing twice and the sync goroutine shutting down
- Concurrent mixed operations, checking that the index built live equals the index rebuilt by replaying the file after a restart

The tests do not prove durability across a real power cut. They check that the code paths run and shut down cleanly.

## Benchmarks

**Environment:** Apple M4 (10 cores), macOS 26.5.2, Go 1.27.4. 100-byte values, a fresh file per run, `-count=3` with variation under 5% between runs.

```bash
go test -bench=Put -benchmem -run='^$' -count=3      # write throughput by policy
go test -bench=Get -benchmem -run='^$' -count=3      # read throughput
go test -bench=GetParallel -benchmem -run='^$' -cpu=1,2,4,10
```

### How to read the output

```
BenchmarkPutAlways-10     316     3751258 ns/op     274 B/op     2 allocs/op
```

| Part | Meaning |
|---|---|
| `-10` | `GOMAXPROCS`, the number of cores Go used |
| `316` | How many times the loop ran (Go picks this so the run lasts about a second) |
| `3751258 ns/op` | Average nanoseconds per operation |
| `274 B/op`, `2 allocs/op` | Memory allocated per operation |

Operations per second is `1,000,000,000 / ns per op`. For `RunParallel` benchmarks, `ns/op` is wall time divided by total operations across all goroutines, so it measures throughput: a lower number means more total work per second.

### Write throughput by sync policy

| Policy | ns/op | Writes/sec | Lost on power cut |
|---|---|---|---|
| `SyncNever` | ~1,345 | ~745,000 | Whatever the OS had not flushed |
| `SyncInterval` (100 ms) | ~1,370 | ~730,000 | Up to ~100 ms of writes |
| `SyncAlways` | ~3,735,000 | ~270 | Nothing acknowledged |

`SyncAlways` is about 2,800 times slower: each write waits for one fsync, about 3.7 ms on this machine. `SyncNever` and `SyncInterval` are equal within noise, because the interval fsync runs in the background and the write path never waits for it. fsync on macOS is slow, so the `SyncAlways` figure is specific to this machine. Other hardware and operating systems will differ, and I have not measured them.

### Read throughput

Reads are served from the OS page cache, because the file was just written. That is a best case, not a cold-disk number.

| Benchmark | ns/op | Reads/sec |
|---|---|---|
| `Get`, 1 goroutine | ~347 | ~2.9M |
| `GetParallel`, 1 core | ~384 | ~2.6M |
| `GetParallel`, 2 cores | ~429 | ~2.3M |
| `GetParallel`, 4 cores | ~323 | ~3.1M |
| `GetParallel`, 10 cores | ~788 | ~1.3M |

**Reads do not scale with core count.** Throughput is flat from 1 to 4 cores and halves at 10. Isolation benchmarks narrowed down why (`contention_test.go`, `fdpool_test.go`):

| Benchmark | What it isolates | 1 core | 4 cores | 10 cores |
|---|---|---|---|---|
| `LockAndMapOnly` | `RLock` plus map lookup, no file read | ~118M/s | ~30M/s | ~11M/s |
| `ReadAtOnly` | `pread` on the shared file, no lock | ~3.3M/s | ~3.2M/s | ~1.3M/s |
| `ReadAtManyHandles` | `pread` with 16 separate file handles | ~3.2M/s | ~3.1M/s | ~1.3M/s |

- The index lock does contend (118M/s falls to 11M/s), but at about 90 ns per operation it is under 15% of the cost at 10 cores.
- `ReadAtOnly` has no lock and no allocations, yet reproduces the full result. The bottleneck is `pread` itself.
- Using 16 separate file handles gave the same result, which rules out Go's per-handle locking and points at the kernel's `pread` path for a single file. This was not investigated further.

## Limitations

- **One log file, no compaction.** The file only grows: overwritten and deleted records are never reclaimed.
- **The whole file is read into memory on open**, and every key is held in the in-memory index.
- **Replay stops at the first bad record.** A corrupt byte in the middle of the file discards every record after it, including ones that were intact. For a single append-only file this is the simple, standard rule, because crashes damage the tail.
- **Reads do not scale across cores** (see above).
- **No network server and no batching.** Each `SyncAlways` write pays for its own fsync.

## Roadmap

- [ ] Segment files that rotate at a size limit, with a file ID in `Index`
- [ ] Compaction: write live keys to a new segment, swap the index, delete the old files
- [ ] Crash test: `kill -9` in a loop with verification after each restart
- [ ] Group commit, so concurrent `SyncAlways` writers share one fsync
- [ ] RESP server, so `redis-cli` and `redis-benchmark` work against it