# Architecture

This document is for contributors. It explains how CasketDB is built and what it writes to disk. User-facing behavior is described in [persistence](persistence.md) and [replication](replication.md).

## Packages

The storage engine and the protocol layer use only the Go standard library. `internal/replica` uses github.com/acneism/raft. `internal/server` uses github.com/acneism/lua for scripts and functions and github.com/acneism/lua-libm for trigonometry. The fault-injection tests in `cmd/casketdb` also use Porcupine.

| Package | Responsibility |
| --- | --- |
| `cmd/casketdb` | Flags, startup, clean shutdown on SIGINT/SIGTERM |
| `internal/server` | TCP server, one goroutine per connection, command table, MULTI/EXEC/WATCH, AUTH, glob matching, Lua scripts and functions. A data command is a function `(tx, args) → reply`; the reply is written after the locks are released. A script runs in one transaction, and `redis.call` runs commands on it, see [ADR 13](adr/0013-lua-scripting.md) |
| `internal/resp` | Reads arrays of bulk strings and inline commands, enforces protocol limits and writes RESP2 or RESP3 replies. Connections start in RESP2; `HELLO 3` switches to RESP3 |
| `internal/bitcask` | Data files, key index, transactions, group commit, expiry, merge, directory lock |
| `internal/replica` | Raft node on top of the engine: state machine, snapshots, leadership tracking |
| `internal/clock` | Manual clock for tests |

## Key index

The key index (keydir) is 1024 shards of `map[string]entry`, chosen by FNV-1a of the key. An entry is `{fileID, offset, valueSize, expireAt}` with no pointers, so the garbage collector does not scan it. Each shard has its own RWMutex, key and TTL counters, and an overlay of values that are committed but not yet written to the file. Shards also give SCAN a stable cursor and the active expiry cycle a place to resume.

## Transactions

Except for [standalone GET](#reads), a data command, a batch of pipelined writes or an EXEC runs in one transaction. A transaction declares its scope up front:

- `Keys(k1, k2, …)` locks only the shards of those keys;
- `All()` locks every shard;
- `Shardwise()` is read-only and locks one shard at a time, for KEYS, SCAN and DBSIZE outside MULTI.

Touching an unlocked shard fails with `ErrNotLocked`; the server retries with `All()`. The server takes a command's keys from its key specification, as Redis does: first, last and step (GET is 1,1,1; MGET is 1,−1,1; MSET is 1,−1,2). EXEC locks the union of the queued keys and the watched keys.

For a `Keys` scope, ordinary transactions try the locks in ascending order without waiting. On contention they release the locks, wait for the busy shard and try the rest again. After four attempts they acquire the locks in ascending order with blocking calls. A write naming at least 128 distinct shards instead takes `wideLocks` before the first shard, acquires all its shard locks in order and releases `wideLocks` immediately. This limits contention between overlapping wide writes without serializing their execution. `All()` locks in order without this admission step.

Lock order: log `mergeMu` → optional `wideLocks` → shards → `txGate` → log `logMu` → `filesMu` → `wmu`; the queue mutex and the overlay are leaves.

Staged key and member changes are separate lists in first-touch order. A repeated write replaces the operation in its slot. Small lists use a linear search; an index map is built above 16 entries or for a larger reservation. Before publication or commit the engine removes changes from obsolete collection generations. A failed generation read aborts the transaction. Log batches reference list positions and encoded offsets, not a second copy of the operation map.

An EXEC checks WATCH under the transaction locks, then checks each queued command and its keys against the user's current ACLs before calling its handler. It registers only permitted reads for client tracking, while the locks are still held. If a script requires a retry with all shards locked, the server discards the first attempt's queued-command denials instead of logging them twice.

## Pipelined commands

The RESP reader checks whether another whole command is buffered before the connection reads again. A partial command does not delay a previous reply. For arrays of up to 32 arguments it remembers the validated offsets, then copies argument data before consuming the buffer. Unauthenticated requests always go through the stricter streaming checks. RESP2 subscribers cannot batch writes. RESP3 subscribers can. A write batch requires unrestricted command and key access, checked while collecting the batch and again before executing it under the shard locks. If that access is lost, the server releases any locks and dispatches each command normally, in order. A batch of valid `MSET` commands uses its extracted keys in argument order. Mixed batches and invalid pairs use the usual handlers.

## Logs and group commit

Data is written to N independent logs, 4 by default. Shard i belongs to log i mod N. N is fixed at creation in `META`, otherwise keys would move between logs.

Each log has its own active file, write queue, group-commit leader, fsync and merge. A commit only reserves space under the tiny `logMu`, updates the key index and queues the batch. One waiting writer becomes the group-commit leader and writes the whole queue with one `WriteAt`, outside every data lock. This avoids a convoy on Windows, where `FlushFileBuffers` blocks a concurrent `WriteFile`.

A batch that touches several logs uses two-phase commit. Each part starts with a header carrying a transaction id and the number of parts; after all parts are written, a commit record with the same id goes to every involved log. The transaction holds `txGate` for reading and its shard locks until all commit records are written. Recovery keeps a batch if any log has its commit record and rolls it back otherwise.

Without Raft, a pipelined batch of single-key writes other than scripts skips the two-phase commit. Its part in each log commits on its own, as separate commands would, and its shard locks are released before the parts are written. Redis does not make a pipeline atomic either. MULTI/EXEC and commands with several keys keep the two-phase commit.

## Reads

A standalone `GET` outside EXEC and scripts uses `DB.GetString` instead of building a transaction. The server still checks permissions and registers the read for client tracking before dispatch. The engine takes the key's shard read lock, checks for a closed database and samples the clock under the lock. It shares expiry, overlay and file reads with transactions and returns a private value before releasing the lock. GET inside EXEC and scripts uses `Tx.Get` to see staged writes. On a replicated server, even local GETs go through `Node.View` for the configured read barrier and snapshot installation check.

Sealed data files are memory-mapped read-only. The mapping is created on load, on rotation and after a merge, and removed under the exclusive `filesMu` before a file is closed. The active file grows and cannot use a fixed read-only mapping on Windows. The group-commit leader mirrors successful writes in 64 KiB blocks. It publishes the block directory before advancing the atomic written boundary. Older bytes are never overwritten. Readers check the boundary first, copy a value out of a shared block or mapping, and assemble a private record for a read crossing blocks. If no mirror or mapping is available, reads fall back to `ReadAt`. Every data-file read verifies the record CRC, lengths and key.

Large lists group 16 consecutive positions into a page of record locations with a 16-bit occupancy mask. Empty pages are removed. The on-disk member name is still the eight-byte big-endian position. See [ADR 16](adr/0016-list-position-index.md).

When an unordered member map or list page map that held at least 4,096 entries shrinks to one sixteenth of its high-water mark, it is copied into a smaller map. This trades an occasional scan under the shard lock for less retained space and shorter random-member scans after many deletions.

## Expiry

The time source is `Options.Now` (`time.Now` by default); tests use the manual clock from `internal/clock`. A transaction reads the time once, so every command in an EXEC sees the same "now".

A nonzero `expireAt` at or before the transaction's local time makes the key read as missing. Reading it does not remove it. By default an active cycle runs every 100 ms, walking the shards in a circle and skipping shards without TTL keys. Between shards it checks a 1 ms budget and stops after at least 16 shards with TTL keys if no more than 25% of the TTLs checked had expired. These are scan budgets, not a bound on the time to remove a key.

Without Raft, the cycle rechecks candidates under the shard's write lock and removes expired keys from the index without writing tombstones. Merge can drop them too, and on load an expired record acts as a tombstone.

With `-raft-id`, `cmd/casketdb` sets `Options.DeferExpiry` before opening the database. Load, merge, `Apply` and `Dump` use `retentionTime()` (`math.MinInt64`) instead of wall time for expiry. This keeps the key and its collection members through replay, snapshot restore and `CopyTo`. `-relog-to` sets the option on both databases. Client transactions still use local time: `Tx.Len` subtracts expired keys in shards with TTLs for DBSIZE, while `DB.Len` and `Stats` count indexed keys.

With deferred expiry the cycle does nothing until the ready leader installs `Node.Update` with `SetExpiryWriter`. The cycle collects candidates under read locks, aiming for 1 MiB per batch, then rechecks them in a write transaction. It skips keys with a proposal in the same term and stages ordinary deletes for keys still expired. Each node drops the key and its member table on apply. A delayed PERSIST can therefore clear a collection's deadline without resending its members. See [ADR 14](adr/0014-replicated-expiry.md).

## Merge

Merge runs per log:

1. Under `txGate` and the log lock, take the boundary B = id of the active file and N = number of files up to B. The new active file gets id B+N+1; ids B+1…B+N are reserved for the result.
2. Read files up to B, checking under each shard's read lock that the key index or member table still points to the record. Skip expired keys only when expiry is not deferred. Live records are copied to `merge/` with hint files; transaction headers, commit records and index marks are dropped.
3. Fsync the new files and sync the log through the writes queued during the scan. A newer write can already have displaced a record in the index, so it must be durable before writing `merge/MERGED` with B.
4. Move the files into the log directory, repoint unchanged index entries, delete files up to B, delete `merge/`.

Step 4 is idempotent and is completed on the next start. `merge/` without `MERGED` is deleted. Before merge or FLUSHDB drops files, the current Raft index mark is carried into the new active file.

## Replication

`internal/replica` wraps a `node.Node` from github.com/acneism/raft. Before `node.HasState`, it takes a separate `bitcask.LockDir` on the Raft directory. It releases the lock on open failure or `Close`. Without Raft state, both bootstrap and `-raft-join` fail if `db.Len()` is nonzero, `db.System()` is not nil or `db.DurableIndex()` is nonzero.

On each leadership event the node disables the expiry writer and drops proposed values. Only a `Ready` event for its own leadership enables writes and the expiry writer for that term.

`fsm.go` implements the library's `StateMachine`:

- `Apply` merges consecutive operation entries into one `db.Apply` transaction, in log order; a flush, system or publish entry breaks the batch. An entry that writes a typed value has its own kind, which carries the type of each operation; a node too old to know it stops instead of storing the value as a string. A system entry replaces `SYSTEM` through `db.SetSystem`; a publish entry delivers a message to local subscribers. After the batch, `Apply` calls `db.MarkApplied` with the last index.
- `DurableIndex` returns `db.DurableIndex()`.
- `Snapshot` and `Restore` transfer the state at an applied index, as described [below](#snapshots).

`Node.View` runs `ReadBarrier` before the local read transaction, including WATCH and read-only EXEC. With `-raft-reads linearizable` or `lease`, the barrier asks the library for a read index (`ReadIndex`) and waits until the node has applied at least that index (`WaitApplied`). The index can be confirmed before the entries are applied. Local reads skip the round trip, not the snapshot installation check.

The engine side of speculative writes is `db.Propose(scope, term, fn, publish)`: the transaction hands its operations to `publish`, which proposes them to Raft, and stages the values as proposed instead of writing them. Proposed values are visible only to writers of the same term. `db.Apply(ops, upTo)` writes replicated operations and clears proposed marks up to `upTo`; `db.DropProposed` clears all of them.

`Node.propose` checks the encoded length before `ProposeIn`. The 63 MiB limit includes the entry kind and all operation data and overhead. It also applies to `SYSTEM` and publish entries. `ErrProposalTooLarge` leaves the rejected changes out of both the Raft log and the proposed values.

### Snapshots

`Snapshot` calls `db.LinkFiles`, which syncs, then under `txGate` hard-links nonempty data files, their hints and `SYSTEM` if present, falling back to copying. `casketdb-snapshot` lists the log count, file names and lengths. A linked active file can grow after the snapshot.

`Restore` checks the snapshot before flushing the target:

1. Check the file list for unique paths, positive lengths, data for every log and a data file for every hint. The legacy single-log layout is also accepted. Reject a zero snapshot index or one below the applied index.
2. Check the list against the files on disk. Listed files must be regular files of the listed length, except that the last `.data` file of each log may be longer if it has no hint. Reject unlisted data, hints or `SYSTEM`.
3. Copy just the listed prefixes into `<raft-dir>/restore`. Open it with `DeferExpiry` and `VerifyData`: scan the data and check record CRCs even when hints exist, without repairing a torn tail. The temporary database's durable index must equal the snapshot index.

Bitcask treats `SYSTEM` as opaque bytes. `cmd/casketdb` supplies `server.ValidateSystem` through `Options.ValidateSystem` on open, including the temporary database. It checks persisted ACL rules and restores the function dump in an isolated engine before `db.Flush`. The `WatchSystem` callback publishes the replacement on the target when `CopyTo` succeeds in writing `SYSTEM`.

Installation takes the `install` write lock and sets `incomplete` before `db.Flush`. `CopyTo` applies batches of up to 1024 operations, including member operations, then replaces `SYSTEM`. The state machine marks the snapshot index, syncs, updates its applied index and clears `incomplete` only on success.

After the read barrier, `Node.View` takes `install` with `TryRLock` for the duration of `db.View`. If it cannot get the lock or `incomplete` is set, it returns `ErrRestoring`, which the server reports as `TRYAGAIN Snapshot installation in progress, retry.` Preflight runs outside this lock.

### Index marks

`db.MarkApplied(i)` only stores `i`. When the engine syncs (`Sync`, the background sync once per second or, with `-appendfsync no`, every 30 seconds, `Close`) or, with `-appendfsync no`, flushes its queues once per second, it first appends a mark record with the latest applied index to every log. A mark M in a log means every record of that log for entries ≤ M comes before it. Each log remembers which marks are covered by its last fsync; `DurableIndex` is the minimum over logs, so the Raft log is never compacted past data that a power loss could take. On load, a log's mark is the largest mark that survived, and the active file is fsynced before it counts.

## On-disk format

A record in a `.data` file is a 21-byte header, then the key and the value. Integers are little-endian. CRC32-Castagnoli covers everything after the CRC field.

| Field | Bytes | Meaning |
| --- | --- | --- |
| crc | 4 | CRC32-C of flags…value |
| flags | 1 | 1 tombstone, 2 batch continues, 4 FLUSH (old format only), 8 cross-log part header, 16 cross-log commit, 32 Raft index mark, 64 typed value, 128 collection member |
| expireAt | 8 | Unix time in ms, 0 = no expiry |
| keyLen | 4 | Key length |
| valueLen | 4 | Value length |
| key, value | keyLen + valueLen | Data |

A batch in one log is a run of records where every record except the last has the "batch continues" flag. An index mark is a record with flag 32, an empty key and the 8-byte index as its value. A record with flag 64 holds a value that is not a string: the first byte of the value is its type, numbered as in Redis (1 list, 2 set, 3 sorted set, 4 hash, 6 stream), and the rest is the encoded collection. A string has neither the flag nor the byte. A hash is its fields in the order they were added, each as the field's length (uvarint), the field, the value's length (uvarint) and the value.

A large collection keeps each member in a record of its own, with flag 128. Its key is the collection key's length (uvarint), the collection key, an 8-byte generation and the member; its value is the member's value. The type byte of the collection key's own record then has its high bit set, and that record's value starts with the same generation. Members whose generation differs from their key's current record are left over from an earlier collection under the key: the loader skips them and merge drops them. See [ADR 11](adr/0011-collection-members.md). See [ADR 10](adr/0010-value-types.md). Bit 0x40 marks an ordered collection. The loader rebuilds a counted B+ tree from the member records, reading their values unless bit 0x20 selects ordering by member alone. The tree is never serialized. See [ADR 15](adr/0015-paged-order-index.md).

A record in a `.hint` file is crc (4) + expireAt (8) + offset (8) + keyLen (4) + valueLen (4) + key; the high bit of keyLen marks a collection member. Hint files let the loader build the key index without reading values; only merge writes them. A hint must cover its data file contiguously. Each key, including the owner of a member record, must hash to the log being loaded so that parallel loaders never update the same shard.

`META` is a text file: the line `casketdb-meta 2` and the line `logs N`. Version 2 allows typed records. A directory with `casketdb-meta 1`, or `bitkv-meta 1` from BitKV, opens as is and its `META` is rewritten as version 2, so older versions refuse it from then on. A directory without `META` but with `.data` files in its root is a legacy single-log database and opens as is.

`SYSTEM`, when present, is JSON written atomically with an fsync: `{"users": {"<name>": ["on", "#<sha256>", "~<pattern>", "+@all", …]}, "functions": "<base64>"}`, one list of `ACL SETUSER` rules per user and the FUNCTION DUMP payload of the function libraries. Either part may be missing. Snapshots include it, and FLUSHDB leaves it alone.

## Testing

- Unit tests for every package, with the manual clock instead of wall time.
- A model test: 20,000 random operations with merges and reopenings compared against a map.
- Crash tests: torn tails, cut batches, interrupted merges and flushes, and disk images of a database after `kill -9`, power loss and loss of one log's unsynced tail.
- Fuzz tests of the decoders: the RESP reader, the scanner of data files, Raft entries, the file list of a snapshot, and ACL rules stored in `SYSTEM` and loaded back.
- Cluster tests with 3 nodes in one process over TCP: concurrent writes, failover under load on a hot key, log compaction, tail replay after restart, catch-up by snapshot and interrupted restores, consistent reads, leadership transfer, membership changes and mutual TLS.
- Fault-injection tests in `cmd/casketdb` that run real server processes under `kill -9`, network partitions, leadership transfers and membership changes, and check the RESP client history for linearizability with Porcupine. See [CONTRIBUTING](../CONTRIBUTING.md#fault-injection-tests).

Run `go vet ./...` and `go test ./...` on Linux and Windows; run `go test -race ./...` on Linux. See [CONTRIBUTING](../CONTRIBUTING.md).
