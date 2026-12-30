# Persistence and recovery

The log is the database: there is no separate snapshot file to save. A write that CasketDB acknowledged survives a process crash (`kill -9`) in every mode, and survives a power loss according to the fsync policy.

## Fsync policies

The policies match `appendfsync` in Redis.

| `-appendfsync` | Behavior | Lost on power loss |
| --- | --- | --- |
| `always` | Reply after fsync. Group commit: one fsync covers every writer waiting at that moment | Nothing acknowledged |
| `everysec` (default) | Background fsync once per second | Up to about 1 s of writes |
| `no` | Fsync every 30 seconds, on rotation, `SAVE` and shutdown | Up to about 30 s of writes |

`SAVE` forces an fsync of every log in any mode.

In a cluster, durability of acknowledged writes comes from the Raft log, which is fsynced by default; the policy above governs only the local data files. See [replication](replication.md).

## How a write reaches disk

1. A transaction locks the shards of its keys, reserves space in each affected log and queues its records.
2. For a single log or independent writes, the transaction updates the in-memory index and releases the locks. Until the group-commit leader writes the queued records, readers can get the new values from memory.
3. The client gets its reply after its batch is written, so it survives `kill -9`. With `always`, the reply also waits for the fsync.

A batch in one log is atomic: a batch cut off by a crash is dropped on the next start. A batch that touches keys in several logs uses two-phase commit: its parts are written to every log first, then a commit record to each. It updates the index only after both phases finish, while it still holds its shard locks. Readers cannot see a half-committed batch. A pipeline of commands that each touch one key, such as SET or LPUSH, is the exception. Its parts in different logs commit on their own, as separate commands would, so a crash can keep some of its commands and lose others. MULTI/EXEC and commands with several keys stay atomic after a process crash. To keep that guarantee across a power loss, use `appendfsync always`; see [crash recovery](#crash-recovery).

### Standalone crash contract

These are checkpoints, not a single timeline: `always` waits for sync **before** replying. A process crash leaves the OS page cache intact. A power loss need not.

| Checkpoint | Independent pipelined SETs across logs | Atomic cross-log MSET |
| --- | --- | --- |
| Space reserved, records queued | Readers may see an in-memory value before the write finishes. Reservation alone does not survive a crash. | Shard locks still held; no new value published. |
| Data written, no commit record | Each complete log batch can survive independently. A partial tail is not a complete batch. | Recovery rolls back uncommitted parts. With `always`, all data parts must sync before the first commit record is queued. |
| Commit records | None. Repeated writes to a key in one batch can share one final record. | One surviving marker suffices for process-crash recovery. Normal execution waits for all markers before publishing the new values. |
| Successful sync | Covers the sequences synced in each log, not a global transaction. | With `always`, data and then markers pass separate sync barriers before publication. |
| Successful reply | All affected write sequences have completed; `always` also waits for all required syncs. | The committed values have been published. `everysec` does not guarantee atomicity across power loss. |
| Clean close and reopen | Queued writes are drained and active files synced. The last write wins for each key. | Recovery preserves the committed batch, subject to subsequent writes. |

See the [multi-log tests](../internal/bitcask/multilog_test.go) for missing parts, repeated keys, write/sync errors and policy changes. The [prefix tests](release.md#p12-crash-prefix-checks) check truncated one- and four-log transactions. The [rotation tests](release.md#p13-rotated-crash-prefix-checks) also cover missing, empty and torn files when parts and markers occupy separate files. Both assume `always` sync ordering. The [process crash test](../cmd/casketdb/crash_test.go) kills the server after the last reply, not at every intermediate checkpoint.

A data log write, fsync or file rotation failure is sticky. The database rejects further writes and reports the original failure on `SAVE` and shutdown even with an empty queue. It still closes files and releases locks. A rotation can fail while reserving a commit record after another log has already received one. An error is not proof of rollback. Fix the disk, restart and check the recovered state before retrying a non-idempotent command. Do not rely on the page cache after a failed fsync.

## Crash recovery

On start, CasketDB:

1. Takes the directory lock. A second process on the same directory fails with an error.
2. Validates `SYSTEM` if present. It must contain a user list with `default`, a valid function dump, or both. An empty or invalid file stops startup. Restore a known-good backup; do not delete `SYSTEM` to bypass the error, as this can remove access controls.
3. Reads `META`, finishes or rolls back an interrupted merge in each log, and finishes an interrupted `FLUSHDB`.
4. Loads the logs in parallel. A bad hint checksum, gap or truncated hint triggers a scan of the data file. A valid hint is an index, not a full integrity check of the values. Records must belong to the correct log.
5. Cuts a torn tail of the last unhinted file back to the last complete batch. A checksum failure before the end of a file, or a valid final record after a damaged length, stops recovery rather than discarding the suffix. A corrupted final record can be indistinguishable from an interrupted write. A sealed file is never truncated to repair a tail.
6. Keeps a cross-log batch if its commit record reached at least one log, and writes the missing commit records. Otherwise it rolls the batch back, only for keys nobody overwrote afterwards.

On a standalone server an expired record acts as a deletion during load. In a cluster, records and their collection members are retained through load and merge until a replicated delete or replacement arrives. Reads still check the local deadline. See [expiry](replication.md#expiry).

With `everysec` or `no`, a power loss that destroys the unsynced tail of one log but not of another can break the atomicity of a cross-log batch. After `kill -9`, and with `always`, cross-log batches stay atomic.

## Merge

Deleted and overwritten values stay in the log until a merge rewrites it. Each log merges on its own:

- automatically, when dead bytes reach `-merge-ratio` of the log and the database is at least `-merge-min-bytes` (checked every `-merge-interval`);
- on `BGREWRITEAOF`, for all logs.

A merge copies live records of the sealed files into new files with hint files, then swaps them in. Writes continue during a merge. Before publishing the swap marker, the engine syncs the new files and any writes that could have superseded records during the scan. After a crash the next start either completes the swap or discards the unfinished result.

## FLUSHDB

`FLUSHDB` rotates every log, writes one atomic marker with the boundary of each log, and deletes the files before it. A crash in the middle is completed on the next start, so a flushed database never comes back.

## Data directory

```
data/
  META          format version and number of logs
  SYSTEM        stored users and function libraries, if present
  LOCK          directory lock
  FLUSH         present only while FLUSHDB is in progress
  log-000/      one directory per log
    000000001.data
    000000002.data
    000000002.hint
  log-001/
  ...
  raft/         Raft state, only in a cluster
```

Directories are created with mode `0700` and files with `0600`, readable only by the user that runs CasketDB. See [SECURITY.md](../SECURITY.md#security-model).

The record format is described in [architecture](architecture.md#on-disk-format).

### Changing the number of logs

The number of logs is fixed when a database is created. To change it, stop the node and copy the database into an empty directory with the new number:

```bash
casketdb -dir data -logs 8 -relog-to data8
```

The copy preserves TTLs, collection members, `SYSTEM` and the durable index. It also preserves expired records needed for Raft replay. The copy does not include the Raft directory. Start the node with `-dir data8`; in a cluster, copy the stopped node's `data/raft` to `data8/raft` first or pass `-raft-dir data/raft`. In the latter case that directory is still in use. Opening the source can perform normal crash recovery. Keep an offline backup until you have checked the result.

## Memory

Memory holds the key index — about 80–100 bytes plus the key length per key — and a copy of each log's active data file, up to `-max-file-size` (64 MB by default) per log. Values are read from memory-mapped sealed files and the page cache.

## Backups

There is no online backup command. For a consistent backup, stop the server and copy the whole data directory. In a cluster include the matching Raft directory even if it is outside `-dir`. Never combine directories from different nodes or points in time. Test a restore in isolation before relying on a backup; see the [upgrade checklist](release.md#upgrade-and-rollback).
