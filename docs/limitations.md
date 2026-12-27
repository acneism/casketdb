# Limitations and roadmap

CasketDB is a [release candidate](release.md). This page lists what it does not do yet, and how each limitation could be lifted. Nothing here is scheduled; it is a map, not a promise.

## Out of scope for v1

These are deliberate choices, not missing features:

- sharding data across nodes, as Redis Cluster does;
- databases other than `db 0`.

## Known limitations

| Limitation | Possible fix |
| --- | --- |
| All keys must fit in RAM: about 80–100 bytes plus the key length per key | Inherent to Bitcask; a disk-based index would be a different engine |
| HSCAN, SSCAN and ZSCAN return a whole collection in one reply | A cursor over the member table of a large collection |
| The start of a database reads every member of a large sorted set, one read per member | Keep the score of such members in hint files |
| A stream entry costs about as much memory as a key | Pack entries into records of up to 100, as Redis packs them into nodes |
| The fields of a large hash and the members of a large set, like keys, must fit in RAM | Inherent to Bitcask, see the first row |
| `CONFIG SET appendfsync` and `proto-max-bulk-len` change one node and last until restart | Store them with the users, as Raft entries |
| A cross-log transaction costs two write rounds plus about 60 bytes of header and commit per log | Hash tags like `{user}:…` in Redis Cluster, so that related keys land in one log |
| With `everysec` or `no`, a power loss can break the atomicity of a cross-log transaction | Fsync the parts before the commit records |
| Changing the number of logs needs a stopped node and a full copy of the data, `-relog-to` | Split and join logs in place |
| KEYS, SCAN and DBSIZE outside MULTI are not a point-in-time snapshot | MVCC versions, or KEYS under an all-shard lock |
| Merge checks every record's liveness with a separate shard lock | Batches grouped by shard |
| WATCH fires spuriously after a merge moves a watched key, and while a watched key is missing, when another key of its shard is created or deleted | A version per key, at 8 more bytes of memory per key |
| FLUSHDB, CONFIG, INFO, SELECT and similar commands are rejected inside MULTI | Run them after the transaction commits |
| A script that touches a key it did not declare runs again with every shard locked, and stops all other commands until it ends | Lock the shards of such keys as the script reaches them, when the lock order allows it |
| Clients get no `BUSY` reply while a long script runs; they wait | Answer `BUSY` to commands that wait for a script longer than a threshold |
| INFO, FLUSHDB and FLUSHALL cannot be called from a script | Run them without the shard locks the script holds |
| Expiry depends on the system clock | Detect a backward clock jump at start |
| No online backup | A backup command built on the hard-link snapshots |
| A node keeps its latest snapshot, which holds hard links, so disk space of files deleted by merge is freed only when a newer snapshot replaces it | Drop a snapshot once no follower needs it, which the Raft library does not do yet |
| Clients find the leader themselves, from `INFO replication` or a `READONLY` reply | Proxy writes to the leader, or reply with its address |
| Replicated expiry deletes follow the leader, but [visibility](replication.md#expiry) follows each node's clock. Cleanup needs a quorum, and clustered DBSIZE scans shards containing TTLs | Keep clocks synchronized; budget memory for delayed cleanup |
| A [Raft proposal](replication.md#writes-on-the-leader) cannot exceed 63 MiB, including keys and encoding overhead | Split independent writes into smaller batches; a single larger atomic change requires a different transport or entry format |
| An existing single-node database cannot join a cluster | Import through a snapshot when the cluster starts |
| Restoring a snapshot on a follower goes through a temporary database: about twice the key index in memory and a full rewrite of the data | Swap data files and rebuild the index in place |
| No production track record. [In-process tests](release.md#audit-follow-up--2026-12-28) cover clock jumps and selected file errors. Process-level tests cover crashes, partitions, leadership transfers and membership changes, not host clock changes or device failures | Rehearse recovery on the target storage; add clock and disk faults to the process-level tests |
