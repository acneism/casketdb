# Replication

A typical CasketDB cluster has 3 or 5 voters that agree on every write through Raft, using the library [github.com/acneism/raft](https://github.com/acneism/raft). Each node stores a full copy; there is no sharding between nodes.

## Guarantees

- **A write is acknowledged only after a majority of voters has it in the Raft log** and the leader has applied it. If the leader fails, the new leader has every acknowledged write. Redis replication, by contrast, is asynchronous and can lose acknowledged writes on failover.
- **Writes go to the leader only.** Followers answer `-READONLY You can't write against a read only replica.`
- **Every node serves reads.** By default a read may be stale: a follower, or a leader that has just lost its leadership, can return data that is behind the latest write. [Consistent reads](#consistent-reads) wait for committed writes, but [expiry](#expiry) still uses the reading node's clock. Reads never see uncommitted data.
- **A cluster of 3 voters survives one failed voter, a cluster of 5 survives two.**

## Starting a cluster

Start every node with the same `-raft-peers` and empty directories. The initial configuration comes from `-raft-peers`, so no bootstrap step is needed.

```bash
CASKETDB_REQUIREPASS=secret casketdb -addr 10.0.0.1:6379 -dir data -raft-id n1 -raft-cluster-id prod \
  -raft-peers n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000
```

`-raft-cluster-id` is optional. With it, a node refuses Raft connections from nodes that carry another cluster ID, so two clusters whose nodes share ids such as `n1` cannot talk to each other after an address is reused or `-raft-peers` is wrong. A node without an ID is still accepted, with a warning, so the ID can be added to a running cluster one node at a time.

The address in `-raft-peers` is how the other nodes reach that node's Raft transport; the node listens on it too, unless `-raft-listen` gives another address, for example behind NAT or in a container. `-addr` is where clients connect. Clients come from other hosts, so give every node the same password: without one, [protected mode](configuration.md#protected-mode) refuses them. The `redis-cli` examples below read it from `REDISCLI_AUTH`.

A failed leader is replaced after an election timeout, 1 s by default. `-raft-election-timeout` changes it; heartbeats go ten times as often. A lower value speeds up failover on a fast network, a higher one avoids needless elections across slow links.

Without Raft state, a node refuses to start a cluster or join one with `-raft-join` if its database has any indexed keys, a `SYSTEM` file or a nonzero [durable index](#durable-index-and-log-compaction). An empty `DBSIZE` is not enough: expired keys can still be in the index, and `FLUSHDB` does not clear `SYSTEM` or reset the durable index. To turn an existing single-node database into a cluster, start the cluster empty and load the data through a client.

Conversely, a standalone start is refused if the database has a nonzero durable index or the default `<dir>/raft` contains Raft state. This cannot detect a separate Raft directory if the node has not persisted an index yet. Keep the full startup configuration with the backup.

## Finding the leader

`INFO replication` on any node shows `role`, `raft_state`, `raft_term`, `raft_leader_id`, `raft_leader_addr` and the node's own place in the cluster: `raft_membership` (`voter`, `learner`, `removed` or `none`), `raft_voters` and `raft_learners`, and the log: `raft_commit_index`, `raft_applied_index`, `raft_first_index`, `raft_last_index` and `raft_snapshot_index`. On the leader, a line `raft_peer<N>` per other member gives its id, address, role, replication state (`probe`, `replicate` or `snapshot`), `match` and `next` index, `lag` behind the leader's last index, and whether it is `active` and `paused`. Clients find the leader themselves: from `INFO replication`, or by trying another node after a `READONLY` reply.

## What is replicated

The leader replicates the effects of a command, not the command. It runs the command in an ordinary transaction and sends the resulting operations — key, value, absolute expiry time, deletion — to Raft. As a result:

- every node stores the same result of INCR or APPEND and the same absolute deadline for `SET … EX`;
- replaying a data operation is harmless, since the operation is absolute;
- WATCH records versions on the node serving it. EXEC checks them there; an EXEC with writes must run on the leader.

A change to users or function libraries replaces the whole `SYSTEM` file through Raft. A script replicates its changes to keys, not the script.

PUBLISH and SPUBLISH run on the leader and travel through the Raft log as entries of their own; every node hands the message to its own subscribers when it applies the entry, so a client subscribed on any node receives it. See [pub/sub](commands.md#pubsub).

## Writes on the leader

The transaction proposes its operations to Raft while it still holds its key locks, so the order of entries in the log matches the order of dependent writes. It then marks the new values as proposed, releases the locks and waits for the commit without them. The next write to the same key builds on the proposed value and does not wait for the previous Raft round, so a hot key is not limited to one write per round trip.

A write command that ends up changing nothing — DEL or GETDEL of a missing key, SETNX of an existing key, EXPIRE of a missing key — still waits until the proposed values it read are committed before it answers. Its answer never rests on a write that could still be lost.

Reads see only committed values.

The limit is **63 MiB per encoded Raft proposal**, not per key or per argument. For a batch of pipelined writes, an EXEC or a script, the keys, member names, values and encoding overhead of all its changes count together. Even a short APPEND can exceed the limit: the leader replicates the resulting string. The same limit applies to a `SYSTEM` replacement and to each PUBLISH or SPUBLISH.

The leader rejects a larger proposal with `ERR replica: proposal too large for the raft transport` before it reaches the log. Raising `-proto-max-bulk-len` does not raise this limit.

## Leader changes

- A new leader accepts writes only after it has applied an entry of its own term, which guarantees that every entry from earlier terms is applied.
- A proposal carries the leader's term; the library rejects it if the term has changed. Only operations computed by the current leader reach the log.
- On a leadership change, proposed values are dropped. Writes that were waiting get `ERR replica: write interrupted by a leadership change, it may or may not be applied`: the write may or may not have been committed, as in any consensus system. Retry it if it is idempotent, or read the key to check.

`FLUSHDB` also goes through Raft. It waits for all started writes to finish first.

## Changing membership

The set of voters and learners, with their Raft addresses, is stored in the Raft log. `-raft-peers` matters only when a cluster is created and when a node joins; after that each node takes the membership from its log. `RAFT MEMBERS` on any node shows it.

Changes go one at a time and run on the leader. A second change while one is in progress returns `ERR replica: another membership change is in progress, retry`.

### Adding a node

1. On the leader, add the new node as a learner. A learner receives the log, or a snapshot if the log was compacted, but does not vote and does not count towards a majority, so a slow new node cannot stall the cluster. The reply is the `-raft-peers` value for the new node: itself and every current member.

   ```bash
   redis-cli -h 10.0.0.1 RAFT ADDLEARNER n4 10.0.0.4:7000
   "n4=10.0.0.4:7000,n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000"
   ```

2. Use the same version as the rest of the cluster. Start the new node with empty data and Raft directories, `-raft-join`, the cluster's `-raft-cluster-id` if it has one, and that `-raft-peers` value. When every member runs v0.15 or later, `-raft-peers` may list only the new node: it learns the members from the connections they open to it. An older member is reached only if the list names it. The node may also be started before step 1.

   ```bash
   CASKETDB_REQUIREPASS=secret casketdb -addr 10.0.0.4:6379 -dir data -raft-id n4 -raft-join \
     -raft-peers n4=10.0.0.4:7000,n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000
   ```

3. Promote it to a voter. `RAFT PROMOTE` waits until the learner has caught up with the leader, up to 10 minutes, then makes it a voter.

   ```bash
   redis-cli -h 10.0.0.1 RAFT PROMOTE n4
   ```

`INFO replication` on the new node shows `raft_membership:learner`, then `voter`. Keep an odd number of voters: 4 voters survive one failure, like 3, but need one more node for a majority.

Once the Raft log has been compacted, a new learner catches up from a snapshot. The leader takes one when a follower first needs it, and takes a new one when the latest snapshot predates a member, so learners added one after another all catch up.

### Learner replay in Raft v0.3.11

**Fixed for new joins in [Raft v0.3.12](https://github.com/acneism/raft/tree/v0.3.12).** A fresh node applies the log in order but keeps its initial connections until it reaches a configuration that includes its own ID. Earlier configurations do not replace the joining node's peer list or become its saved membership.

With v0.3.11, a learner replaying the log in several messages could install a peer list from before the current leader joined. It would then close the connection to the leader and reject reconnections. The leader still lists the learner in `RAFT MEMBERS`, but its `match` stops advancing. The joining node may report `raft_membership:none`, a fixed `raft_applied_index` and `rejected a connection from an unknown node` for the leader.

To reproduce on a disposable cluster, record a membership change, write several MiB, then add and promote a new node. Transfer leadership to that node while `raft_first_index` is still 1. Add a second learner and check that it applies the entire log, reaches `learner` and can be promoted. A successful snapshot installation does not exercise this path. See the [original failure](release.md#learner-replay-blocker) and the [v0.3.12 test results](release.md#verification-with-raft-v0312).

An upgrade does not rewrite a peer list already saved by v0.3.11. Do not count a stalled learner as a voter or delete its data on the assumption that `RAFT PROMOTE` failed. Check `RAFT MEMBERS` on the current leader before any further change. If the node is still a learner and cannot catch up, follow the [node replacement procedure](#removing-a-node) with a new ID and empty directories. A longer client timeout does not restore a dropped peer.

### Removing a node

```bash
redis-cli -h 10.0.0.1 RAFT REMOVE n2
```

Then **stop the removed node** and delete its directories. A removed node learns of its removal from the members that applied it, then stops its Raft node: it logs `this node was removed from the cluster`, answers every read and write with `ERR this node was removed from the cluster`, and `INFO replication` shows `raft_membership:removed`. The members remember removed nodes only until they restart, so a node that was down during its removal and returns after that is refused but not told; stop it yourself. To remove the leader itself, run `RAFT REMOVE` with its own id: it steps down once the change commits, and the others elect a new leader. Or transfer the leadership first.

To replace a failed node, remove it and add a new one with a new id and an empty directory.

### If a change is interrupted

On shutdown the server cancels membership waits before waiting for client handlers to exit, rather than waiting up to ten minutes for a learner to catch up. Cancellation only stops waiting: it does not undo a change already submitted to Raft. If the connection closes without a reply, check `RAFT MEMBERS` on the current leader before retrying.

If the leader changes or loses its majority while a change is in progress, the command returns `ERR replica: the membership change was interrupted and may or may not be applied, check RAFT MEMBERS`. Check `RAFT MEMBERS` on the new leader and repeat the command if needed. Repeating a change that was applied returns an error such as `n4 is already a member`.

## Leadership transfer

Before you stop or restart the leader for maintenance, hand its leadership over, so the cluster does not wait an election timeout for a new one:

```bash
redis-cli -h 10.0.0.1 RAFT TRANSFER n2
redis-cli -h 10.0.0.1 RAFT TRANSFER
```

Without an id, the leader tries the other voters one by one. The leader first brings the target up to date, then tells it to start an election at once. The command returns `OK` when the target leads.

While the transfer runs, usually for well under a second, the leader rejects writes with `READONLY`; clients retry on the new leader. If the target does not take over, the command returns `ERR replica: leadership transfer failed` with the reason, such as `n2 did not catch up within an election timeout` when it is down or behind, or `another node won the election`, and the old leader continues. Run the command on the leader; other nodes answer with the leader's id and Raft address.

## Consistent reads

`-raft-reads` sets how a node answers read commands — GET, MGET, EXISTS, TTL, KEYS, SCAN and the others — as well as WATCH and EXEC of a transaction without writes. Writes always go through Raft and are not affected.

| Mode | How a read works | Guarantee |
| --- | --- | --- |
| `local` (default) | The node reads its own data | May be stale |
| `linearizable` | The node asks the leader for its commit index. The leader confirms that it is still the leader with one heartbeat round to a majority, concurrent reads sharing the round. The node waits until it has applied that index, then reads its own data | Linearizable: the read sees every write acknowledged before it started |
| `lease` | Like `linearizable`, but the leader answers from its lease without a heartbeat round. Followers still ask the leader | Linearizable as long as node clocks run at rates that differ by at most `-raft-max-clock-drift` |

A consistent read works on any node: a follower forwards the question to the leader and then reads its own data, so followers take read load off the leader. The confirmed index is a lower bound: the read can see later applied writes, but never proposed values. The read barrier does not synchronize clocks or make [expiring keys](#expiry) disappear at the same instant on every node.

If no leader confirms the read within two election timeouts (2 s by default), the node answers `-TRYAGAIN No leader confirmed the read, retry.` Retrying is always safe. A node cut off from the majority, including a leader that has been deposed and does not know it yet, refuses consistent reads instead of answering with stale data.

### Lease reads

After a leader hears from a majority, no other node can win an election for at least an election timeout. The leader uses a slightly shorter period as a lease: (election timeout − 2 ticks) / (1 + drift), about 0.89 s by default. While the lease holds, it answers reads without a network round.

The lease measures time with each node's own clock. It stays correct as long as clock rates differ by at most `-raft-max-clock-drift` (0.1, that is 10%, by default); the absolute time and NTP steps do not matter. A leader process that was paused, by a long garbage-collection pause or a VM migration, counts the time it missed before answering. Use `linearizable` when you cannot bound clock rate differences, for example on overcommitted virtual machines.

## Durable index and log compaction

Every node applies committed entries to its data files without waiting for an fsync. To know how much of the Raft log it can drop, CasketDB tracks the durable index: the highest Raft index whose effects, and the effects of all earlier entries, are on disk in every log.

- After each batch of entries, the node records the index it has applied. On every fsync of the data files (once per second with `everysec`, on `SAVE` and on shutdown), it appends an index mark to each log. No fsync is added to the write path.
- The durable index is the minimum, over all logs, of the last mark covered by an fsync. After a crash it is the minimum of the last surviving mark in each log, so losing the unsynced tail of one log never overstates it.
- The Raft log is compacted without snapshots, up to 65,536 entries behind the durable index, once at least 65,536 entries can be dropped.
- On restart, a node replays only the entries after its durable index. Replay is idempotent.

With `-appendfsync no`, the data files are fsynced every 30 seconds, so the durable index, and with it the compaction of the Raft log, trails by up to that much. After a power loss a node replays the entries after the last fsync from its Raft log.

## Snapshots

A follower or learner that needs entries the leader has already dropped catches up from a snapshot. The snapshot lists the data and hint files and `SYSTEM`, if present, with their lengths. It hard-links the files where possible and copies them otherwise. A node keeps only its latest snapshot in `<raft-dir>/snap/`. Files held by hard links still take disk space after a merge.

The follower first checks the snapshot index and the file list against the files on disk. It copies just the listed lengths into a temporary database in `<raft-dir>/restore`, scans the data even when there are hints and checks that the durable index matches the snapshot index. If `SYSTEM` is present, the server validates its stored users and restores the function dump in an isolated Lua engine during this check, before the target database is flushed. Only the last unhinted data file of a log may have grown beyond its listed length.

A failed preflight leaves the local database intact. Only after preflight succeeds does the follower clear its keyspace, copy the data in batches, replace `SYSTEM` and sync at the snapshot index. Allow space for the temporary copy and memory for both key indexes. Installation is not an atomic file swap: an interrupted restore is marked in the Raft log and repeated on the next start.

During installation, or if it is left incomplete, a data read that passes its read barrier gets `-TRYAGAIN Snapshot installation in progress, retry.` instead of a partial result. This includes local reads, WATCH and read-only EXEC. Retry on another node or wait for installation to finish. If EXEC returned the error, start the transaction again.

## Raft directory

Give each node its own `-raft-dir` (default `<dir>/raft`). The node holds a separate lock on it until it closes. On systems with file locking, a second open fails even if the nodes use different data directories.

```
raft/
  LOCK        directory lock
  wal/        log segments, term and vote (hardstate), compaction and snapshot bounds (meta)
  snap/       snapshots
  restore/    temporary database while a snapshot is being restored
```

A Raft directory written by hashicorp/raft (CasketDB v0.9 and older, then named BitKV) is rejected at start. See the [changelog](../CHANGELOG.md#upgrading-from-v09).

## Mutual TLS between nodes

Without TLS, Raft traffic between nodes travels in plain text and a node accepts any peer that connects to its Raft port; the server logs a warning when its Raft address is not a loopback address. With mutual TLS, every connection is encrypted with TLS 1.3 and both sides present a certificate signed by the cluster's CA. The id a node claims must match its certificate, so a node cannot pose as another member.

```bash
casketdb -dir data -raft-id n1 -raft-peers n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000 \
  -raft-tls-cert n1.crt -raft-tls-key n1.key -raft-tls-ca ca.crt
```

A node certificate must:

- carry the node id as its first DNS name (subject alternative name), for example `DNS:n1`;
- allow both server and client authentication, since each node both accepts and opens connections;
- be signed by a CA in the `-raft-tls-ca` file.

CasketDB checks the certificate at start and refuses to run with one that does not fit, for example a certificate issued for another node. A CA and a node certificate can be made with OpenSSL:

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
  -subj "/CN=casketdb-ca" -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout ca.key -out ca.crt
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=n1" -keyout n1.key -out n1.csr
printf "subjectAltName=DNS:n1\nextendedKeyUsage=serverAuth,clientAuth\n" > n1.ext
openssl x509 -req -in n1.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 825 -extfile n1.ext -out n1.crt
```

All nodes of a cluster use TLS or none does: a node without TLS, or with a certificate from another CA, cannot talk to the others. To turn TLS on in a running cluster, restart all nodes with the flags. A certificate is read at start, so renewing it means restarting the node. To move to a new CA, first put both CAs into every node's `-raft-tls-ca` file and restart the nodes one by one, then switch the node certificates.

These flags cover only traffic between nodes. Serve clients over TLS with `-tls-addr`; see [TLS for clients](configuration.md#tls-for-clients).

## Upgrades

Nodes negotiate the Raft wire protocol, not how they apply entries, interpret `SYSTEM` or expire keys. Check the [changelog](../CHANGELOG.md) for the releases you are crossing. A compatible wire protocol alone does not make a rolling upgrade safe.

**Do not mix nodes that expire keys independently with nodes that replicate expiry.** An older leader does not replicate background expiry, and an older follower can discard collection members needed by a delayed [PERSIST](#expiry). The deletes use the existing log format, so a successful connection does not detect this difference.

For this change, stop client writes, let all members catch up and stop the cluster. Back up each node's data and Raft directories as a pair. Upgrade every voter and learner before restarting any of them, each with its own directories. Do not open a cluster database as a standalone server. Upgrading cannot recover members already discarded by an older node.

## Running without fsync

`-raft-unsafe-no-fsync` skips the fsync of Raft log segments, like `--unsafe-no-fsync` in etcd. Term, vote, log bounds and snapshots are still fsynced. A process crash stays safe, because the data is in the OS cache. A power loss is not: the node forgets acknowledged entries, and if the leader then fails, a new leader can be elected without them. The server logs a warning when the flag is set.

## Expiry

**Visibility follows local time.** Once a node's clock reaches the absolute deadline, the key reads as missing. Local reads need no leader for this. KEYS, SCAN and DBSIZE exclude the key. `INFO keyspace` counts indexed keys, so it can still include the key. Even with `linearizable` or `lease` reads, two nodes with different clocks can disagree near the deadline. Keep clocks in sync with NTP.

**Only a leader ready to accept writes proposes expiry deletes.** It rechecks the keys under lock and skips keys with a pending write. Every node removes the key and its member table when it applies the delete, not when its own clock reaches the deadline. Without a majority, cleanup can lag behind visibility. Merge reclaims the old records later.

For example, the leader accepts PERSIST on a large hash just before its deadline. A follower applies that change after the old deadline, perhaps after a restart. The change clears the deadline on the hash, but does not send its fields again. Keeping the fields through restart, merge and snapshot restore makes the whole hash visible again. A new PERSIST on a key already expired on the leader still returns 0. See [ADR 14](adr/0014-replicated-expiry.md).

## Limitations

What clusters cannot do yet, such as sharding across nodes, is listed in [limitations](limitations.md).
