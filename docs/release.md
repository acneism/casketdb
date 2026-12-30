# Release criteria and upgrade checklist

`1.0.0-rc.1` is a candidate, not a production certification. A successful build on one OS does not exercise another OS's file locks, memory mapping or crash recovery. Record the commit, toolchain, test results and backup rehearsal for the **same revision** before promoting it.

## Nightly builds

[GitHub Releases](https://github.com/acneism/casketdb/releases) lists unsigned test builds as `nightly-<short-sha>`, using the first 12 characters of the commit SHA. They are pre-releases, never `Latest`. Each includes `SHA256SUMS` and six archives: `.zip` for Windows and `.tar.gz` for Linux and macOS, each for `amd64` (Intel/AMD x86-64) and `arm64` (including Apple silicon). Each archive contains the server, `BUILD.txt` with the full commit and target, and license and notice files. `INFO`, startup logs and metrics distinguish these builds with `+nightly.<short commit>`.

Download the archive for your machine and `SHA256SUMS` from the **same release**. Before extracting, compare the SHA-256 digest with the entry for that exact filename. Use `sha256sum <archive>` on Linux, `shasum -a 256 <archive>` on macOS or `Get-FileHash -Algorithm SHA256 <archive>` in PowerShell. Do not run a file if the digests differ.

[Nightly](https://github.com/acneism/casketdb/actions/workflows/nightly.yml) is scheduled at 02:00 UTC. Once the vulnerability, fault and fuzz checks pass, the archives are available as a workflow artifact for seven days. Publication also requires the current `main` tip and successful push CI for that exact commit. A repeat run leaves existing tags and releases untouched. If CI was still pending, rerun the failed `publish` job once CI passes.

To test without publishing, choose **Run workflow** and leave **Publish a new nightly pre-release from main** unchecked. To publish manually, choose `main` and check the box. Other branches cannot publish through this workflow.

## P13 rotated crash-prefix checks

The [P13 test](../internal/bitcask/p13_rotationprefix_test.go) extends the [P12 matrix](#p12-crash-prefix-checks) across file boundaries. In a disposable four-log database with `SyncAlways`, set `MaxFileSize = 1` to force each log's old value, transaction part and commit marker into three successive files. Close the fixture and use a fresh copy per case. Each target file can be absent, empty, one byte short or complete.

- **Parts:** remove all markers and vary the four part files. All 256 cases must recover four old values.
- **Markers:** keep every part complete and vary the four marker files. All 81 cases without an intact marker must recover four old values. The other 175 must recover four new values.

Check values and cardinality on first open and again after merge, close and reopen. The two phases share the complete-parts/no-marker-files boundary: 512 cases, 511 distinct file states. This is a conservative model of intermediate states under [the two sync barriers](persistence.md#standalone-crash-contract), not a physical power-loss test or permission to lose a synced write. It does not change the `everysec` contract.

On `614e3ac` plus these tests, Go 1.27.5: `go test -timeout 20m -count=1 ./internal/bitcask` passed on Windows amd64. On Linux amd64 under WSL2, `go test -race -count=2 -run '^TestP1[23]' ./internal/bitcask` passed **1,024/1,024 P13** and **442/442 P12** cases. The full `go test -race -count=1 ./internal/bitcask` also passed.

## P12 crash-prefix checks

The [P12 tests](../internal/bitcask/p12_crashprefix_test.go) exercise the storage engine's atomic `DB.Update` path, not a pipeline of independent SETs. Start with synced old values, perform one atomic overwrite under `SyncAlways`, close the fixture, and truncate **a fresh copy** for each possible outcome below. The retained prefixes represent intermediate states during the transaction, not permission to lose an acknowledged `always` write.

- **Four logs:** before the first barrier, retain none, all but the last byte, or all of each new part, with no markers. All 81 cases recover four old values. After the first barrier, retain all parts and make the same three choices for each commit marker. In 16 cases no marker is complete (all old); in 65 at least one survives (all new). Check values and cardinality on open and again after merge, close and reopen. The two phases share the all-parts/no-markers boundary: 162 cases, 161 distinct prefix combinations.
- **One log:** cut at every byte boundary from the previous end through the end of the two-key batch. All 58 incomplete prefixes recover both old values; only the full batch recovers both new values.

On `c863f87` plus these tests, Go 1.27.5: `go test -count=1 ./internal/bitcask` passed on Windows amd64. On Linux amd64 under WSL2, `go test -race -count=2 -run '^TestP12' ./internal/bitcask` passed **442/442** cases and `go test -race -count=1 ./internal/bitcask` passed. This model assumes the [sync ordering](persistence.md#standalone-crash-contract); it does not test actual power loss, directory durability, reordered writes, interrupted merge, concurrent transactions or Raft. It does not extend `always` guarantees to `everysec`.

## P11 independent log checks

The external P11 `skip-busy` patch was tested only in a temporary Linux copy of `4a72dd1` under WSL2. **Not adopted or timed.** The [Azure log-count screen](benchmarks.md#azure-p11-set-controls-and-log-count) used the unchanged RC.

- On the RC, overwriting the same 16 keys in 16 distinct shards yielded 1, 2 or 4 wait points and logical writes for 1, 2 or 4 logs, always 560 record bytes. All six layout × `everysec` / `always` cases passed readback after restart. Blocking writer election on the first log prevented the idle second log from draining in both policies. This expected failure of the experimental progress assertion is not a lost ACK.
- The isolated patch deferred busy writers once, then waited for all outstanding writes and the required syncs. Focused storage and server tests passed 20 Linux `-race` repetitions. Extra checks exercised an owned writer and an `everysec` → `always` transition on the candidate path. `internal/bitcask`, `internal/server` and `cmd/casketdb` passed under `-race`, as did 150,000 differential commands against Redis 7.2.16 (seeds 1, 97 and 1234). This does not establish a speedup, power-loss safety or [release readiness](#release-gates).

## P10 and CDB-07 checks

Local checks based on `28e20d8`, Go 1.27.5, Windows amd64 and Linux amd64 under WSL2. The [server test client](../internal/server/server_test.go) previously set one absolute deadline when dialing. A `net.Pipe` regression with an expired deadline failed immediately on PING (`write pipe: i/o timeout`). `testConn.do` now sets one ten-second budget for the write and reply **after** encoding each command. Direct reads, explicit short deadlines, benchmark clients and production timeouts are unchanged.

- The deadline and [RESP chunk-boundary tests](../internal/resp/resp_test.go) passed 20 Linux `-race` repetitions. Large tracking replies, sorted-set model, partial pipeline flush and client limits passed two each. The earlier external P10 timeouts remain failures of those runs, not proof of a data race or evidence that every timeout had the same cause.
- The [GET regressions](../internal/bitcask/db_test.go) check the inclusive expiry boundary against a transaction opened before expiry, and mutate returned buffers during concurrent writes, merge and close. The [P10 clock candidate](benchmarks.md#p10-get-clock-candidate) was applied only to a temporary copy with the same deadline fix. Its focused GET and independent-log checks passed five Linux `-race` repetitions.
- The RC with test changes and the isolated candidate each passed the Linux package suite under `-race` and 150,000 differential commands against disposable Redis 7.2.16 instances (seeds 1, 97 and 1234). These are correctness checks, not performance measurements or [release certification](#release-gates).

## Local GET/SET checks — 2026-12-29

Working tree based on `c0e835c`, with test and documentation changes only. Go 1.27.5 on Windows amd64 and Linux amd64 under WSL2. These are local checks, not a new CI run or a release certification.

- Build, vet and full tests passed on Windows and Linux; Linux `-race` and Windows golangci-lint v2.14.0 passed. Linux coverage: Bitcask 87.8%, replica 88.9%, server 88.5%. The differential suite passed 50,000 commands for each of seeds 1, 97 and 1234 against a disposable Redis 7.2.16.
- The [P08 routing checks](benchmarks.md#p08-routing-audit) include [independent log failure and sync-transition tests](../internal/bitcask/multilog_test.go). Each passed 50 runs on Windows and 50 under Linux `-race` (`-count=25 -cpu=1,4`). A failed journal must surface a sticky error without losing an acknowledged update to a healthy journal. Changing to `always` before await must cover both log sequences; repeated keys retain their last value after merge and reopen. The independent path is not an atomic transaction.
- [TestStandaloneCrashRecovery](../cmd/casketdb/crash_test.go) passed all four cases three times on Windows and ten times with a Linux `-race` test harness driving the regular RC binary. It kills the child after the last ACK for either 16 pipelined SETs with repeated keys or one four-log MSET, under both `everysec` and `always`. Cardinality and binary values matched on reopen without `SAVE`. This kills a process, not the OS page cache. `TestDurableIndexNeverOverestimates` separately checks simulated loss of unsynced tails.
- The [mixed GET/SET test](benchmarks.md#mixed-getset-recovery) passed with 64 million commands and full readback after clean restart on Linux. At 50 connections the RC beat [Redis 7.2.16](benchmarks.md#paired-redis-7216-check) on throughput but not p99. Against [Redis 8.12.2 with three I/O threads](benchmarks.md#paired-redis-8122-check), neither GET nor SET met the 10% throughput criterion. See [P07](benchmarks.md#p07-recommendation-status) and [P08](benchmarks.md#p08-recommendation-status) for remaining work.

The three Linux fault scenarios ran ten minutes each with Raft fsync enabled. Porcupine accepted **15/15 epochs**. The harness recorded 2,622,893 completed operations and left 1,408 unknown outcomes open; it did not count them as successes. All six [nightly](../.github/workflows/nightly.yml) fuzz targets passed ten minutes each locally (one worker per target, 6,413,848 executions).

| Scenario | Completed | Unknown | Faults or membership changes |
| --- | ---: | ---: | --- |
| Linearizable reads | 840,276 | 550 | 128 kills, 159 partitions, 70/88 leadership transfers completed |
| Lease reads | 927,673 | 670 | 145 kills, 155 partitions, 53/82 leadership transfers completed |
| Membership | 854,944 | 188 | 180 additions and 179 removals, none failed |

These checks do not replace the [release gates](#release-gates), including hosted CI and nightly runs for the same revision, macOS, the container restart and upgrade/restore rehearsals.

## Hosted checks on 2c4b843 — 2026-12-28 UTC

[CI run 52376359764](https://github.com/acneism/casketdb/actions/runs/52376359764) passed all eight jobs on [2c4b843](https://github.com/acneism/casketdb/commit/2c4b8436d208dda837b5ffaf6d5334481df9cc4e), including native Linux, Windows and macOS tests, Linux `-race`, the Redis differential test and the TLS container restart. Linux coverage was 87.8% for Bitcask, 88.9% for replica and 88.5% for server.

[Nightly run 52376243415](https://github.com/acneism/casketdb/actions/runs/52376243415) passed the vulnerability scan, six ten-minute fuzz targets, three ten-minute fault scenarios and packaging. Porcupine accepted all 15 epochs across linearizable reads, lease reads and membership changes. The harness recorded 9,590,875 completed operations and left 1,410 operations with unknown outcomes open. The membership test confirmed 205 additions and 204 removals with no failures. All six archives passed checksum, build metadata and license checks. Publication was skipped.

The [hosted pipeline control](benchmarks.md#hosted-pipeline-control) against `671f32d` found a 29.22% reduction in median time per pipelined GET and no significant timing change for SET, parallel SET or INCR. These checks apply to `2c4b843`, not to later commits or a stable release.

## Standalone GET checks — 2026-12-28

Local working tree based on `671f32d`, including the list insertion changes below. The Linux binary built from the edited sources matched the [direct GET candidate](benchmarks.md#standalone-get) byte for byte. This is not a published build or a comparison against Redis throughput.

- On Windows and Linux amd64 (WSL2), Go 1.27.5: `go vet`, build and full tests with coverage passed. Bitcask reached at least 87.9%, replica 88.9% and server 88.5%. Linux `-race`, module checks and golangci-lint v2.14.0 passed. The nine opt-in TCP GET cases passed at 4,097 commands on each OS and under Linux `-race` at 65 commands with `-cpu=1,4`.
- [Storage tests](../internal/bitcask/db_test.go) cover the overlay before write completion, private buffers, expiry, wrong type, a closed database, corruption, concurrent writes and pending proposals. The [SET batch test](../internal/server/batch_test.go) checks replacement of collections, TTLs and binary strings through merge and reopen. The differential suite passed 50,000 commands per seed (1, 97, 1234) against a disposable Redis 7.2.16.
- The [three-voter partition test](../cmd/casketdb/get_test.go) passed three times in each read mode on Linux. Once isolated, the former leader had to return `TRYAGAIN` for a GET without confirmation under `linearizable` or `lease`; `local` could still read the applied value.

## List insertion checks — 2026-12-28

Local working tree based on `671f32d`, not a release commit. See [LINSERT measurements](benchmarks.md#linsert-on-large-lists) and the separate [atomic pair controls](benchmarks.md#atomic-two-key-writes). Go 1.27.5 on Windows amd64 and Linux amd64 (WSL2): vet, build and the full test suite passed. Coverage on both was 87.8% for Bitcask, 88.9% for replica and 88.5% for server. Linux `-race` and Windows golangci-lint v2.14.0 passed.

- The [transaction model](../internal/server/list_transactions_test.go) checked 32,000 queued commands across eight seeds, including merges and reopens. [Targeted tests](../internal/server/linsert_test.go) check the exact proposed positions, unchanged generation, negative positions, empty values, missing members, a CRC failure during the shift and rollback of a torn `EXEC` batch.
- On disposable Redis 7.2.16, the differential test passed 50,000 operations per seed (1, 97, 1234). Another 128 `LINSERT` operations on a large list matched Redis in both reply and full list contents. Standalone processes killed with `SIGKILL` after an acknowledged `EXEC` recovered both lists and the TTL under `always`, `everysec` and `no`. This does not test a power cut.
- On a three-voter cluster, a transaction combined LPUSH, LINSERT on both sides, a missing pivot and LMOVE to another key. Both followers matched the leader before and after merge and restart. For this single 256-element fixture, the `EXEC` entry payload in copies of all three stopped Raft logs was 5,830 bytes before and 1,654 after (`len(Entry.Data)`, not WAL segment size or device writes).
- A separate test build changed only the Raft compaction thresholds to 16 entries and 4 trailing entries. A stopped follower caught up by snapshot at index 104. The restored contents and TTL survived merge and a full restart. This exercised installation, not the time to compact at production thresholds.

## Packaging and benchmark checks — 2026-12-28

On `07789b2`, [CI](https://github.com/acneism/casketdb/actions/runs/52182419162) passed all eight jobs after GitHub assigned a macOS runner. [Nightly](https://github.com/acneism/casketdb/actions/runs/52182419141) passed the vulnerability scan, three fault scenarios, five fuzz targets and packaging. Making the staged license copies writable by their owner fixed the cleanup failure on `34f129e` without changing permissions in the Go module cache. All six archives passed checksum, build metadata and license checks. Publication was skipped on the release branch.

The [pipeline benchmark control](benchmarks.md#pipeline-benchmark-control) compared `07789b2` and `2e73b99` on one runner. Its 80 samples check the benchmark workflow, not the release gates for a later commit.

## Checks on 34f129e — 2026-12-28

[CI](https://github.com/acneism/casketdb/actions/runs/52180538528) passed all eight jobs, including native Linux, macOS and Windows tests, the Linux race suite, Redis differential and a TLS container restart on the same volume. Linux coverage was 87.7% for Bitcask, 88.9% for replica and 88.2% for server. The vulnerability scan passed despite a warning when it tried to restore the Go cache a second time.

[Nightly](https://github.com/acneism/casketdb/actions/runs/52180538487) **failed during packaging**. The runner could not remove read-only license directories copied from the Go module cache. No artifact was uploaded. The vulnerability scan, all five ten-minute fuzz targets and all three fault scenarios passed. Porcupine accepted all 15 epochs (11,831,429 completed operations and 1,320 with unknown outcomes left open). The membership test confirmed 195 additions and 193 removals with no failures.

A separate Linux rehearsal used clean builds of `43dcfb7` and `34f129e` with generated data. Both read independent copies of a standalone database after `SIGKILL` following acknowledged writes. On a restored four-voter cluster, one learner caught up by log replay and another by snapshot at index 139,295. All 139,264 increments were unique and consecutive. After a leadership transfer, membership changes, `SAVE` and restart, the three remaining voters agreed on membership, the counter, collection contents, a binary value, TTL, users and a function. The old build restored a separate copy of the original backup. This does not replace a rehearsal with the target workload.

## Audit follow-up — 2026-12-28

The audit covered `7ff6bf9`. These follow-up checks used the local candidate based on `43dcfb7`, including Raft v0.3.12, the list position index and the subsequent fixes. This is separate from both the earlier working-tree runs below and the checks required on a release commit.

- Before the ACL fix, the new tests showed that EXEC ran a revoked command, MSET wrote both keys after access to the second was revoked, denied keys were tracked and buffered writes retained stale privileges. The RESP2 subscriber restriction was already present in the working tree. After the fix, comparisons with an isolated Redis 7.2.16 matched the EXEC replies for a revoked SET followed by an allowed INCR, a revoked second key of MSET, and both errors for two pipelined SETs on a RESP2 subscriber. Tests also cover RESP3, partial frames, UNWATCH, scripts, functions and a concurrent ACL change at transaction entry.
- A failed file rotation while reserving the second commit marker previously allowed a later write. A filesystem error at this point now stops writes until restart. Tests also close the data file before write or sync, cut cross-log list records, merge and reopen. Three in-process Raft nodes with independent manual clocks check forward and backward jumps, follower merge, removing a deadline and replicated expiry. These are not tests of physical device loss, power cuts or clock changes on the host.
- Go 1.27.5 on Windows amd64 and Linux amd64 (WSL2): formatting, module checks, vet, build, tests with coverage, golangci-lint and govulncheck passed locally. Bitcask coverage was 87.7% on Windows and 87.9% on Linux; replica 88.9% and server 88.2% on both. The Linux race suite passed. The targeted ACL and pipeline tests passed 20 ordinary and 10 race runs on Linux.
- The differential test passed 50,000 operations per seed (1, 97 and 1234) on disposable Redis 7.2.16. The Linux build read a standalone backup from `43dcfb7`. After `SIGKILL` following acknowledged MSETs without `SAVE`, both builds read independent copies of the recovered data, including 2,560 new keys, collection contents, TTLs, ranks and a 262,400-byte value.

## Verification with Raft v0.3.12

On 2026-12-28 the working tree based on `43dcfb7` used the published [Raft v0.3.12](https://github.com/acneism/raft/tree/v0.3.12) without a workspace or `replace`. Both the [commit](https://github.com/acneism/raft/actions/runs/52162528696) and [tag](https://github.com/acneism/raft/actions/runs/52163151300) passed Raft CI. These are **not** CI runs for CasketDB. The [release gates](#release-gates) still apply.

`TestLearnerReplaysOlderMembership` failed with v0.3.11, then passed five consecutive times on each of Windows and Linux with v0.3.12. The test forces a leadership transfer and replays the log in small messages. It requires the new learner to become a voter without a snapshot and replicate a later write.

- Go 1.27.5, amd64: `go vet`, build and all packages with coverage passed on Windows and Linux (Ubuntu 24.04 under WSL2). Bitcask coverage was 86.8% on Windows and 86.9% on Linux. Replica reached 88.9% and server 88.1% on both. Linux `go test -race ./...`, formatting, module checks, golangci-lint and govulncheck passed. The source and module files matched across systems. `go version -m` confirmed v0.3.12 in both servers and the Linux fault harness.
- The differential test passed against disposable Redis 7.2.16 for seeds 1, 97 and 1234, 50,000 commands per seed. All five fuzz targets passed ten minutes each (4,189,012 executions). Both the old and updated binaries read separate copies of the standalone database after `SIGKILL` following an acknowledged `MSET` without `SAVE`. The checks covered lists, sets, sorted-set scores and ranks, streams, TTLs, a binary value and 2,560 new keys. A process crash is not a power failure.
- All six local nightly archives passed SHA-256, version, architecture, dependency and license checks. The Windows amd64 archive passed 307,200 pipelined list, set and sorted-set commands without missing or duplicate members. The Linux amd64 archive passed TLS 1.3, AUTH, ACL, TTL, stored function, `INFO` and metrics checks across restart without the bootstrap password. These archives identify the parent commit of a modified checkout. This did not test the container image or run a macOS binary.

Each Linux cluster test below ran for ten minutes. Porcupine accepted all 15 epochs (3,015,738 completed operations). The 1,442 operations with unknown outcomes stayed open in their histories. The membership run also required every requested change to be confirmed within the retry budget.

| Scenario | Completed | Unknown outcome | Result |
| --- | ---: | ---: | --- |
| Membership | 886,617 | 215 | 188 added, 187 removed, no failures |
| Linearizable reads | 957,065 | 629 | 155 kills, 143 partitions, 48/69 transfers |
| Lease reads | 1,172,056 | 598 | 126 kills, 167 partitions, 63/80 transfers |

Separate copies of one four-voter backup reproduced the v0.3.11 stall at index 7 of 28. With v0.3.12 the learner reached 28 by replay and was promoted. All 139,264 `INCR` results from 64 clients were unique and consecutive. Another learner installed the snapshot at 139,295, was promoted and took leadership. After removing two voters, `SAVE` and a full restart, all three remaining voters agreed on the counter, sorted set, hash, binary value, TTL, ACL and stored function. The `43dcfb7` binary restored the original four voters from an independent backup copy. This used generated data, not a production workload.

## Local verification on 43dcfb7 — 2026-12-27

**Historical failure:** the working tree based on `43dcfb7` failed the membership test with `github.com/acneism/raft v0.3.11` from `go.mod`. The [learner replay experiment](#learner-replay-blocker) used a different build. See the [v0.3.12 verification](#verification-with-raft-v0312) for the subsequent fix.

- Go 1.27.5, amd64: `go vet`, build and all packages with coverage passed on Windows and Linux (Ubuntu 24.04 under WSL2). On both, coverage was 86.7% for Bitcask, 88.9% for replica and 88.1% for server. The source and module files matched. Linux `go test -race ./...`, formatting, module checks, golangci-lint and govulncheck passed.
- The differential test passed against disposable Redis 7.2.16 for seeds 1, 97 and 1234, 50,000 commands each. All five fuzz targets passed ten minutes each (6,578,321 executions). All eight [pipelined writes](benchmarks.md#pipelined-writes-on-the-release-candidate) exceeded half the throughput of Redis AOF in each of three rounds.
- A `43dcfb7` binary populated a list, a set and a sorted set with 8,192 elements each, a stream with 2,048 entries, TTLs and a 262,400-byte value. The new server read both an offline backup and the original, updated and removed members, changed the value and wrote 2,560 keys through `MSET`. After `SIGKILL` following the last reply, without a final `SAVE`, both binaries read independent copies of the crash image. All keys, remaining members, scores, ranks, stream entries, TTLs and the binary value matched. This tests a process crash, not power loss or an in-place downgrade.
- All six local nightly archives passed checks for SHA-256, build metadata, target, licenses, notices and Unix executable modes. The Windows amd64 archive passed 51,200 commands each of `LPUSH`, `LPOP`, `SADD`, `SPOP`, `ZADD` and `ZPOPMIN` with 50 clients and pipeline depth 16. Every member came back once with the expected score where applicable; no empty key remained. The Linux amd64 archive passed TLS 1.3, AUTH, ACL, TTL, stored function, `INFO` and metrics checks before and after a clean restart without the bootstrap password. This was not a container test. The local archives identify the parent commit of a modified checkout.

### Learner replay blocker

Each Linux run below injected faults or changed membership for ten minutes. Porcupine accepted all five epochs in each run. An operation with an unknown outcome stays open in the history; it is not a failed history. The membership test also checks whether the requested changes complete.

| Raft build | Scenario | Completed | Unknown outcome | Result |
| --- | --- | ---: | ---: | --- |
| v0.3.11 | Linearizable reads | 764,985 | 567 | 156 kills, 135 partitions, 59/73 transfers |
| v0.3.11 | Lease reads | 866,253 | 547 | 156 kills, 127 partitions, 67/87 transfers |
| v0.3.11 | Membership, original harness | 1,040,298 | 190 | Reported pass despite 2 failed additions; 114 added, 113 removed |
| v0.3.11 | Membership, stricter harness | 1,142,761 | 152 | **Failed:** 3 promotions timed out; 115 added, 115 removed |
| Local patch | Membership, stricter harness | 889,444 | 180 | 183 added, 181 removed, no failures |
| Local patch | Linearizable reads | 839,658 | 556 | 130 kills, 164 partitions, 50/77 transfers |
| Local patch | Lease reads | 782,905 | 715 | 147 kills, 149 partitions, 64/88 transfers |

Three learners stopped at the same log index, 10,758. A [smaller reproduction](replication.md#learner-replay-in-raft-v0311) stalled at index 3 of 16. The proposed change to `node/membership.go` in Raft leaves the joining node's configuration empty until the first configuration that includes it. It still applies each entry to the state machine. The regression test failed on unmodified v0.3.11 and passed with the patch, as did Linux race checks of the patched `raft/node` and CasketDB replica packages.

A separate rehearsal used isolated copies of the same four-voter offline backup made by `43dcfb7`. The stock learner stopped at index 7 of 28 and logged rejection of the leader as an unknown node. With the patch it reached 28 by replay and was promoted. Sixty-four clients then received every `INCR` result from 1 through 139,264 exactly once. After compaction another learner caught up by snapshot at 139,295, was promoted and took leadership. After removing two voters, `SAVE` and a full restart, all three remaining voters agreed on the counter, sorted set, hash, binary value, TTL, ACL and stored function. Rollback used the old binary and a separate copy of the pre-upgrade backup.

These experiments used a local patch, not the [released dependency tested later](#verification-with-raft-v0312).

## Local verification — 2026-12-27

These checks used the working tree based on `dc95a20` with the [pipelined write changes](benchmarks.md#earlier-write-comparison-based-on-dc95a20), not a published build.

- Go 1.27.5, amd64: all packages passed with coverage on Windows and Linux (Ubuntu 24.04 under WSL2). Linux coverage was 86.0% for Bitcask, 87.8% for replica and 88.0% for server. The Linux `go test -race` run also passed. The Linux source and module files were compared with the Windows working tree.
- The differential test passed against disposable Redis 7.2.16 for seeds 1, 97 and 1234, 50,000 commands each, with the project's documented tolerances. Formatting, vet, build, module checks, golangci-lint and govulncheck passed.
- The five fuzz targets passed at CI durations. Porcupine accepted three one-minute Linux fault histories (linearizable reads, lease reads and membership changes): 133,849 completed operations and 131 with unknown outcomes. All 23 member additions and 23 removals succeeded.
- All six local nightly archives passed checksum and executable checks. Against the extracted Windows amd64 binary, 50 clients at pipeline depth 16 issued 51,200 commands each of `LPUSH`, `LPOP`, `SADD`, `SPOP`, `ZADD` and `ZPOPMIN`. The three pop runs returned every inserted member exactly once, with matching scores for the sorted set. Each key was gone after the last pop. The local packages were built from a modified checkout, not a published commit.
- The pre-optimization binary wrote a list, set and sorted set with 4,096 elements each and TTLs. The new binary read them, removed 1,024 elements from each, wrote 2,560 keys through pipelined `MSET` and updated a score. After `SIGKILL` without a final `SAVE`, the new binary and then the pre-optimization binary read every remaining element, score, TTL and key. This checks a process crash, not power loss.

Still required on the final revision: hosted CI including macOS and the container restart test, full nightly durations and a backup rehearsal on representative data. These local checks do not promote the candidate to stable.

## Local verification — 2026-12-26

These results are for the `1.0.0-rc.1` working tree based on `ff22c4e`, not a tagged build or a CI run.

- Windows amd64, Go 1.27.5: all packages passed `go test -count=1 -p 1 -timeout 20m -cover ./...` with `CASKETDB_TEST_ELECTION_TICKS=2000`. Coverage was 84.6% for Bitcask, 87.8% for replica and 87.8% for server. The Redis differential test was skipped.
- Formatting, module checks, vet, build, golangci-lint and govulncheck passed. Linux amd64 and macOS arm64 builds cross-compiled but were not run.
- All five fuzz targets passed at CI durations (30–60 seconds). Porcupine accepted all three one-minute fault runs: linearizable reads, lease reads and membership changes. The histories contained 654,954 completed operations and 151 with unknown outcomes.
- Standalone and three-node upgrades from `v0.15.0` preserved values, hash fields, TTLs and ACLs. Rollback used the old binary and separate pre-upgrade backups.
- On the upgraded cluster, 64 clients issued 139,264 `INCR` calls on one key. Every value from 1 to 139,264 was returned exactly once. After log compaction, a new learner caught up from the snapshot at index `139273`. It retained the counter, 250 hash fields, TTLs, ACLs and a stored function. It was promoted and took leadership. After removal of the old leader, `SAVE` and a full restart, all three voters agreed.
- A Windows process serving TLS 1.3 passed `SAVE`, forced termination and restart without `CASKETDB_REQUIREPASS`. Authentication was still required, the read-only user could not write, and `FCALL`, `PTTL`, `INFO` and metrics returned the expected results. This did not test the container image.

At the time of that run the Linux, macOS, Redis, container and full nightly checks were still outstanding. The rehearsal used generated data. Repeat it on isolated copies of the target workload before deployment.

## Release gates

- [ ] [CI](../.github/workflows/ci.yml) passes on Linux, Windows and macOS. Check formatting, `go mod tidy -diff`, `go mod verify`, `go vet ./...`, `go build ./...`, golangci-lint and govulncheck. On Linux require at least 80% coverage in each of `internal/bitcask`, `internal/replica` and `internal/server` and a clean `go test -race ./...`.
- [ ] Run the [differential test](../CONTRIBUTING.md#differential-tests) against **disposable Redis 7.2 only**. It runs `FLUSHALL`. A skipped test is not a pass.
- [x] Resolve the [learner replay blocker](#learner-replay-blocker) in the pinned Raft dependency. [Verified with v0.3.12](#verification-with-raft-v0312): a fresh learner replays configurations older than the current leader without a snapshot or local dependency override.
- [ ] Run [nightly](../.github/workflows/nightly.yml) on this revision: ten minutes each of faults with linearizable reads, faults with lease reads and membership changes, plus all six fuzz targets. Require no unconfirmed membership changes after retries. Inspect any unknown histories or failing seeds. Keep regression tests for every fix.
- [ ] Verify that the `container` job in CI builds the [image](../README.md#quick-start), checks the non-root user and licenses, and starts a second container on the same volume. Check TLS, AUTH, ACL, a persisted function and a key with a TTL, plus the version in `INFO` and [metrics](monitoring.md).
- [ ] Rehearse the upgrade and a restore on isolated copies of a representative database and cluster. Test a learner catching up by snapshot, a leadership transfer, and `SAVE` followed by a restart. Verify sample values, collection members, TTLs, users and functions, not just key counts.
- [ ] Review the [threat model](threat-model.md#checklist), [limits](commands.md#limits) and [known limitations](limitations.md#known-limitations). In particular, `everysec` and `no` cannot guarantee cross-log atomicity through power loss. Do not use `-raft-unsafe-no-fsync` for durable replication.

See [contributing](../CONTRIBUTING.md#running-tests) for the commands and test prerequisites. Before publishing a stable build, update the version, changelog and support policy together and rerun the gates on that build.

## Upgrade and rollback

1. Inventory each node's flags, environment, ID, data directory and Raft directory. Confirm the [configuration ranges](configuration.md#flags), free disk space for recovery and snapshots, and the [proposal size limit](replication.md#writes-on-the-leader). Keep clocks synchronized.
2. Stop client writes. In a cluster confirm the leader and membership, wait for every node to apply the committed writes, then stop **all** voters and learners. Do not mix versions that handle expiry differently. See [upgrades](replication.md#upgrades).
3. Save the old binary, configuration and [offline backups](persistence.md#backups). Keep each node's data and Raft state together. Protect the backups like the live database. Do not test on the originals or connect the rehearsal cluster to production peers.
4. Start the candidate with the original identities and paths. Check startup logs, authentication, `INFO replication`, `RAFT MEMBERS` in a cluster, and representative reads. If `SYSTEM` fails validation, stop and restore from a trusted copy. Removing the file can remove access controls.
5. If checks fail, keep traffic stopped and preserve the failed directories for diagnosis. Restore the old binary, configuration and complete matched backups for every node before restarting. **Do not downgrade in place.** Reverting to a backup loses later writes; if traffic has resumed, first plan how to recover or reconcile them.
6. Resume writes only after the checks pass. Watch rejected connections, [replication lag and leadership](monitoring.md#raft-lag-and-leadership), disk space, fsync time and failed writes. Keep backups until a restore has been verified.
