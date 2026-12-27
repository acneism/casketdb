# Release criteria and upgrade checklist

`1.0.0-rc.1` is a candidate, not a production certification. A successful build on one OS does not exercise another OS's file locks, memory mapping or crash recovery. Record the commit, toolchain, test results and backup rehearsal for the **same revision** before promoting it.

## Nightly builds

[GitHub Releases](https://github.com/acneism/casketdb/releases) lists unsigned test builds as `nightly-<short-sha>`, using the first 12 characters of the commit SHA. They are pre-releases, never `Latest`. Each includes `SHA256SUMS` and six archives: `.zip` for Windows and `.tar.gz` for Linux and macOS, each for `amd64` (Intel/AMD x86-64) and `arm64` (including Apple silicon). Each archive contains the server, `BUILD.txt` with the full commit and target, and license and notice files. `INFO`, startup logs and metrics distinguish these builds with `+nightly.<short commit>`.

Download the archive for your machine and `SHA256SUMS` from the **same release**. Before extracting, compare the SHA-256 digest with the entry for that exact filename. Use `sha256sum <archive>` on Linux, `shasum -a 256 <archive>` on macOS or `Get-FileHash -Algorithm SHA256 <archive>` in PowerShell. Do not run a file if the digests differ.

[Nightly](https://github.com/acneism/casketdb/actions/workflows/nightly.yml) is scheduled at 02:00 UTC. Once the vulnerability, fault and fuzz checks pass, the archives are available as a workflow artifact for seven days. Publication also requires the current `main` tip and successful push CI for that exact commit. A repeat run leaves existing tags and releases untouched. If CI was still pending, rerun the failed `publish` job once CI passes.

To test without publishing, choose **Run workflow** and leave **Publish a new nightly pre-release from main** unchecked. To publish manually, choose `main` and check the box. Other branches cannot publish through this workflow.

## Local verification — 2026-12-27

These checks used the working tree based on `dc95a20` with the [pipelined write changes](benchmarks.md#pipelined-writes-on-the-release-candidate), not a published build.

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
- [ ] Run [nightly](../.github/workflows/nightly.yml) on this revision: ten minutes each of faults with linearizable reads, faults with lease reads and membership changes, plus all five fuzz targets. Inspect any unknown histories or failing seeds. Keep regression tests for every fix.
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
6. Resume writes only after the checks pass. Watch rejected connections, replication lag, disk space, fsync time and failed writes. Keep backups until a restore has been verified.
