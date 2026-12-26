# Release criteria and upgrade checklist

`1.0.0-rc.1` is a candidate, not a production certification. A successful build on one OS does not exercise another OS's file locks, memory mapping or crash recovery. Record the commit, toolchain, test results and backup rehearsal for the **same revision** before promoting it.

## Local verification — 2026-12-26

These results are for the `1.0.0-rc.1` working tree based on `ff22c4e`, not a tagged build or a CI run.

- Windows amd64, Go 1.27.5: all packages passed `go test -count=1 -p 1 -timeout 20m -cover ./...` with `CASKETDB_TEST_ELECTION_TICKS=2000`. Coverage was 84.6% for Bitcask, 87.8% for replica and 87.8% for server. The Redis differential test was skipped.
- Formatting, module checks, vet, build, golangci-lint and govulncheck passed. Linux amd64 and macOS arm64 builds cross-compiled but were not run.
- All five fuzz targets passed at CI durations (30–60 seconds). Porcupine accepted all three one-minute fault runs: linearizable reads, lease reads and membership changes. The histories contained 654,954 completed operations and 151 with unknown outcomes.
- Standalone and three-node upgrades from `v0.15.0` preserved values, hash fields, TTLs and ACLs. Rollback used the old binary and separate pre-upgrade backups.
- On the upgraded cluster, 64 clients issued 139,264 `INCR` calls on one key. Every value from 1 to 139,264 was returned exactly once. After log compaction, a new learner caught up from the snapshot at index `139273`. It retained the counter, 250 hash fields, TTLs, ACLs and a stored function. It was promoted and took leadership. After removal of the old leader, `SAVE` and a full restart, all three voters agreed.
- A Windows process serving TLS 1.3 passed `SAVE`, forced termination and restart without `CASKETDB_REQUIREPASS`. Authentication was still required, the read-only user could not write, and `FCALL`, `PTTL`, `INFO` and metrics returned the expected results. This did not test the container image.

Still required: native Linux and macOS tests, Linux race detection and coverage, disposable Redis 7.2, container restart checks and full nightly runs. The rehearsal used generated data. Repeat it on isolated copies of the target workload before deployment.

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
