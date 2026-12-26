# CasketDB documentation

Start with the [project README](../README.md) for a quick start.

## Using CasketDB

- [Commands and differences from Redis](commands.md) — what is supported and where behavior differs
- [Configuration](configuration.md) — flags, environment, INFO fields
- [Persistence and recovery](persistence.md) — fsync policies, crash recovery, merge, backups
- [Replication](replication.md) — running a Raft cluster, guarantees, failover
- [Monitoring](monitoring.md) — Prometheus metrics, useful queries, logs
- [Release criteria and upgrade checklist](release.md) — testing, safe rollout and rollback
- [Limitations and roadmap](limitations.md) — what CasketDB does not do yet
- [Threat model](threat-model.md) — what CasketDB protects, from whom, and what is left to the deployment

## Inside CasketDB

- [Architecture](architecture.md) — packages, transactions, logs, reads, expiry, merge, replication internals, on-disk format
- [Architecture decisions](adr/README.md) — why the engine, the protocol, the locking, the logs and the replication are the way they are
- [Benchmarks](benchmarks.md) — measured numbers and how to compare builds

## Project

- [Contributing](../CONTRIBUTING.md)
- [Code of conduct](../CODE_OF_CONDUCT.md)
- [Security policy](../SECURITY.md)
- [Changelog](../CHANGELOG.md)
