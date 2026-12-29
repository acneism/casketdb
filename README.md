<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/logo-dark.svg">
    <img alt="CasketDB" src="docs/images/logo.svg" width="420">
  </picture>
</h1>

<p align="center">
  <a href="https://github.com/acneism/casketdb/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/acneism/casketdb/actions/workflows/ci.yml/badge.svg"></a>
</p>

CasketDB is a Redis-compatible key-value store written in Go. It keeps values on disk in a Bitcask log, runs commands on all cores, and can replicate through Raft to tolerate a node failure.

Any Redis client — `redis-cli`, `redis-benchmark`, go-redis, redis-py — works with CasketDB unchanged, within the [supported commands](docs/commands.md).

> **Status: 1.0.0-rc.1, not a stable release.** CasketDB has no production track record yet. Check the [release criteria](docs/release.md) and [limitations](docs/limitations.md) before relying on it. Upgrading a cluster from v0.15 requires a [coordinated stop](docs/replication.md#upgrades).
>
> The project was called BitKV until 2026-09-28.

## Contents

- [Why CasketDB](#why-casketdb)
- [Quick start](#quick-start)
- [Running a cluster](#running-a-cluster)
- [When to use it](#when-to-use-it)
- [Documentation](#documentation)
- [Performance](#performance)
- [Contributing](#contributing)
- [License](#license)

## Why CasketDB

- **Data larger than RAM.** Values live on disk. Allow memory for the key index (about 80–100 bytes plus the key length per key), collection indexes and active files. Hint files speed up restart after a merge.
- **All cores.** 1024 lock shards instead of a single command thread, and four parallel logs with group commit.
- **Quorum replication.** In a three- or five-voter cluster, writes wait for a majority. By default each node fsyncs the Raft log. Do not disable this if acknowledged writes must survive power loss.
- **Familiar durability.** `appendfsync always | everysec | no` with Redis semantics. An acknowledged write survives `kill -9` in every mode and a power loss according to the fsync policy.
- **Lua scripts and functions.** EVAL, EVALSHA and FCALL run atomically on the same Lua 5.1 as Redis 7.2, through [github.com/acneism/lua](https://github.com/acneism/lua), and replicate as their effects.
- **Small and dependency-light.** One binary. The external dependencies of the server are the Raft library [github.com/acneism/raft](https://github.com/acneism/raft), the Lua interpreter [github.com/acneism/lua](https://github.com/acneism/lua) and its trigonometry [github.com/acneism/lua-libm](https://github.com/acneism/lua-libm); the tests also use [Porcupine](https://github.com/anishathalye/porcupine).

## Quick start

For testing, download a [nightly pre-release](https://github.com/acneism/casketdb/releases) for Windows, Linux or macOS (`amd64` or `arm64`). [Verify the checksum](docs/release.md#nightly-builds), unpack the archive and run `./casketdb -dir data` (`.\casketdb.exe -dir data` in PowerShell) in the extracted directory. Use a disposable data directory, not production data.

Or build from source (Go 1.27.5 or newer):

```bash
git clone https://github.com/acneism/casketdb
cd casketdb
go build -o casketdb ./cmd/casketdb
./casketdb -dir data
```

Connect with any Redis client:

```bash
redis-cli SET greeting hello
redis-cli GET greeting
```

The server listens on `127.0.0.1:6379` by default; change it with `-addr`. On a non-loopback address, set a password with `-requirepass` or the `CASKETDB_REQUIREPASS` environment variable; without one, [protected mode](docs/configuration.md#protected-mode) refuses clients from other hosts. All flags are listed in [configuration](docs/configuration.md).

Or run it in Docker:

```bash
docker build -t casketdb .
docker run -d --name casketdb -p 6379:6379 -v casketdb-data:/data -e CASKETDB_REQUIREPASS=secret casketdb
redis-cli -a secret SET greeting hello
```

The image holds only the static binary on a distroless base and runs as the non-root user 65532. Inside the container the server listens on `0.0.0.0:6379` and keeps its data in the volume at `/data`. Clients reach it through the published port from another address, so set a password; without one, protected mode refuses them. A host directory mounted at `/data` instead of a volume must be writable by user 65532. Flags go after the image name and win over the environment: `docker run ... casketdb -appendfsync always`.

## Running a cluster

Start three nodes with the same `-raft-peers`, the same password and empty directories. The cluster forms by itself:

```bash
CASKETDB_REQUIREPASS=secret casketdb -addr 10.0.0.1:6379 -dir data -raft-id n1 -raft-peers n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000
CASKETDB_REQUIREPASS=secret casketdb -addr 10.0.0.2:6379 -dir data -raft-id n2 -raft-peers n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000
CASKETDB_REQUIREPASS=secret casketdb -addr 10.0.0.3:6379 -dir data -raft-id n3 -raft-peers n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000
```

Only the leader accepts writes; followers answer `-READONLY`. `INFO replication` shows the leader's id and address. Every node serves reads: by default they may lag behind the leader, and with `-raft-reads linearizable` they reflect every acknowledged write. Nodes can be added and removed at runtime with `RAFT` commands, and talk to each other over mutual TLS with `-raft-tls-*`. Details are in [replication](docs/replication.md).

## When to use it

CasketDB fits when:

- the data is larger than RAM, but the keys fit;
- losing an acknowledged write after a failover is unacceptable — idempotency keys, balances, counters, sessions, rate limits;
- you want one multi-core node without setting up Redis Cluster.

## Documentation

User guides:

- [Commands and differences from Redis](docs/commands.md)
- [Configuration](docs/configuration.md)
- [Persistence and recovery](docs/persistence.md)
- [Replication](docs/replication.md)
- [Monitoring](docs/monitoring.md)
- [Threat model](docs/threat-model.md)
- [Limitations and roadmap](docs/limitations.md)
- [Release criteria and upgrade checklist](docs/release.md)

Design and development:

- [Architecture and on-disk format](docs/architecture.md)
- [Benchmarks](docs/benchmarks.md)
- [Contributing](CONTRIBUTING.md)
- [Changelog](CHANGELOG.md)

## Performance

Against [Redis 8.12.2 with three I/O threads](docs/benchmarks.md#paired-redis-8122-check), standalone CasketDB reached 1.00× GET and 1.08× SET throughput in eight local pairs (50 connections, pipeline depth 16, `everysec`). Neither result established a 10% lead. At saturation, CasketDB had higher p99 in every pair. At [100,000 commands/s](docs/benchmarks.md#matched-load), the p99 differences were inconclusive.

In the [separate December 29 comparison](docs/benchmarks.md#paired-redis-7216-check) with Redis 7.2.16 (AOF `everysec`), standalone CasketDB had higher throughput at 50 connections but lower throughput at four. At pipeline depth 16, p99 latency was higher for both commands at both client counts. These WSL2 results are workload-specific.

In the [December 27 write benchmarks](docs/benchmarks.md#pipelined-writes-on-the-release-candidate), all eight tested commands exceeded half the throughput of Redis 7.2.16 with AOF `everysec` in three local rounds. At pipeline depth 16 the median ratios ranged from 0.60× for `MSET` to 0.93× for `ZADD`. Compared with `43dcfb7`, `ZADD` throughput increased 1.96× and the reported p99 latency of `MSET` fell from 208 to 63 ms. The random set and sorted-set pop workloads include empty replies; [separate batch tests](docs/benchmarks.md#batches-without-empty-pops) measure successful pops only.

In a [separate follow-up](docs/benchmarks.md#list-position-index), `LPUSH` fell to a median of 0.485× Redis. With the new list index it reached 0.836× and 0.746× in two completed rounds. These are local measurements, not a throughput guarantee.

The following **earlier** measurements are for commit `bbe90eb`, not `1.0.0-rc.1`. Tests ran on a 4-core laptop (AMD Ryzen 5 3500U, WSL2). The Redis comparison used `redis-benchmark` and Redis 7.2 with AOF `everysec`.

- Pipelined SET and GET from one client ran at 1.2 and 1.1 times Redis's rate. From four clients they ran at 1.3 and 1.5 times.
- Commands on one hot list, set, hash or sorted set ran at 0.25–0.5 of Redis's rate.
- A three-node cluster wrote 1.6–3.1 times as fast as etcd 3.7 on the same machine and read 3.7–5.6 times as fast.

See [benchmarks](docs/benchmarks.md) for the method and all numbers.

## Contributing

Bug reports and pull requests are welcome. Start with [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues privately as described in [SECURITY.md](SECURITY.md).

## License

Apache License 2.0, see [LICENSE](LICENSE). Parts follow algorithms of Redis under its BSD license. The trigonometric functions of Lua scripts come from [github.com/acneism/lua-libm](https://github.com/acneism/lua-libm) under the LGPL 2.1 or later. See [NOTICE](NOTICE).
