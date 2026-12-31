# Benchmarks

Azure results: [first GET/SET A/A pilot](#azure-getset-aa-pilot) · [P10 A/A and candidate comparison](#azure-p10-protocol) · [P11 SET controls and log count](#azure-p11-set-controls-and-log-count) · [P12 CPU replay](#p12-server-cpu-per-set) · [P12 one versus four logs](#azure-p12-one-versus-four-logs) · [P13 rotation timing audit](#p13-rotation-timing-audit) · [P13 rotation diagnostics](#azure-p13-rotation-diagnostics) · [P14 rotation preflush](#azure-p14-rotation-preflush) · [P16 preflush confirmation](#azure-p16-preflush-confirmation). None measured Redis. The local measurements used one AMD Ryzen 5 3500U laptop (4 cores, 8 threads) running Windows 10 and Linux under WSL2. The write measurements, the earlier Redis and etcd comparison and the [GitHub Actions control](#pipeline-benchmark-control) are separate experiments.

## Azure GET/SET A/A pilot

**Saturation throughput was repeatable within this session; tail latency was less stable.** On 2026-12-29, 15:53:54–16:03:01 UTC, A and B were fresh processes of the **same** standalone `c0e835c` binary. This measures run-to-run variation, not a speedup. There was no Redis process or second build. Do not pool these samples with the WSL2 or CI runs.

- Azure Sweden Central, burstable `Standard_B4s_v2`, 16 GiB, Intel Xeon Platinum 8370C, Ubuntu 24.04, kernel `7.0.0-1017-azure`. Four vCPUs: SMT siblings 0–1 for the server, 2–3 for the client, `GOMAXPROCS=2` each. The client shares its two logical CPUs with its fixed-rate scheduler. Go 1.27.5 linux/amd64, `CGO_ENABLED=0`, `-trimpath -buildvcs=false -pgo=off`.
- Data on the ext4 OS disk, 30 GiB Standard SSD LRS, `ReadWrite` host caching, 500 IOPS and 100 MB/s provisioned. Across all 11 overlapping one-minute Azure Monitor buckets, remaining CPU credits ranged from 119.98 to 123.00. Peak minute averages: CPU 49.53%, disk IOPS 5% and bandwidth 18% of the respective limits. Guest iowait was 0.65%, steal 0%, with no increase in reported cgroup throttling. Minute averages cannot rule out short stalls.
- Follow the [paired TCP protocol](#paired-redis-8122-check) with the above CPU split: 50 connections, depth 16, one million 10-byte keys, three-byte values, `everysec`, four logs, automatic merge off. Each trial starts empty, prefills, waits 1.2 s, then runs GET hits followed by SET overwrites, each with 10% warm-up. Time 1,600,000 replies per operation at saturation or 800,000 at [100,000 commands/s](#matched-load). Check all replies, command counts and cardinality; after a clean restart read back all keys against the write trace.
- Eight blocks, each with a saturation pair and a fixed-rate pair. Saturation order was AB in odd blocks, BA in even ones; fixed-rate order was the opposite. Saturation came first in blocks 1, 2, 5 and 6. All **76.8 million timed replies** and **32 million restart reads** passed; no blocks were removed. This is not a power-loss test.

Medians of 16 trials per row. Saturation latency starts at pipeline send; fixed-rate latency starts at scheduled release, including client lag and backlog. Fixed-rate throughput includes drain time and is not a capacity estimate.

| Mode | Command | Completed/s | p50 ms | p95 ms | p99 ms | p99.9 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Saturation | GET | 942,115 | 0.783 | 1.644 | 2.239 | 5.065 |
| Saturation | SET | 581,869 | 1.127 | 3.096 | 5.200 | 10.242 |
| Fixed rate | GET | 100,001 | 0.133 | 0.421 | 1.672 | 3.107 |
| Fixed rate | SET | 100,001 | 0.147 | 0.979 | 2.188 | 3.979 |

Paired B/A ratios: geometric means with approximate two-sided 95% Student t intervals, `exp(mean(log(B/A)) ± 2.36462 × sd(log(B/A)) / √8)`. The unit of replication is one block, not one reply. Fixed-rate throughput ratios and bounds round to 1.0000.

| Mode | Command | Throughput B/A [95%] | p95 B/A [95%] | p99 B/A [95%] |
| --- | --- | ---: | ---: | ---: |
| Saturation | GET | 0.9972 [0.9824, 1.0123] | 1.0123 [0.9861, 1.0392] | 1.0290 [0.9547, 1.1090] |
| Saturation | SET | 1.0061 [0.9991, 1.0131] | 0.9932 [0.9801, 1.0064] | 0.9639 [0.9214, 1.0084] |
| Fixed rate | GET | 1.0000 [1.0000, 1.0000] | 1.0282 [0.5699, 1.8551] | 0.9384 [0.7988, 1.1025] |
| Fixed rate | SET | 1.0000 [1.0000, 1.0000] | 1.0020 [0.8506, 1.1803] | 1.0516 [0.9747, 1.1345] |

Saturation throughput B/A ranged from 0.9731 to 1.0261 for GET and 0.9949 to 1.0188 for SET (sample log SD 0.0179 and 0.0083). At fixed rate, no pipeline started a full 8 ms period late, but median per-run p99 dispatch lag was 1.292 ms for GET and 1.549 ms for SET. GET p95 B/A ranged from 0.3672 to 2.8531. Do not attribute this variation to the server alone or subtract client percentiles from end-to-end percentiles.

Use this 2+2 configuration for exploratory throughput checks, not to certify the 10% claim or size a release comparison. Repeat A/A with [four logical CPUs per side](#methodology-notes), preferably non-burstable, and check client lag before choosing the A/B sample size. The WSL2 CasketDB/Redis pairs are not a laptop A/A control.

[All 64 trial summaries (CSV)](azure-aa-2026-12-29.csv) are in execution order. `sat` and `load` denote saturation and fixed rate. Use `count / seconds` for timed throughput, not the whole-second UTC windows. Latencies and `lag99_us` are in microseconds; `late_batches` counts starts at least 8 ms late. `writes` and `fsyncs` include warm-up. Restart reads are counted once, on the SET row.

## Pipelined writes on the release candidate

Measured on 2026-12-27 under WSL2, Linux amd64. **Before** is `43dcfb7`. **After** is the working tree based on that commit with the [paged order index](adr/0015-paged-order-index.md), transaction and pipeline changes. Both used Go 1.27.5, `CGO_ENABLED=0`, four logs and `appendfsync everysec`. Redis 7.2.16 used jemalloc, AOF with `appendfsync everysec` and no RDB saves.

Commands per second, median of three alternating rounds. Each ratio is the median of the three **within-round ratios**, not a quotient of the displayed throughput columns. The last column gives the minimum and maximum observed against Redis.

| Command | Before | After | Redis AOF | After / before | After / Redis | Range vs Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| LPUSH | 134,245 | 181,010 | 255,732 | 1.306 | 0.708 | 0.647–0.746 |
| LPOP | 164,159 | 203,612 | 264,532 | 1.187 | 0.770 | 0.680–0.774 |
| SADD | 192,369 | 217,064 | 271,302 | 1.130 | 0.800 | 0.732–0.912 |
| SPOP | 132,038 | 218,602 | 251,989 | 1.737 | 0.827 | 0.820–0.925 |
| HSET (control) | 117,637 | 149,017 | 199,487 | 1.288 | 0.751 | 0.734–0.782 |
| ZADD | 42,382 | 83,103 | 89,557 | 1.961 | 0.927 | 0.865–1.045 |
| ZPOPMIN | 175,171 | 180,804 | 287,050 | 1.093 | 0.662 | 0.555–0.696 |
| MSET of 10 keys | 27,776 | 29,466 | 48,780 | 1.060 | 0.604 | 0.563–0.650 |

All eight exceeded half of Redis AOF throughput in each of these rounds. This is not a guarantee for other workloads. `ZPOPMIN` was 3.6% slower than the baseline in one round. `MSET` remains the lowest median ratio: it still waits for both cross-log commit phases. Its median reported p99 fell from 207.743 ms to 63.007 ms (Redis: 40.191 ms). For `ZADD` the corresponding figures were 42.335, 29.599 and 22.703 ms; for `SPOP`, 20.815, 8.159 and 10.503 ms.

### Reproducing the pipelined writes

Each round started each server with a new empty directory. The server order was before / Redis / after, after / before / Redis, then Redis / after / before. For each server, run the following once per command in table order, without clearing the database between commands:

```bash
redis-benchmark -h 127.0.0.1 -p 6379 -n 2000000 -r 1000000 -c 50 -P 16 -d 3 -t lpush --csv
```

Throughput is two million divided by elapsed monotonic seconds for the whole client invocation. Latency is from `redis-benchmark`. The client and server share the CPU. Random members repeat, so the `SADD` and `ZADD` runs create fewer than two million members. Their corresponding pop runs **include empty replies**. Do not interpret them as two million successful removals.

### Batches without empty pops

On Windows amd64, run `go test -run '^$' -bench '^BenchmarkWriteBatch16$' -benchmem -benchtime=4096x ./internal/server`. This measures a 16-command batch, including the log write and RESP2 encoding, without TCP, parsing or fsync. Members are unique and every pop returns data. Each cell is the before → after median of five interleaved runs using the same harness on both builds. Timing varied: the raw median for three commands rose even though all seven allocated less.

| Command | µs/batch | Bytes/batch | Allocations/batch |
| --- | ---: | ---: | ---: |
| MSET | 357.8 → 317.2 | 91,941 → 59,273 | 395 → 224 |
| LPUSH | 54.8 → 56.9 | 14,282 → 8,173 | 61 → 53 |
| LPOP | 49.7 → 56.5 | 11,621 → 5,214 | 94 → 70 |
| SADD | 53.3 → 58.4 | 13,068 → 7,764 | 45 → 37 |
| SPOP | 93.3 → 70.1 | 11,239 → 6,034 | 81 → 73 |
| ZADD | 108.8 → 80.7 | 16,206 → 9,643 | 78 → 71 |
| ZPOPMIN | 67.3 → 65.0 | 11,544 → 4,994 | 145 → 41 |

With the same five-run method, `BenchmarkOrderedUpdate` (100,003 updates) fell from 108 to 8 B/op with or without a change of rank. The median paired speedup was 1.54× without a move and 2.39× with a move. `BenchmarkReadPipeline16/mset` (25,000 batches) used 63.3 → 24.7 µs per pipeline. `BenchmarkFollowerApply/keys=64` (4,096 iterations) used 80,097 → 30,402 B/op and 204 → 132 allocations/op. These are isolated measurements, not TCP or replicated cluster throughput.

### MSET working sets

One `BenchmarkWriteBatch16` iteration runs **16 parsed MSET commands**, each with ten key/value pairs and the value `abc`. All 160 keys in a batch are distinct. The timer includes the log write, RESP2 encoding and reply checks, not TCP, parsing or a per-command fsync. The test server uses `SyncNo` with automatic merge off. These are **different workloads on one build**, not a speedup or a comparison with Redis.

| ID | Sub-benchmark | Initial keys | Timed key sequence | µs/batch | B/batch | Allocs/batch |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| A | `mset` | 0 | Original sequential sweep, wrapping at 1,000,000 | 158.5 ± 8% | 48,847 | 221 |
| B | `mset-hot160` | 0 | Repeat keys 0–159 | 76.47 ± 3% | 36,772 | 212 |
| C | `mset-fixed-hot160` | 1,000,000 | Repeat the first 160 keys of a permutation | 89.61 ± 6% | 37,605 | 221 |
| D | `mset-fixed-random` | 1,000,000 | Walk the entire permutation, then repeat | 159.6 ± 6% | 38,610 | 222 |

C and D start with the same sequential fill and use `math/rand/v2` with `NewPCG(1, 2)`. Each pass of D takes 6,250 batches without replacement. The benchmark checks the key count before and after timing. It prepares up to 256 batches at a time outside the timer. Whole-process profiles still include preparation and seeding; `alloc_space` is cumulative allocation, not live heap or RSS.

The timing gap between C and D persists without growth in key count. It does not isolate cache misses, shard distribution or GC. A and B also differ in key length and how many keys they insert. Compare the **same row** at the same iteration count across builds.

Measured 2026-12-28 on the working tree based on [9babb29](https://github.com/acneism/casketdb/commit/9babb2942a2fa72cd303b98f27d3a6900a7fb240), with only test and documentation changes. Linux amd64 under WSL2, Ryzen 5 3500U, Go 1.27.5, `-cpu=4`. The table shows `benchstat` medians and 95% confidence intervals for time. All eight samples per row agreed on bytes and allocation counts. To run each workload once:

```bash
go test -run '^$' -bench '^BenchmarkWriteBatch16$/^mset' -benchtime=15000x -benchmem -cpu=4 -count=1 ./internal/server
```

For the table, build once with `go test -c -o server.test ./internal/server`. Run one sub-benchmark per process in the order `ABDC`, `BCAD`, `CDBA`, `DACB`, then repeat those four rounds. For example, A uses `./server.test -test.run '^$' -test.bench '^BenchmarkWriteBatch16$/^mset$' -test.benchtime=15000x -test.benchmem -test.cpu=4 -test.count=1`. Keep all 32 samples and use the [pinned benchstat](#pipeline-benchmark-control).

For a separate profile of D, change the filter to `^BenchmarkWriteBatch16$/^mset-fixed-random$` and add `-test.memprofile=fixed.mem -test.cpuprofile=fixed.cpu`. Use `go tool pprof -alloc_space -lines -traces server.test fixed.mem` and `go tool pprof -lines -traces server.test fixed.cpu`. Separate stacks at the prefill call `run(batch[:])` from those at the timed call `run(batches[i][:])` in [the harness](../internal/server/hotpath_test.go).

In one such profile, all allocation samples attributed to `shard.set` came from prefill. Its update stacks still accounted for 1.08 of its 2.37 cumulative CPU seconds. `changes.reserve` accounted for about 237 MB of sampled allocation space on the update stacks alone. These are sampling estimates, not proof of zero allocations elsewhere or a prediction of time saved by reuse.

### Staging string keys

```bash
go test -run '^$' -bench '^BenchmarkStage$' -benchtime=10000x -benchmem -cpu=4 -count=8 ./internal/bitcask
```

One operation stages 1, 8, 15, 16, 17, 32, 64, 160 or 512 writes into a fresh `Tx`. `unique` uses distinct keys, `repeat1` reuses one key and `repeat16` cycles over 16 keys when there are more than 16 writes. An untimed probe gets the real `keyHint` from shard selection and counts list capacity increases after the initial allocation. Only staging is timed, without file I/O, networking or locks. `unique/op` counts distinct changes, `list-cap/op` counts final slots and `indexed/op` is 1 if the index exists. `list-grows/op` does **not** count internal Go map growth.

On the same build, none of the 23 cases grew the list after its initial allocation. Sixteen unique writes used 1,024 B and one allocation. Seventeen writes cycling over 16 keys used 2,008 B and five allocations: the hint was 17, so `reserve` created an index even though only 16 keys changed. At 160 writes, `unique` reserved 160 slots (16,088 B), `repeat16` reserved 32 (3,928 B) and `repeat1` reserved two (112 B). These are bytes per staging operation, not per command.

**Rejected experiment.** The external CDB-P02 audit on `9babb29` (Go 1.27.5, Linux amd64, Xeon Platinum 8573C, `-cpu=4`) tested a bounded `sync.Pool` for string-key changes. In ten interleaved pairs the original `mset` workload dropped from 48,848 to 32,789 B/batch, but time did not improve significantly (149,498 → 156,555 ns/batch, p=0.393). Pipelined GET rose from 864 to 880 B/command and `Tx` grew from 224 to 232 bytes. The audit did not establish the allocator mechanism. The RC does not include the pool.

### Atomic two-key writes

`BenchmarkCrossLogPairParallel` keeps its historical name and workload. It measures **mixed routes**, including key formatting and initial database growth. With four logs, one complete cycle of 100,000 pairs at [671f32d](https://github.com/acneism/casketdb/commit/671f32d9e5ea9f5cf3c78c553278ae44ad73607e) sent 75,354 pairs to two logs and 24,646 to one log (24,553 on different shards, 93 on the same shard). A partial cycle can have different proportions. Recount with `go test -run '^TestHistoricalPairRoutes$' -v ./internal/bitcask`. Do not use this row alone to estimate the cost of two-phase commit.

[BenchmarkAtomicPairs](../internal/bitcask/atomic_pair_test.go) instead times one atomic `DB.Update` with two 100-byte `Put` values. Both routes use the same 4,096 prefilled 10-byte keys, two per prefix per shard. The 2,048 pairs always span two distinct shards. From shard `s`, the second key is on `(s+4) % 1024` for one log or `(s+1) % 1024` for two. The harness checks actual routes and prepares scopes before timing. Only the parallel cases use a shared atomic counter.

```bash
go test -run '^$' -bench '^BenchmarkAtomicPairs$' -benchmem -benchtime=150ms -cpu=4 ./internal/bitcask
```

Measured 2026-12-28 on the working tree based on `671f32d`, with no changes to the engine. Go 1.27.5, Linux amd64 under WSL2, Ryzen 5 3500U, virtual ext4, four logs, automatic merge off. Each cell shows medians for **same-log → cross-log**, not a change between builds. Parallel time is elapsed time divided by completed transactions across four workers, not individual request latency.

| Sync | Workers | µs/transaction | Heap B/op | Allocs/op | Fsyncs/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| `no` | 1 | 8.10 → 15.46 | 1,197.5 → 1,708 | 10 → 19 | 0 → 0 |
| `no` | 4 | 8.86 → 20.38 | 1,198 → 1,705.5 | 10 → 19 | 0 → 0 |
| `always` | 1 | 3,169 → 8,454 | 1,191.5 → 1,336 | 10 → 19 | 1 → 4 |
| `always` | 4 | 1,705 → 4,946 | 1,187.5 → 1,361.5 | 10 → 19 | 1 → 3.939 |

For the table, build once with `go test -c -o pairs.test ./internal/bitcask`. Run `./pairs.test -test.run '^$' -test.bench '^BenchmarkAtomicPairs$/^(no|always)$/^(serial|parallel)$/^same-log$' -test.benchtime=150ms -test.benchmem -test.cpu=4` and its `cross-log` counterpart in separate processes. Alternate A/B and B/A for ten pairs. Keep the raw results and remove only the final route component in copies for [benchstat](#pipeline-benchmark-control). All four time differences had p < 0.001. Fsyncs are the change in the engine counter per completed transaction; concurrent writers can share a sync. Short `always` runs may not visit every pair. Neither mode measures TCP, Redis or power-loss recovery.

### List position index

On 2026-12-28, two Linux amd64 working trees based on `43dcfb7` with Go 1.27.5 and Raft v0.3.12 differed in how they indexed list positions. These measurements preceded the EXEC and batch ACL changes. Alternate the order of the two builds for five pairs, running this once per build per pair:

```bash
go test -run '^$' -bench '^BenchmarkWriteBatch16$/^lpush$' -benchmem -benchtime=125000x -cpu=8 -count=1 ./internal/server
```

Each timed operation is **16** parsed `LPUSH hot abc` commands, including log writes and RESP2 encoding, without TCP or a per-batch fsync. Each run grows a fresh list to two million elements. The columns are medians over five runs.

| Position index | ns/batch | Bytes/batch | Allocations/batch |
| --- | ---: | ---: | ---: |
| Member map | 31,860 | 8,228 | 53 |
| [16-slot pages](adr/0016-list-position-index.md) | 17,994 | 5,373 | 54 |

The median paired speedup was **1.77×** (range 1.69–1.96×). The page index allocated fewer bytes, not fewer objects.

Separate TCP runs used the [pipelined write workload](#reproducing-the-pipelined-writes) with Redis 7.2.16 AOF and `everysec` on both servers. Before pages, LPUSH was the only command below half of Redis by median ratio (0.485 across three rounds). With pages, the two complete rounds gave 324,715 vs 388,502 and 314,318 vs 421,591 LPUSH commands/s (0.836 and 0.746). All eight commands exceeded 0.5 in those two rounds. The third round was interrupted and is excluded. These TCP series were not paired with each other and do not establish a speedup on the final release revision.

### LINSERT on large lists

[BenchmarkLInsert](../internal/server/linsert_bench_test.go) times one `DB.Update` and the command handler on a table-encoded list. The old handler replaced the entire list after a match. The new handler finds the first matching pivot, reads the shorter side before writing and shifts only that side within the existing generation. The end cases need no shift. A tail match still requires a scan from the head.

```bash
go test -run '^$' -bench '^BenchmarkLInsert$' -benchtime=64x -benchmem -cpu=4 -count=1 ./internal/server
```

The initial elements are `p-000000`, `p-000001`, …; inserted values are `i-000000`, `i-000001`, …. Head and tail target the current unique edge, middle inserts before the original midpoint pivot, and missing never matches. Use the **same iteration count**: each successful sample grows the list by 64 elements. The timer includes reply checks but not seeding, command preparation or the final full-list comparison. `SyncNo`, automatic merge off, no TCP, RESP parsing or per-command fsync. `log-B/op` is the change in `DB.Stats().TotalBytes` divided by iterations, not physical device writes. Heap bytes are allocations, not live memory.

Medians on 2026-12-28, Go 1.27.5, Linux amd64 under WSL2, Ryzen 5 3500U, virtual ext4, `-cpu=4`. Both builds used the same harness and differed only in `internal/server/lists.go`: [671f32d](https://github.com/acneism/casketdb/commit/671f32d9e5ea9f5cf3c78c553278ae44ad73607e) → shorter-side insertion. Times are means per run summarized across ten runs per build, not client latency percentiles.

| Initial length | Pivot | µs/op | Log B/op | Heap B/op | Allocs/op |
| ---: | --- | ---: | ---: | ---: | ---: |
| 256 | Head | 469.25 → 6.80 | 14,462 → 87 | 182,644 → 954 | 642 → 19 |
| 256 | Middle | 447.20 → 230.01 | 14,462 → 6,487 | 182,643 → 51,612 | 642 → 439 |
| 256 | Tail | 481.57 → 84.20 | 14,462 → 87 | 182,642 → 3,246 | 642 → 305 |
| 256 | Missing | 77.78 → 70.18 | 0 → 0 | 8,936 → 2,408 | 262 → 261 |
| 4,096 | Head | 6,206.20 → 8.47 | 206,462 → 87 | 3,390,831 → 954 | 8,614 → 19 |
| 4,096 | Middle | 6,109.55 → 3,234.99 | 206,462 → 102,487 | 3,390,831 → 1,144,227 | 8,614 → 6,215 |
| 4,096 | Tail | 6,198.78 → 968.36 | 206,462 → 87 | 3,390,831 → 34,134 | 8,614 → 4,145 |
| 4,096 | Missing | 1,156.95 → 912.48 | 0 → 0 | 131,600 → 33,296 | 4,102 → 4,101 |

Build each test binary once with `go test -c -o server.test ./internal/server`. Run `./server.test -test.run '^$' -test.bench '^BenchmarkLInsert$' -test.benchtime=64x -test.benchmem -test.cpu=4 -test.count=1` in fresh processes, alternating A/B and B/A for ten pairs. Compare the two result files with [benchstat](#pipeline-benchmark-control). The 256-element miss had no significant timing change (p=0.143); the other timing differences had p < 0.001. The short 4,096-element head case had a wide interval (±29%), but the measured log bytes were consistent across runs. These are not Redis or replicated throughput comparisons.

#### LINSERT over TCP with `appendfsync always`

A separate WSL2 loopback check used the same builds with `GOMAXPROCS=4`, four Python client processes, one connection and one list per client, and no pipelining. Start a fresh server per case with `-appendfsync always -merge-interval 0`. Prefill `list:00` through `list:03` with the values above. Each client warms up with eight LLEN requests, waits at a barrier and sends 128 prebuilt LINSERT requests, waiting for each reply. Check every reply and, after all clients finish, the entire list. Successful cases grow each list by 128, **not** 64 as in the handler benchmark.

Time from sending the request to reading the reply line. Pool the 512 samples per run, take nearest-rank percentiles and report the median of each percentile across six alternating A/B and B/A pairs. Values in milliseconds, **original → shorter side**. The last column counts pairs with lower candidate p99.

| Initial length | Pivot | p50 | p95 | p99 | Lower p99 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 256 | Head | 4.61 → 3.53 | 6.89 → 4.36 | 8.68 → 5.47 | 6/6 |
| 256 | Middle | 4.54 → 4.12 | 6.47 → 5.28 | 8.08 → 6.68 | 5/6 |
| 256 | Tail | 4.51 → 3.56 | 6.69 → 4.46 | 8.88 → 5.90 | 5/6 |
| 256 | Missing | 0.41 → 0.38 | 0.69 → 0.59 | 1.08 → 0.70 | 6/6 |
| 4,096 | Head | 15.72 → 3.51 | 22.46 → 4.66 | 26.31 → 6.05 | 6/6 |
| 4,096 | Middle | 15.37 → 9.31 | 22.21 → 14.47 | 24.97 → 16.89 | 6/6 |
| 4,096 | Tail | 15.95 → 4.69 | 23.39 → 6.78 | 28.01 → 8.78 | 6/6 |
| 4,096 | Missing | 2.39 → 2.26 | 3.69 → 3.47 | 4.52 → 4.05 | 5/6 |

This short closed-loop check includes client scheduling. It does not measure contention on a shared key, sustained externally paced arrivals or a physical SSD in isolation. A missing pivot produces no write even under `always`.

### Earlier write comparison based on dc95a20

Measured separately on 2026-12-27 under WSL2, Linux amd64, Go 1.27.5. **Before** is the `dc95a20` working tree with the nightly build changes but without the write optimizations. **After** includes the first round of write optimizations, before the paged index. Both ran with their defaults (four logs, `appendfsync everysec`). Redis 7.2.16 used jemalloc, AOF with `appendfsync everysec` and no RDB saves.

Thousands of commands per second, rounded to one decimal place. Each throughput column is the median of three runs. The last two columns are medians of the **within-round ratios**, not ratios of the displayed medians.

| Command | Before | After | Redis AOF | After / before | After / Redis AOF |
| --- | ---: | ---: | ---: | ---: | ---: |
| MSET of 10 keys | 24.5 | 30.4 | 63.6 | 1.25 | 0.48 |
| LPUSH | 115.2 | 159.4 | 335.6 | 1.32 | 0.47 |
| LPOP | 125.3 | 171.8 | 352.9 | 1.36 | 0.48 |
| SADD | 108.8 | 214.8 | 344.1 | 1.96 | 0.60 |
| SPOP | 89.2 | 146.1 | 332.4 | 1.68 | 0.46 |
| ZADD | 30.0 | 49.3 | 111.4 | 1.60 | 0.43 |
| ZPOPMIN | 88.7 | 215.0 | 391.7 | 2.30 | 0.55 |
| HSET (control) | 103.9 | 131.3 | 253.0 | 1.26 | 0.52 |

`SADD` and `ZPOPMIN` crossed half of Redis's throughput. `MSET`, `LPUSH`, `LPOP`, `SPOP` and `ZADD` did not. In particular, `MSET` still waits for both cross-log commit phases. Its median reported p99 was 180 ms, down from 227 ms, versus 29 ms for Redis. For `ZPOPMIN` it was 10.9 ms, down from 57.0 ms, versus 4.6 ms for Redis.

The [method and command order](#reproducing-the-pipelined-writes) were the same. Compare builds within each experiment, not across the two experiments.

For a separate check without empty pops, run `go test -run '^$' -bench '^BenchmarkWriteBatch16$' -benchmem -benchtime=4096x ./internal/server`. This measures a whole 16-command batch, including the log write and RESP2 encoding, without TCP, request parsing or fsync. The set and sorted-set inputs have unique members; every pop must return data. On Windows amd64 the median `ZPOPMIN` batch took 44.5 µs instead of 168.3 µs, with 145 allocations instead of 511. `SPOP` took 61.7 µs instead of 141.8 µs, with 81 allocations instead of 273. These are medians of three runs of each build with the same benchmark harness.

## Standalone GET

A standalone GET outside EXEC and scripts now uses [one shard read lock](architecture.md#reads) without building a transaction. This is a comparison of **two local CasketDB builds**, not a comparison with Redis. Both used the working tree based on `671f32d` with the same LINSERT change. Only the GET path differed. The SET handler, lock policy, persistence settings and Raft path did not change.

### Paired TCP measurements

Measured 2026-12-28 on a Ryzen 5 3500U, Linux amd64 under WSL2, ext4 virtual disk, Go 1.27.5, `CGO_ENABLED=0`, `-pgo=off`. Server and client ran in separate processes on logical CPUs 0–3 and 4–7 respectively, `GOMAXPROCS=4` each. Four logs, `appendfsync everysec`, automatic merge disabled. Each process reopened its own copy of the same stopped database, checking file digests before startup and `DBSIZE` before and after the workload. One million 10-byte keys had key-specific 3-byte values.

With 50 loopback connections and pipeline depth 16, each connection replayed a deterministic trace, checking every GET value and SET reply. Latency runs from sending the pipeline to receiving each reply. This is closed-loop latency, not latency under a fixed arrival rate. The order of builds alternated between pairs. Rates and percentiles are medians across runs. Ratios are geometric means of within-pair throughput ratios, with approximate 95% Student t intervals on log ratios. The unit of repetition is a pair of fresh processes, not a reply. The intervals describe one host and one build per variant.

| Workload over 1M keys | Pairs | Commands/s, base → direct GET | Throughput ratio [95% interval] | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET | 10 | 346,119 → 540,146 | 1.528 [1.357, 1.720] | 5.68 → 3.41 | 8.81 → 4.84 |
| SET following GET | 10 | 333,797 → 327,990 | 0.957 [0.845, 1.084] | 5.85 → 6.19 | 8.85 → 9.64 |
| SET in fresh processes | 10 | 290,598 → 304,052 | 1.085 [0.921, 1.277] | 6.89 → 6.44 | 11.13 → 10.49 |
| Alternating GET and SET pipelines, 50/50 | 8 | 225,981 → 295,068 | 1.228 [1.139, 1.324] | 9.81 → 7.44 | 15.69 → 12.49 |

Each first-series process ran 800,000 GETs then 400,000 SETs; isolated SET ran 800,000 commands. Each operation had 80,000 warm-up commands. GET was faster in all ten pairs. The subsequent SET p99 rose in eight pairs (ratio 1.125 [0.952, 1.329]); this did not repeat in isolated SET (0.921 [0.750, 1.131]). Neither series establishes a SET speedup or rules out a regression. The mixed test used 160,000 warm-up and 3.2 million timed commands per process, rewriting each key's original value so readers could check every byte. Its separate GET and SET p99 ratios were 0.799 and 0.813. These are short runs, not a soak test.

Extra six-pair GET controls gave ratios of 1.362 [1.169, 1.586] for 64 hot keys and 1.368 [1.116, 1.677] for 10,000 keys at depth 16. At one million keys the ratio was 1.297 [1.050, 1.601] at depth 64 but only 1.037 [0.912, 1.180] without pipelining. These controls used 25,600 warm-up and 400,000 timed reads (128,000 without pipelining). Do not assume the pipelined gain applies to individual round trips.

Separate server-only memory counters over 800,000 GETs at depth 16 dropped from 653 to 93 allocated bytes/command and from 8 to 3 allocations. These are allocation rates, not live memory. No profiler ran during the paired timings.

### Repeating the working-set control

For a smaller, **single-client** check, copy [get_bench_test.go](../internal/server/get_bench_test.go) to the same package on the baseline and run on each build:

```bash
CASKETDB_BENCH_GET=1 go test -run '^$' -bench '^BenchmarkServerGetWorkingSet$' -benchtime=100000x -benchmem -cpu=4 ./internal/server
```

This opt-in benchmark preloads one million keys once, then samples 64, 10,000 or one million of them at depths 1, 16 and 64. It uses the test server's manual clock and `SyncNo`. Request preparation is outside the timer. One operation is one checked RESP2 reply, including a partial final pipeline. Time and allocations include the in-process TCP client, unlike the separate-process measurements above. `BenchmarkServerPipelinedGet` remains the original 64-key, 100-byte control.

For `keys=1000000/pipeline=16`, ten alternating pairs of 100,000 reads each took 5.477 → 4.383 µs/command (−20.0%). In the same series the original `BenchmarkServerPipelinedGet` took 3.157 → 2.036 µs (−35.5%). Both had p < 0.001 with the [pinned benchstat](#pipeline-benchmark-control). The corresponding pipelined SET control took 2.931 → 2.972 µs, no significant difference (p=0.739).

### Hosted pipeline control

[Benchmarks run 52376243449](https://github.com/acneism/casketdb/actions/runs/52376243449) compared [671f32d](https://github.com/acneism/casketdb/commit/671f32d9e5ea9f5cf3c78c553278ae44ad73607e) → [2c4b843](https://github.com/acneism/casketdb/commit/2c4b8436d208dda837b5ffaf6d5334481df9cc4e) on 2026-12-28 UTC. Both builds used Go 1.27.5 on one Linux amd64 runner (AMD EPYC 7763, `GOMAXPROCS=4`). The filter `^BenchmarkServer(Parallel)?Pipelined(Set|Get|Incr)$` selected four existing benchmarks. Ten interleaved rounds yielded 40 samples per build.

The [TCP harness](../internal/server/bench_test.go) uses pipelines of 64 and `SyncNo`. GET reads 64 warm keys with 100-byte values. The table shows medians per command including the in-process client, with `benchstat` p-values for time. A single allocation figure means both builds reported the same value.

| Pipeline | Base ns/op | Head ns/op | p-value | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET | 1,429 | 1,011.5 | <0.001 | 864 → 312 | 10 → 5 |
| SET | 1,504 | 1,507 | 0.516 | 713 | 5 |
| Parallel SET | 821.3 | 824.55 | 0.315 | 719 | 5 |
| INCR | 802.5 | 801.25 | 0.631 | 127 | 5 |

GET took less time in all ten pairs (−29.22% by median). No other timing difference was significant. This compares CasketDB revisions, not Redis, and does not measure p95 or p99. The downloaded artifact matched GitHub's SHA-256 digest (`ec9dc11ef61668e53a73bea69c8cf87c0daa56991639ffd6f7b158464662bf1d`). The [pinned benchstat replay](#pipeline-benchmark-control) with run ID `52376243449` reproduced `benchstat.txt` byte for byte.

### SET routing and lock contention

A separate baseline sweep varied 1, 4, 16 and 50 connections and depths 1, 4, 16 and 64. Each trace updated 512 existing keys drawn from one shard, 256 shards of one log, or 256 shards across four logs. The generator checked each key against Bitcask's shard and log routing. These are independent pipelined SETs, **not** [atomic cross-log transactions](#atomic-two-key-writes). With 50 connections at depth 16, `INFO` reported 0.0305, 0.0484 and 0.1796 logical writes per command respectively (`everysec`, 128,000 commands). Separate `always` runs reported 41, 41 and 185 fsyncs per 16,000 commands. Each cell ran once. These counters are not syscall counts or physical disk guarantees.

On the million-key SET trace at depth 16, a separate block profile attributed 2.84 s to `lockShards`, mostly waiting after a failed try-lock, and 2.79 s to `waitWritten`. These are cumulative goroutine waits, not command latency. An experimental build used blocking acquisition in shard order for independent multi-shard writes below the wide-lock threshold. In eight alternating pairs per depth (50 clients, 80,000 warm-up, 400,000 timed SETs), throughput ratios were 1.045, 0.912 and 1.006 at depths 4, 16 and 64. All three intervals included 1. At depths 16 and 64 p99 increased in every pair, by factors of 1.235 and 1.776 respectively. **Rejected:** the existing retry policy stays in place.

## GET and SET follow-up

### P09 sustained GET and SET audit

The external CDB-P09 report tested `c0e835c` against Redis 7.2.16 (one I/O thread) on a cloud Xeon, **not** the [Azure A/A host](#azure-getset-aa-pilot). We rechecked the supplied rows, not the binaries. Both used `everysec`, 50 connections, depth 16, one million nine-byte keys and three-byte values. Warm-up and measurement used different seeds. GET and SET started from separate stopped snapshots; SET rewrote the original values, so a correct reply and cardinality do not establish recovery of a changed value.

| Operation | Saturation window | CasketDB / Redis throughput, pairs 1 and 2 | Geometric mean | Skipped at 100k/s, CasketDB / Redis |
| --- | ---: | ---: | ---: | ---: |
| GET | 10 s | 0.683 / 0.773 | 0.727 | 34,544 / 106,432 |
| SET | 30 s | 0.764 / 0.847 | 0.805 | 80,400 / 96,496 |

All 16 runs balanced planned = admitted + skipped and admitted = completed. Per-second totals accounted for 47,959,449 replies in the timed windows; another 8,583 during drain brought the total to 47,968,032. Saturation rates count only in-window replies. Two pairs are exploratory, not evidence of a regression against a different workload or of a 10% lead.

Skipped counts are **commands** across two fixed-offer runs per engine and operation (two million planned). Both clients skipped late pipelines. In the report's separate stub, a pause caused 384 of 3,200 commands to be skipped while p99 among completed requests **fell** from 5.064 to 3.966 ms. Survivor p99 is not an equal-load comparison. Keep the [scheduled queues](#matched-load), count late work and bound the time allowed to drain it.

The four separate diagnostic traces account for 800,000 SET acknowledgements. At depth 16, 24,032 of 25,000 groups (96.128%) waited for four journals, averaging 15.884 locked shards and 3.961 journals. At depth 1 all groups were singletons. The [reader regression](../internal/resp/resp_test.go) checks the same 16 frames delivered one, four or sixteen at a time: only complete buffered frames are ready. The [persistent worker](#one-drain-worker-per-log) already failed to help consistently; do not infer a scheduling fix from fan-out alone.

One correction: 33 bytes is the size of a **stored record** for this plain SET, not necessarily the growth per reply. The two saturation SET runs grew by 186,216,261 and 185,000,574 bytes, equivalent to 43 and 50 fewer records than completed commands. [Repeated keys](../internal/bitcask/changes.go) in a group can share a record; the timed rows cannot identify individual duplicates. The 126 and 124 successful file syncs are not directly comparable with Redis pending or delayed sync counters. See the [crash contract](persistence.md#standalone-crash-contract).

### P10 GET clock candidate

**Not adopted.** The RC reads the clock before looking up a standalone GET key. The isolated P10 candidate looks up the key once under the same shard read lock, then checks the clock only for a nonzero expiry. A counting clock confirmed one call on the RC versus zero on the candidate for misses and non-expiring hits, and one on both for expiring hits. Transactions keep their fixed timestamp. These are call counts, not syscall counts or evidence of a speedup. See the [correctness checks](release.md#p10-and-cdb-07-checks).

The P10 recalculation of the [first 64 Azure rows](azure-aa-2026-12-29.csv) agrees with the [pilot](#azure-getset-aa-pilot); it is not a replication. A separate Azure session on 2026-12-29 covered **two of four steps on 2+2 vCPUs**, not the 4+4 release target:

1. **Done on 2+2:** fresh-process A/A, paired variation, sample-size rule, effect and latency limits, and accounting for every scheduled reply.
2. **Done on 2+2:** separate real-clock CPU profiles, unprofiled snapshot pairs, GET controls and unchanged SET, including 30 s at fixed load with per-second counts. This is not 30 s of saturated SET.
3. **Partial:** keep P10 out of the RC. GET improved on non-expiring hits and misses, but the lower bound missed the useful-effect threshold, TTL hits slowed down and not all latency limits were cleared. Still needed: fresh A/A on 4+4, screen Redis 8.12.2 with one and three I/O threads separately, then compare the selected reference against the approved RC under the [release criteria](#paired-redis-8122-check).
4. **Partial on Azure:** [P11](#azure-p11-set-controls-and-log-count) checked post-release waits and logical writes at 50 clients. Still needed: batch widths, shard acquisition and waits across 4, 8 and 50 clients. Preserve routing, error handling, write and sync barriers and atomic commit ordering. Do not repeat the rejected worker or unconditional yield as new proposals.

#### Azure P10 protocol

A/A ran 18:04:33–18:14:30 UTC, A/B 18:17:13–18:35:57 UTC. Both used the same boot in Sweden Central: `Standard_B4s_v2`, Xeon Platinum 8370C, Ubuntu 24.04, kernel `7.0.0-1017-azure`, ext4 on a 30 GiB Standard SSD LRS OS disk (ReadWrite cache, 500 IOPS, 100 MB/s). Pin SMT siblings 0–1 to the server and 2–3 to the client including its scheduler, `GOMAXPROCS=2` each. Go 1.27.5 linux/amd64, `CGO_ENABLED=0`, `-trimpath -buildvcs=false -pgo=off`. A is `52ee8f8`; B is the **same binary** in A/A and the isolated lazy-clock change in A/B. Timed server SHA-256 prefixes: `9bcdc049b3f4` and `fb128dcb455c`.

- Use [the same PCG traces, values and restart checks](#paired-redis-7216-check), four logs, `everysec`, merge off. Start fresh processes from checksum-verified copies of three stopped RC snapshots: one million keys with no TTL, all with `PX 10800000`, or the first half of the permuted fill sequence with that TTL. Check cardinality, TTL counts and zero expirations. Misses replace the initial `k` with `x` and require a null bulk reply. `mix` means GET on mixed expiries, not mixed reads and writes.
- Each block runs groups in this order: (hit, SET), (low, single, miss), (TTL), (mix), (paced GET, paced SET). Use one process per group and label, switching AB/BA between groups and reversing each block. Run only the first group in the last four blocks of each phase. Warm up each case with 10% of its timed count. At saturation time 1.6 million replies per case except low (640,000) and single (40,000). Use 50 × 16 unless indicated.
- Predeclared rule: run eight A/A pairs for the first group (core) and four for each other group. For GET hit paired log throughput SD ≤ 0.03 use 12 core A/B pairs; above 0.03 through 0.08 use 16; above 0.08 stop. Use eight A/B pairs for each other group. Require a GET hit throughput lower bound > 1.03, other saturation throughput lower bounds ≥ 0.97 and 50 × 16 GET hit and SET p95 and p99 upper bounds ≤ 1.05 at both saturation and scheduled load. These are candidate checks, not the Redis 10% criterion.
- Use geometric means of within-block B/A ratios with approximate two-sided 95% Student t intervals on log ratios (`n − 1` degrees of freedom). Medians describe individual builds, not the paired effect. No blocks removed, no adjustment for multiple comparisons. Do not pool with earlier runs or size a release test from this session.

#### Azure P10 results

**A/A noise.** The GET hit SD selected 12 core A/B pairs. SET favored B in all eight **identical-build** pairs, including both orders. Treat small SET differences with caution; investigate this imbalance before using SET as a release control. Do not subtract it from A/B.

| A/A case | Pairs | Throughput B/A [95%] | Log SD: throughput / p95 / p99 |
| --- | ---: | ---: | ---: |
| GET hit | 8 | 1.0037 [0.9913, 1.0163] | 0.01491 / 0.02651 / 0.05629 |
| SET | 8 | 1.0212 [1.0094, 1.0331] | 0.01390 / 0.01523 / 0.06099 |
| Scheduled GET | 4 | 1.0000 [1.0000, 1.0000] | <0.00001 / 0.36999 / 0.15472 |
| Scheduled SET | 4 | 1.0000 [1.0000, 1.0000] | <0.00001 / 0.06365 / 0.03168 |

**A/B saturation.** P10 won all 12 non-expiring GET pairs at 50 × 16 (B/A 1.0385 in AB order and 1.0396 in BA order). The estimated improvement was **3.90% [2.61%, 5.21%]**. The lower bound did not exceed 3%. SET showed no clear benefit. The TTL slowdown stayed inside the 3% control margin; a 50/50 TTL mix showed no clear gain.

| Case | Pairs | RC/s | P10/s | Throughput B/A [95%] | P10 faster |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET hit | 12 | 932,453 | 963,262 | 1.0390 [1.0261, 1.0521] | 12 |
| SET | 12 | 567,015 | 568,668 | 1.0060 [0.9900, 1.0224] | 6 |
| GET hit, 8 × 16 | 8 | 928,238 | 962,061 | 1.0314 [1.0014, 1.0622] | 7 |
| GET hit, 1 × 1 | 8 | 26,851 | 26,781 | 1.0017 [0.9855, 1.0182] | 5 |
| GET miss | 8 | 1,371,638 | 1,466,564 | 1.0708 [1.0532, 1.0887] | 8 |
| GET TTL | 8 | 928,124 | 910,562 | 0.9817 [0.9711, 0.9925] | 1 |
| GET mix | 8 | 931,721 | 923,270 | 0.9950 [0.9893, 1.0007] | 2 |

Separate instrumented server processes profiled eight million non-expiring GETs per build after 400,000 warm-up hits. Cumulative CPU shares for `nowMs` and `time.Now` were 2.81% and 2.33% on the RC; neither appeared in the P10 profile. These shares overlap and must not be added. `GetString` accounted for 39.82% / 35.88% and `readStored` / `readStoredEntry` for 34.09% / 13.45% respectively. The latter functions cover different work after the lookup moved. No profiler was active in the timed pairs.

**A/B latency.** Medians in ms are RC / P10. Lower ratios are better. Saturation starts at pipeline send. [Scheduled load](#matched-load) starts at planned release, including client delay and backlog: 100,000 commands/s for 8 s of GET then 30 s of SET, allowing at most 5 s to drain each. Scheduled throughput reflects the offer, not capacity.

| Case | p50 ms | p95 B/A [95%] | p99 ms | p99 B/A [95%] | p99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET hit | 0.790 / 0.756 | 0.9855 [0.9611, 1.0104] | 2.252 / 2.205 | 0.9848 [0.9276, 1.0456] | 4.804 / 4.998 |
| SET | 1.140 / 1.142 | 1.0003 [0.9846, 1.0162] | 5.417 / 5.484 | 1.0080 [0.9661, 1.0518] | 25.600 / 18.693 |
| Scheduled GET | 0.139 / 0.136 | 1.0905 [0.5332, 2.2306] | 1.657 / 1.810 | 1.0810 [0.9398, 1.2434] | 3.024 / 3.224 |
| Scheduled SET | 0.154 / 0.152 | 0.9863 [0.9355, 1.0398] | 2.220 / 2.227 | 1.0063 [0.9718, 1.0420] | 3.831 / 3.941 |

The intervals cannot rule out >5% regressions for saturated SET p99 or scheduled GET p95 and p99. This does not establish a regression. Scheduled GET median p99 dispatch lag was 1.277 / 1.409 ms. The scheduler shares two logical CPUs with the client; do not attribute these tails to the server alone.

- All 125.44 million A/A and 225.28 million A/B timed replies passed. After each clean restart (24 A/A, 40 A/B), all one million keys matched the write trace. This is not a power-loss test.
- No scheduled work was skipped or started a full 8 ms period late. Of 91.2 million scheduled replies, 64 A/A and 144 A/B SET replies completed during drain (maximum overrun 0.244 ms); all were counted. During the 30 s A/B windows, completed SETs per second ranged from 99,680 to 100,224 on the RC and 99,808 to 100,208 on P10.
- Across the 32 minutes overlapping the window from A/A start to A/B finish, Azure Monitor reported CPU and credit data in 31 buckets, disk data in 29. Observed credits remaining: 111.92–121.65; peak minute averages: 62.32% CPU, 1% disk IOPS and 15% bandwidth limits. Guest iowait was 1.66% / 1.46% in A/A and A/B with zero reported steal or added cgroup throttling. Missing buckets and minute averages cannot exclude short stalls.
- [All 248 trials in execution order (CSV)](azure-p10-2026-12-29.csv). Pair by `phase`, `block` and `case`. Use `count / seconds`, not the outer UTC windows. Latency and dispatch lag are in µs. `writes` and `fsyncs` include warm-up; `restart_reads` appears on SET rows. For scheduled cases sum the semicolon-separated `per_second` counts and `drain_replies` to recover `count`.

### Azure P11 SET controls and log count

**One log is the first configuration to retest, not a new default.** At 50 connections × depth 16, one log delivered 11.63% more saturated SETs than four and two logs delivered 6.25% more. This compares layouts of the **same CasketDB binary**, not Redis or a scheduling patch. The four-log reference ran last in all four saturation blocks. The screen cannot separate log count from position or rule out a >5% increase in scheduled p95.

All three sessions on 2026-12-29 used the [P10 host configuration](#azure-p10-protocol) in Sweden Central: burstable `Standard_B4s_v2`, Xeon Platinum 8370C, SMT 0–1 server / 2–3 client, `GOMAXPROCS=2` each, ext4 on the Standard SSD OS disk. The uninstrumented server was `52ee8f8` (same code as `4a72dd1`), SHA-256 prefix `9bcdc049b3f4`; client `bec011b34731`. Use `everysec`, automatic merge off, one million non-expiring 10-byte keys and three-byte values. This is exploratory **2+2**, not the [4+4 release comparison](#methodology-notes).

#### P11A crossover

Replaying the [first pilot](azure-aa-2026-12-29.csv) and [P10](azure-p10-2026-12-29.csv) accounted for 312 rows and 427,520,000 timed replies. In P10 A/A, SET B/A was 1.0117 in AB order and 1.0307 in BA order. B won all eight pairs despite both orders, both signs of the logical write difference and 12 fsyncs per row. GET and SET paired log ratios correlated at 0.8213. Counts do not identify time spent in fsync or establish the cause of the imbalance.

- Start each process from a new directory copied from a stopped snapshot. Copy file contents, fsync files and directories, then check the snapshot digest before opening. Use one server path and client path. Slots X/Y select directory parent and port 26471/26472 together. The clients see no A/B labels; join neutral IDs to the saved schedule afterwards. Compare `getset` (GET then SET in one process) with `setonly` (fresh process without GET), not a mixed workload.
- In each block shuffle the eight combinations of scenario × AB/BA × A in X/Y. Run both members of each pair consecutively, using opposite slots. The three independent schedules used seeds `41120261230`, `41120261231`, `41120270001`. Four logs throughout A/A. Require **both** SET throughput B/A two-sided 95% intervals wholly inside **[0.99, 1.01]** before screening. Keep all pairs and do not pool sessions.
- For short operations warm up 160,000 commands and time 1,600,000 (`count / seconds`). GET remains short. Long SET uses 5 s warm-up then 30 s of saturation, continuing around the same 64,000-command PCG ring per connection. Scheduled SET uses 500,000 warm-up commands then 3,000,000 at [100,000/s](#matched-load) without skipping. For both 30 s modes use `sum(per_second) / 30`, excluding `drain` from the rate but including it in `count`, reply checks and full-run latencies. `writes` and `fsyncs` exclude warm-up, unlike P10.
- Pair within each CSV by `case`, `op`, `block`, `pair`. For each contrast orient each pair by the named factor and report `exp(mean(d) ± t(0.975, n−1) × sd(d) / √n)`, where `d` is the log ratio. These are approximate intervals without multiple-comparison adjustment. The unit is a process pair, not a reply or a one-second bucket.

| SET session / scenario | Pairs | B/A [95%] | X/Y [95%] | First/second [95%] | Log SD B/A: rate / p95 / p99 | ±1% |
| --- | ---: | --- | --- | --- | --- | --- |
| [Short](azure-p11-crossover-2026-12-29.csv), after GET | 16 | 1.00579 [0.99489, 1.01682] | 0.99680 [0.98568, 1.00804] | 0.99826 [0.98703, 1.00962] | 0.02046 / 0.01922 / 0.06466 | No |
| Short, SET only | 16 | 0.99917 [0.98857, 1.00989] | 1.00896 [0.99943, 1.01857] | 0.99457 [0.98443, 1.00482] | 0.02002 / 0.01430 / 0.05128 | No |
| [New short series](azure-p11-confirm-2026-12-29.csv), after GET | 64 | 0.99588 [0.98953, 1.00227] | 0.99922 [0.99277, 1.00572] | 0.99837 [0.99194, 1.00485] | 0.02561 / 0.02696 / 0.09079 | No |
| New short series, SET only | 64 | 1.00140 [0.99625, 1.00658] | 0.99794 [0.99282, 1.00308] | 1.00009 [0.99493, 1.00527] | 0.02065 / 0.01895 / 0.05790 | Yes |
| [30 s](azure-p11-long-aa-2026-12-29.csv), after GET | 16 | 0.99743 [0.99285, 1.00203] | 0.99834 [0.99363, 1.00307] | 1.00232 [0.99768, 1.00698] | 0.00863 / 0.00309 / 0.01992 | Yes |
| 30 s, SET only | 16 | 0.99870 [0.99582, 1.00159] | 1.00085 [0.99792, 1.00380] | 1.00123 [0.99834, 1.00414] | 0.00542 / 0.00472 / 0.01689 | Yes |

Only the long session cleared both SET checks. Its GET B/A was 1.00692 [0.99813, 1.01580]; the gate was **not** a GET equivalence test. Four additional scheduled SET pairs had p95 and p99 log SDs of 0.07778 and 0.03281, with 112 replies during drain. P10's B advantage did not recur consistently. The GET/SET log-ratio correlation was 0.7216 in the 64-pair session and 0.1862 in the long session. Neither longer runs nor balancing identifies the physical cause.

#### P11B independent writers

A **separate instrumented** four-log server (`ece8efe74388`) observed the first condition wait of each independent multi-log batch. A later log was eligible if `TryLock` succeeded, the target sequence was not written and no writer owned it. A failed lock attempt gives no information about that log. `hol_unknown` counts blocked batches with a miss and no confirmed eligible log. This samples opportunities for head-of-line blocking, not time saved by skipping a writer.

| SET probe | Multi-log batches | Blocked | Eligible | Unknown | Eligible / all multi-log |
| --- | ---: | ---: | ---: | ---: | ---: |
| Short, after GET | 100,000 | 5,498 | 4,010 | 0 | 4.010% |
| Short, SET only | 100,000 | 5,719 | 4,018 | 2 | 4.018% |
| 30 s saturation | 1,069,754 | 58,041 | 41,688 | 3 | 3.897% |
| 30 s scheduled | 187,500 | 1,313 | 913 | 0 | 0.487% |

At saturation, 71.83% of **blocked** batches had an eligible later log. The [phase counters](azure-p11-diagnostics-2026-12-29.csv) include 17,116,064 timed SETs (800 during drain), 128 fsyncs totaling 3,342.993 ms, 31 GC cycles with 2.733 ms of pauses and 61.976 ms of GC assist CPU. Scheduled SET had 3,000,000 replies, zero drain, five pipelines started at least 8 ms late, 120 fsyncs totaling 791.218 ms and seven GC cycles with 0.276 ms of pauses. The [timeline](azure-p11-timeline-2026-12-29.csv) splits fsync intervals by log and second, attributes GC pauses to the second they ended and reports per-second p99.9 only at saturation. Cumulative waits and CPU time are not wall time. The probe can affect scheduling; neither the eligible fraction nor these durations establish an optimization benefit. See [isolated skip-busy checks](release.md#p11-independent-log-checks).

#### P11B log-count screen

[All 36 rows from 24 processes](azure-p11-layout-2026-12-29.csv), 22:22:29–22:40:34 UTC. Create separate stopped snapshots with `-logs 1`, `2` and `4` using the same deterministic prefill. Reuse the long A/A snapshot for four logs. Verify each clone against its own layout, **not** byte equality across layouts. Snapshot SHA-256 prefixes in log-count order: `bc32718406bc`, `e4d1cc0e56b7`, `699099e40adc`. Request/expected-reply trace prefixes: `f9f8e7c4c39b` for GET, `ffec09a98ae0` for the SET ring, `9df7a911a68e` for scheduled SET.

Each of four blocks ran GET hits (`sat`) then saturated SET (`long`) in the same process for each layout, followed by scheduled SET (`load`) in fresh processes. Shuffle layouts separately per mode (seed `41120270002`); alternate slots across blocks. The realized saturation orders were **214, 124, 124, 124**; scheduled orders **241, 421, 142, 214**. Pair by `block` and `mode`, not by adjacent rows. Rates and latencies below are medians of four runs. Saturation latency starts at pipeline send; scheduled latency includes dispatch lag and backlog. Writes are logical writes per timed SET, not disk IOPS.

| Mode | Logs | Completed/s | p50 ms | p95 ms | p99 ms | p99.9 ms | Writes/SET |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Saturated SET | 1 | 650,228 | 1.003 | 2.743 | 4.783 | 13.592 | 0.05939 |
| Saturated SET | 2 | 619,114 | 1.062 | 2.891 | 4.856 | 13.079 | 0.11810 |
| Saturated SET | 4 | 582,859 | 1.143 | 3.085 | 4.868 | 15.252 | 0.23353 |
| Scheduled SET | 1 | 100,000 | 0.144 | 0.811 | 2.127 | 4.390 | 0.06230 |
| Scheduled SET | 2 | 100,000 | 0.146 | 0.941 | 2.177 | 4.383 | 0.12432 |
| Scheduled SET | 4 | 100,000 | 0.149 | 1.048 | 2.203 | 4.034 | 0.24556 |
| GET control | 1 | 954,541 | 0.775 | 1.656 | 2.212 | 4.716 | — |
| GET control | 2 | 941,501 | 0.787 | 1.665 | 2.235 | 4.484 | — |
| GET control | 4 | 933,123 | 0.785 | 1.694 | 2.366 | 5.081 | — |

Geometric means of within-block ratios to four logs, approximate 95% intervals as above (`n = 4`, three degrees of freedom). Lower latency ratios are better. Scheduled throughput is limited by the offer, not a capacity result.

| Mode | Logs | Throughput [95%] | p95 [95%] | p99 [95%] |
| --- | ---: | ---: | ---: | ---: |
| Saturated SET | 1 | 1.11626 [1.11132, 1.12121] | 0.8915 [0.8835, 0.8996] | 0.9891 [0.9513, 1.0283] |
| Saturated SET | 2 | 1.06250 [1.05598, 1.06905] | 0.9375 [0.9329, 0.9421] | 1.0023 [0.9868, 1.0181] |
| Scheduled SET | 1 | — | 0.7054 [0.4673, 1.0647] | 0.9497 [0.8977, 1.0046] |
| Scheduled SET | 2 | — | 0.9268 [0.7381, 1.1636] | 1.0088 [0.9477, 1.0737] |
| GET control | 1 | 1.0205 [0.9990, 1.0424] | 0.9736 [0.9309, 1.0184] | 0.9325 [0.8262, 1.0525] |
| GET control | 2 | 1.0077 [0.9881, 1.0277] | 0.9805 [0.9570, 1.0045] | 0.9452 [0.8502, 1.0508] |

- Both smaller layouts beat four logs on saturated SET in all four blocks. Neither GET throughput interval excludes 1. Scheduled SET p95 upper bounds exceed 1.05 for both, as does p99 for two logs. Even one log has a GET p99 upper bound of 1.0525. The screen does not certify tail latency.
- Checked all 277,586,224 timed replies, including 9,600 saturated and 32 scheduled SETs during drain. All 36 million scheduled SETs completed; none skipped or started a full period late. Across 24 clean restarts, all 24 million keys read back matched the issued writes. This is not a crash or power-loss test.
- **Next:** independently confirm one versus four with balanced order, fresh A/A and a prespecified sample size. Cover 4/8/50 clients, depths 1 and 16, `always`, TTL, mixed traffic and rotation/merge before changing policy. The [existing layout](configuration.md#flags) stays in `META`. No migration, default change or skip-busy A/B. A matched Redis 8.12.2 comparison remains separate.

#### P11 accounting and host checks

- Short crossover (19:59:54–20:08:11 UTC): 153,600,000 timed replies and 64 million restart reads. The separate writer probe ran 20:12:26–20:14:06. New short series (20:25:03–20:57:34): 614,400,000 replies and 256 million restart reads. Long A/A including scheduled controls (21:17:31–22:13:10): 1,185,052,896 replies including 51,273 during drain, and 72 million restart reads. The layout screen followed on the same boot as long A/A.
- Each CSV is in execution order within its phase. `id` is local to the file; count `restart_reads` once per process, on SET. Check the server's command delta separately for warm-up and measurement, allowing for the `INFO` boundary. Read all keys after clean restart against the per-connection streams. Repeated SETs of the same key write the same complemented value, so readback checks final state, not the persistence of every intermediate write.

Azure Monitor coverage: one-minute averages from first A/A start through last phase end per session, including gaps. CPU/credits, OS disk IOPS and bandwidth columns give observed bucket counts. Peaks are percentages (CPU utilization and fractions of disk limits). Guest iowait is per phase in execution order; all phases reported zero steal and no added cgroup throttling. Observed credits never reached zero. Missing buckets and minute averages cannot exclude short stalls.

| Session | Minutes | CPU/credits / IOPS / bandwidth buckets | Credits remaining | Peak CPU / IOPS / bandwidth % | Guest iowait % |
| --- | ---: | --- | --- | --- | --- |
| Short + probe | 16 | 15 / 14 / 14 | 114.93–121.15 | 58.29 / 1 / 21 | 2.46 / 1.42 |
| New short series | 33 | 33 / 32 / 32 | 94.99–122.11 | 58.39 / 1 / 23 | 2.12 |
| Long + layouts | 84 | 83 / 78 / 81 | 73.73–121.45 | 61.40 / 4 / 28 | 2.09 / 1.15 |

### P12 server CPU per SET

**Offline replay, not a new Azure run.** The three [P11 A/A series](#p11a-crossover) at `c863f87` account for 584 rows and 1,953,052,896 timed replies. The six SET intervals reproduce: only the 30 s series cleared both equivalence checks. This does not explain the old P10 imbalance or establish GET equivalence. The separate [layout CSV](azure-p11-layout-2026-12-29.csv) contains 36 rows and 277,586,224 replies (file SHA-256 `c12201be1f4f707b53d5e60455057ef149d6b98b1bcf2d9611e40b328309876a`).

The archived Azure runner sampled **server process** `utime` and `stime` (`/proc/<pid>/stat`, fields 14 and 15), converting ticks with `SC_CLK_TCK`. All 36 CSV deltas match the samples after warm-up and after the client finished. They include server background work, checkpoint overhead and drain, not client CPU. Per-reply CPU demand `D = (user_ns + system_ns) / count` is neither response time nor a per-request timer. Rate `R = sum(per_second) / 30` excludes drain. `D × R / 10⁹` therefore approximates busy logical CPUs, not physical cores. The drain CPU cannot be isolated from these samples.

Medians over four processes per layout at saturation, 50 × 16, `everysec`, 2+2 vCPUs. Compute each column per process first; the user and system medians need not add to the total median. `growth` measures log growth, not physical bytes transferred.

| Logs | SET/s | Server CPU ns/SET | User ns/SET | System ns/SET | CPU equivalents | SETs/logical write | Growth B/SET |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 650,228 | 2,979 | 2,277 | 705 | 1.941 | 16.84 | 33.99974 |
| 2 | 619,114 | 3,125 | 2,364 | 760 | 1.935 | 8.47 | 33.99975 |
| 4 | 582,859 | 3,328 | 2,470 | 858 | 1.937 | 4.28 | 33.99975 |

- Using the [same four paired blocks and log-ratio intervals](#p11b-log-count-screen), **CPU demand 4/1** was 1.1152 [1.1085, 1.1219] and **4/2** was 1.0646 [1.0607, 1.0684]. These nearly match *inverse* throughput ratios (1/4 and 2/4). This is not independent evidence: the metrics share the reply count and all layouts used about 1.94 logical CPUs. Four logs ran last in every saturation block, and the layouts used different files.
- At the same scheduled 100,000 SET/s, CPU demand was 4,135 / 4,208 / 4,398 ns per reply for 1 / 2 / 4 logs. The 4/1 ratio was 1.0656 [1.0601, 1.0710]. Fewer logical writes at similar log growth support testing batching costs first. They do not isolate syscall cost, contention, rotation, GC or filesystem placement.
- The separate [instrumented run](azure-p11-diagnostics-2026-12-29.csv) recorded 4,236,920 wait points in 1,069,754 multi-log batches and 4,018,012 logical writes. Only 3.897% of batches had an eligible later log at the first condition wait. Neither that fraction nor overlapping wait times estimate a skip-busy speedup.

### Azure P12 one versus four logs

**One log delivered 10.86% more saturated SETs and used 10.30% less server CPU per SET than four logs. Keep the default unchanged.** One log won all 12 pairs, but two GET latency intervals failed to rule out a >5% regression. At 100,000 SET/s, p95 and p99 improved while p99.9 rose **16.36%**. This compares two layouts of the same CasketDB binary, not Redis, a different GET implementation or a writer scheduling patch.

On 2026-12-30, 09:46:09–12:18:33 UTC, a new session repeated the [P11 host configuration](#azure-p11-set-controls-and-log-count) in Sweden Central: `Standard_B4s_v2`, Xeon Platinum 8370C, Ubuntu 24.04, `7.0.0-1017-azure`, ext4 on the Standard SSD OS disk. SMT siblings 0–1 served requests and 2–3 ran the client and pacer, `GOMAXPROCS=2` each. This is **2+2**, not the [4+4 release comparison](#methodology-notes). Server `52ee8f8` (same production code as `c863f87`), SHA-256 prefix `9bcdc049b3f4`; client `bec011b34731`. No profiler ran during these trials.

- **Setup:** 50 TCP connections × depth 16, `everysec`, automatic merge off, 64 MiB data files. Prefill one million non-expiring 10-byte keys with three-byte values. Make separate stopped snapshots for four logs (`671c7d0ac223`) and one (`8fb1974fa3d9`). For every trial, copy into a new directory, fsync files and directories, check the layout-specific digest and start a fresh process. Slots X/Y select the parent directory and port 26471/26472 together. Join neutral run IDs to the saved schedule after collection.
- **Saturation:** warm up 160,000 GET hits, time 1,600,000 (`count / seconds`), then run SET overwrites in the same process. The SET-only control omits GET. Continue the same 64,000-command PCG ring per connection across 5 s warm-up and 30 s measurement. SET rate is `sum(per_second) / 30`, excluding `drain`. Full-run percentiles include drain and start at pipeline send. Request/expected-reply trace prefixes: GET `f9f8e7c4c39b`, SET ring `ffec09a98ae0`.
- **[Scheduled load](#matched-load):** 100,000 commands/s, GET for 8 s then SET for 30 s after 80,000 and 500,000 warm-up commands respectively. Trace prefixes: `6ffe1670f4cb` and `9df7a911a68e`. Queue every pipeline at its original release time, allow up to 5 s to drain and include dispatch lag and backlog in latency. Divide in-window completions by 8 or 30; these rates reflect the offer, **not capacity**.
- **Analysis:** pair by `stage`, `case`, `op`, `pair` in the [A/A CSV](azure-p12-aa-2026-12-30.csv) and [A/B CSV](azure-p12-confirm-2026-12-30.csv). Report geometric means of paired B/A ratios with two-sided 95% Student t intervals on log ratios as in [P11A](#p11a-crossover). The unit is a process pair, not a reply or a second. No exclusions, pooling with P11 or multiple-comparison adjustment.

#### P12 controls and sample size

A/A used four logs on both sides. In each block, balance AB/BA with A in X/Y and B in the opposite slot. Shuffle both saturation scenarios together within each block. Seeds for SET after GET, SET only, their interleaving and scheduled A/A: `41220261230`, `41220261233`, `41220261235`, `41220261234`. Both required SET throughput intervals fell inside **[0.99, 1.01]**. The gate did not test latency equivalence: even scheduled A/A SET p99 favored B. Do not subtract the pilot difference from A/B.

| A/A case | Pairs | Throughput B/A [95%] | p95 B/A [95%] | p99 B/A [95%] | Log SD: rate / p95 / p99 |
| --- | ---: | --- | --- | --- | --- |
| GET hit | 16 | 1.000478 [0.992081, 1.008945] | 1.00030 [0.98301, 1.01790] | 1.00201 [0.96400, 1.04152] | 0.01582 / 0.03272 / 0.07258 |
| SET after GET | 16 | 0.999936 [0.996338, 1.003548] | 1.00028 [0.99823, 1.00234] | 1.00492 [0.99698, 1.01292] | 0.00677 / 0.00386 / 0.01488 |
| SET only | 16 | 1.000577 [0.995553, 1.005627] | 1.00106 [0.99703, 1.00511] | 1.00202 [0.98793, 1.01630] | 0.00945 / 0.00757 / 0.02657 |
| Scheduled GET | 8 | — | 0.87849 [0.44488, 1.73474] | 1.03776 [0.89945, 1.19733] | — / 0.81387 / 0.17109 |
| Scheduled SET | 8 | — | 0.97440 [0.81071, 1.17113] | 0.96090 [0.92985, 0.99298] | — / 0.21998 / 0.03929 |

- **Primary:** require the lower bound for saturated SET after GET to exceed **1.05**. A = four logs, B = one. All 12 new pairs ran in the specified order `ABX ABY BAY BAX / BAY ABY BAX ABX / BAY BAX ABY ABX` (seed `41220261231`). The first two letters give process order; the last assigns A's slot. Each group of four covers all crossings. This removes the four-logs-last imbalance of the [screen](#p11b-log-count-screen).
- **Latency:** require each GET and SET p95 and p99 upper bound ≤1.05 in both modes and no skipped work. At true ratio 1 and 80% power, the scheduled pilot suggested GET p95/p99 **2,184 / 97** pairs and SET **160 / 6**. Use `ceil(((1.959964 + 0.841621) × s / ln(1.05))²)` with the **unrounded** sample SD of paired log ratios `s` from the CSV. These normal approximations are noisy. The sizing rule rounded the largest estimate up to a block of four, with a minimum of 24 and a maximum of **32** fixed before A/B. All 32 scheduled pairs ran (seed `41220261232`); the cap was below three of the four estimates.

#### P12 paired results

Medians of individual runs, **four logs / one log**. The paired estimates below are not quotients of these medians.

| A/B case | Pairs | Completed/s | p50 ms | p95 ms | p99 ms | p99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| GET hit | 12 | 970,207 / 968,718 | 0.7624 / 0.7585 | 1.6179 / 1.6281 | 2.1789 / 2.1882 | 4.5555 / 4.6427 |
| SET after GET | 12 | 591,831 / 656,327 | 1.1110 / 0.9776 | 3.0028 / 2.6784 | 4.7631 / 4.6881 | 24.0705 / 16.6472 |
| Scheduled GET | 32 | 100,000 / 100,000 | 0.1328 / 0.1328 | 0.3358 / 0.3304 | 1.7091 / 1.6580 | 3.0660 / 2.9982 |
| Scheduled SET | 32 | 100,000 / 100,000 | 0.1466 / 0.1416 | 0.9597 / 0.7081 | 2.1683 / 2.0203 | 3.9469 / 4.3208 |

| A/B case | Throughput B/A [95%] | p95 B/A [95%] | p99 B/A [95%] | Exploratory p99.9 B/A [95%] |
| --- | --- | --- | --- | --- |
| GET hit | 1.001769 [0.992085, 1.011549] | 1.00577 [0.98240, 1.02969] | 1.00196 [0.95159, 1.05500] | 1.03523 [0.93802, 1.14250] |
| SET after GET | 1.108646 [1.104149, 1.113162] | 0.89182 [0.88961, 0.89403] | 0.98363 [0.97131, 0.99610] | 0.72712 [0.55423, 0.95394] |
| Scheduled GET | — | 0.91983 [0.76897, 1.10029] | 0.97436 [0.93278, 1.01778] | 0.97026 [0.92486, 1.01787] |
| Scheduled SET | — | 0.69761 [0.63093, 0.77135] | 0.92746 [0.90643, 0.94897] | 1.16363 [1.02083, 1.32640] |

**Primary passed; latency did not.** SET throughput B/A was 1.112291 in AB order and 1.105013 in BA order. GET showed no clear throughput benefit. The upper bounds for saturated GET p99 (1.05500) and scheduled GET p95 (1.10029) exceeded 1.05. Neither establishes an actual GET regression.

Server CPU and logical writes per reply are medians; fsync and rotation counts are per-run ranges, A / B. As in the [CPU replay](#p12-server-cpu-per-set), the server counters span the end of warm-up through client completion, including drain and background work. Log growth was about 34 bytes per SET in both layouts. Logical writes are not physical IOPS.

| SET mode | CPU ns/SET | CPU B/A [95%] | Writes/SET | Fsyncs | Rotations |
| --- | ---: | --- | ---: | ---: | ---: |
| Saturation | 3,236.0 / 2,904.1 | 0.89698 [0.89559, 0.89837] | 0.234339 / 0.059636 | 128 / 39–40 | 8 / 9–10 |
| Scheduled | 4,310.0 / 4,043.3 | 0.93714 [0.93372, 0.94057] | 0.245845 / 0.062328 | 120 / 32 | 0 / 2 |

#### P12 rare SET delays

**Scheduled SET p99.9 was higher with one log in 29/32 pairs.** This was a post hoc check, not a prespecified endpoint. Of six million SET pipelines per layout, 19 / 334 started at least one connection period (8 ms) late. All 19 for A were in pair 12. Pair 6 alone accounted for 315 of B's 334, with a maximum reply latency of 60.062 ms. Yet p99.9 was higher for B in **25 of the 27 pairs** with no such late starts on either side. All pairs remain in the estimates. The per-run maximum rose in 31/32 pairs; its median was 5.903 / 13.542 ms. No scheduled GET pipeline started a full period late.

- **Rotation is a hypothesis, not a measured cause.** With merge off, `rotations` is the increase in data file count. Scheduled SET rotated twice in every one-log run and never with four logs. The one-log file started at 50,999,830 bytes. At uniform growth, `(j × 64 MiB − active_start) × 30 / growth` puts the two boundaries near 4.74 and 24.48 s. The scheduled CSV has no per-second latency distribution or event timestamps to match against those estimates.
- **Separate saturation check:** one log rotated ten times in 11 runs and nine times in one. For each boundary `j = 1…rotations`, find the first cumulative `per_second` count reaching `(j × 67,108,864 − active_start) / 34` for this fixed-size record. The 119 estimated crossings fall in 119 of 360 one-second bins. **All 12 runs** had their highest `per_p999_us` in one of those bins. Moving each threshold by ±1,100 replies to allow for in-flight commands, coalesced keys and unused file ends did not change any bin. These are estimates from completions, not event times. The bins recur about every three seconds, so other periodic work can coincide. They do not explain scheduled latency by themselves.
- The [rotation path](../internal/bitcask/group.go) waits for writes, syncs the old file and creates the next file under the log lock. The separate P12 diagnostic pass did not run: there are no fsync durations, heap/GC samples or isolated drain CPU measurements for this session. The [separate P13 session](#azure-p13-rotation-diagnostics) shifted these boundaries under the same scheduled load. It cannot retrospectively time the P12 events.

#### P12 accounting and host checks

| Stage | UTC | Trials | Timed replies | During drain | Restart reads | Guest iowait |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `aa` | 09:46:09–10:36:23 | 64 | 1,190,127,088 | 51,183 | 64,000,000 | 2.340% |
| `paceaa` | 10:45:54–10:58:46 | 16 | 60,800,000 | 218 | 16,000,000 | 0.516% |
| `ab` | 11:01:30–11:21:44 | 24 | 488,067,728 | 19,193 | 24,000,000 | 2.137% |
| `paceab` | 11:26:30–12:18:33 | 64 | 243,200,000 | 272 | 64,000,000 | 0.425% |

- All **1,982,194,816 timed replies** and **168 million reads after clean restart** passed. No scheduled work was skipped. Check the command deltas across warm-up and timed boundaries separately, allowing for `INFO`. Repeated SETs of a key write the same complemented value; readback checks final state, not every intermediate write or power loss.
- The 304 CSV rows are in execution order. `id` identifies a trial; count `restart_reads` once on SET. `active_start` and `active_end` list bytes per log. For `long` and `load`, `sum(per_second) + drain = count`. Latencies and lag are in µs; `per_p999_us` covers only the 30 in-window seconds of saturated SET.
- Azure Monitor reported CPU and credits for all 153 overlapping one-minute buckets, OS disk IOPS for 116 and bandwidth for 134. Credits remaining: 74.02–121.54. Peak minute averages: 60.265% CPU, 2% of the IOPS limit and 28% of the bandwidth limit. No guest steal or added cgroup throttling. Missing data and minute averages cannot exclude brief stalls.

Before recommending a layout, repeat A/A for other workloads, cover 4/8/50 clients at depths 1/16, TTL and mixed traffic, and test atomic MSET/MULTI under `always` separately. [Prefix recovery](release.md#p12-crash-prefix-checks) does not replace rotation, merge, backup or failover tests. No `META` changes or migration. Selecting Redis 8.12.2 I/O threads under the same CPU budget and testing the [10% claim](#paired-redis-8122-check) remain separate work.

### P13 rotation timing audit

**The P12 data cannot distinguish file rotation from a three-second pattern.** A rule that knows nothing about files — flag seconds 3, 6, …, 30 — identifies the same 12/12 worst seconds and 34/36 top-three seconds as the estimated file boundaries. This is an offline replay of the [P12 A/A](azure-p12-aa-2026-12-30.csv) and [confirmation](azure-p12-confirm-2026-12-30.csv) CSVs, not another Azure run. The 304 rows reproduce the [paired results](#p12-paired-results), including the 10.86% saturated SET throughput gain and the 16.36% scheduled SET p99.9 increase. Only **saturated** SET has per-second percentiles.

#### P13 phase checks

Use the 12 `ab` / `after` / `set` / `B` rows. Number the 30 seconds from 1 and mark the [estimated one-log crossings](#p12-rare-set-delays) from cumulative completions. For each process divide the median of `per_p999_us` in marked seconds by the median in the other seconds. Rank the three worst seconds **within each process**, not across runs.

| Rule | Marked seconds | Worst second marked | Top three marked | Geometric mean of median ratios |
| --- | ---: | ---: | ---: | ---: |
| Estimated crossings | 119/360 | 12/12 | 34/36 | 3.62735 |
| Every third second | 120/360 | 12/12 | 34/36 | 3.77861 |

- The rules differ only in second 30 of trial `213`, which rotated nine times. The crossing contrast exceeded 1 in 11/12 runs. Its descriptive 95% Student t interval on 12 log ratios is [2.00030, 6.57786] after exponentiation. This is **not** a multiplier for whole-run p99.9 or an estimate of time spent rotating.
- Shift each set of marked bins by `s` seconds, wrapping at 30. Shifts 0, 3, …, 24 catch all 12 maxima, shift 27 catches 11, and all 20 other shifts catch none. This is a phase check, not a permutation p-value. The 360 seconds are not independent trials.
- Four-log controls have a different phase. In `ab` / `after` / `A` all 12 maxima were in seconds 1 modulo 3. In four-log `aa`, the counts were 14/16 and 13/16 after GET (A and B), 13/16 and 9/16 for SET only. Assuming equal progress across logs, map each of the two boundaries per log to the first cumulative count reaching `4 × (j × 67,108,864 − active_start[log]) / 34`. These approximate bins contain 10/12 maxima in `ab` / `after` / `A` and 13/16 in `aa` / `after` / `A`. The CSV has no per-log completion times.

A separate check on the instrumented **P11** four-log [timeline](azure-p11-timeline-2026-12-29.csv), trial `103`, illustrates why not to generalize. With even routing, 34,000,000 prefill bytes and 95,243,384 [warm-up bytes](azure-p11-diagnostics-2026-12-29.csv), the estimated crossing seconds are 8 and 21. They rank 18th and 19th by descending p99.9; the worst was second 1. This one run is not pooled with P12.

#### Separating rotation from periodic sync

[Rotation](../internal/bitcask/group.go) holds `logMu` while waiting for writes, syncing the old file, creating the new one, syncing its directory and sealing the old file. In contrast, the [one-second ticker](../internal/bitcask/db.go) calls [`DB.Sync`](../internal/bitcask/write.go) across logs in order. `syncOnce` snapshots the active file under `logMu` but releases it before the file sync. Both paths increment the same successful file-fsync counter. In all 12 one-log saturation rows, `fsyncs − rotations = 30`. That does not locate waits or show a three-second timer.

### Azure P13 rotation diagnostics

**The largest scheduled SET delays moved with file rotation.** Moving the threshold from 64 to 69 MiB shifted both spikes while keeping two rotations per run. In all 12 instrumented runs that rotated, the pipeline with the slowest reply was scheduled within **0.20 ms** of an actual rotation start. The old-file sync and directory sync accounted for **99.2% of measured rotation time**, not 99.2% of request latency. This experiment does not explain every slow reply or measure saturated throughput.

#### P13 design and accounting

New session on 2026-12-30, Azure Sweden Central, `Standard_B4s_v2`, Xeon Platinum 8370C, Ubuntu 24.04, kernel `7.0.0-1017-azure`. SMT siblings 0–1 served requests and 2–3 ran the client and pacer, `GOMAXPROCS=2` each. The ext4 OS disk was a 30 GiB Standard SSD LRS with ReadWrite caching, 500 IOPS and 100 MB/s. Go 1.27.5 linux/amd64. This is a **2+2 diagnostic**, not the [4+4 Redis comparison](#methodology-notes).

- Repeat the [P12 scheduled workload](#azure-p12-one-versus-four-logs): one log, `everysec`, automatic merge off, 50 TCP connections × depth 16. Use a fresh process and fsynced, digest-checked copy of the stopped P12 snapshot `8fb1974fa3d9` for each trial (one million non-expiring 10-byte keys, three-byte values). Vary `-max-file-size` in bytes, not `META` or routing. Server `52ee8f8` (same production code as `614e3ac`), SHA-256 prefixes `9bcdc049b3f4` server and `bec011b34731` client.
- Offer 100,000 commands/s: GET hits for 8 s after 80,000 warm-up commands, then SET overwrites for 30 s after 500,000. Trace prefixes `6ffe1670f4cb` and `9df7a911a68e`. Keep latency from **planned release** through reply, including backlog and drain. `late_batches` counts pipelines dispatched at least one connection period (8 ms) late. In-window rate is `sum(per_second)` divided by 8 or 30; `sum(per_second) + drain = count`.
- First run eight 64 MiB A/A pairs, crossing AB/BA order with A in X/Y twice. Then run six fresh triplets per series, all six permutations of 64/69/192 MiB once each, every size in both slots at each position. X/Y select the directory and port 26471/26472. Seeds in stage order: `41320261230`, `41320261231`, `41320261232`. Join the saved plan by `id`. No exclusions or pooling across stages or sessions.

| Stage and CSV | UTC | Trials | Timed replies | During drain | Late pipelines | Guest iowait |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [A/A](azure-p13-aa-2026-12-30.csv) | 16:41:55–16:55:00 | 16 | 60,800,000 | 0 | 21 | 0.493% |
| [Clean](azure-p13-clean-2026-12-30.csv) | 16:56:56–17:11:41 | 18 | 68,400,000 | 16 | 20 | 0.333% |
| [Probe](azure-p13-probe-2026-12-30.csv) | 17:14:13–17:29:01 | 18 | 68,400,000 | 0 | 2 | 0.341% |

All **197,600,000 timed replies** and **52 million reads after clean restart** passed. No work skipped. Count `restart_reads` once per process on SET; this verifies final values, not power-loss durability. Of 49 overlapping one-minute buckets, Azure Monitor reported CPU and credits in 48, disk IOPS in 45 and bandwidth in 49. Credits remaining 121.12–126.56; peaks 39.31% CPU, 1% of IOPS and 15% of bandwidth. No guest steal or added cgroup throttling. Minute averages cannot rule out short stalls.

#### P13 uninstrumented results

For each operation pair processes within `block`. Report geometric mean ratios with two-sided 95% Student t intervals on the paired log ratios (7 degrees of freedom for A/A, 5 for clean). No multiple-comparison adjustment. Both A/A in-window rate ratios were exactly 1 [1, 1], inside the required [0.99, 1.01]. This checks delivery of the offer, **not capacity or latency equivalence**.

| A/A | p95 B/A [95%] | p99 B/A [95%] | Log SD: p95 / p99 / p99.9 |
| --- | --- | --- | --- |
| GET | 0.88173 [0.61413, 1.26593] | 1.00018 [0.94036, 1.06381] | 0.43262 / 0.07378 / 0.10128 |
| SET | 1.10014 [0.82932, 1.45940] | 0.99106 [0.92466, 1.06223] | 0.33802 / 0.08295 / 0.14703 |

Clean SET medians across six processes per size. `fsyncs` counts successful file syncs, not directory syncs. CPU is the server's `(user_ns + system_ns) / count` from the end of warm-up through completion, including background work and drain.

| MiB | Rotations | Fsyncs | p50 ms | p95 ms | p99 ms | p99.9 ms | Max ms | CPU ns/SET |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 2 | 32 | 0.1379 | 0.3696 | 1.8853 | 4.1097 | 13.2802 | 3,903.3 |
| 69 | 2 | 32 | 0.1380 | 0.5163 | 1.9302 | 4.4235 | 15.0728 | 3,890.0 |
| 192 | 0 | 30 | 0.1381 | 0.5832 | 1.9399 | 3.4093 | 5.8111 | 3,873.3 |

| Clean paired metric | 69/64 MiB [95%] | 192/64 MiB [95%] |
| --- | --- | --- |
| GET p95 | 1.150637 [0.741304, 1.785996] | 1.282969 [0.967364, 1.701541] |
| GET p99 | 1.102781 [0.958660, 1.268567] | 1.010938 [0.873553, 1.169929] |
| SET p95 | 1.370597 [0.957890, 1.961118] | 1.391956 [0.945845, 2.048476] |
| SET p99 | 1.022419 [0.972921, 1.074437] | 1.011186 [0.969411, 1.054761] |
| SET p99.9 | 1.070044 [0.943918, 1.213023] | 0.847328 [0.804627, 0.892295] |
| SET maximum | 1.144470 [1.001156, 1.308299] | 0.435568 [0.416449, 0.455564] |
| CPU/SET | 0.996160 [0.991728, 1.000611] | 0.992753 [0.987967, 0.997561] |

**192 MiB reduced SET p99.9 by 15.27% and the per-run maximum by 56.44%** relative to 64 MiB, both lower in 6/6 blocks. These are paired estimates, not ratios of the table medians. All 20 late SET pipelines were at 69 MiB; the 16 drain replies were at 192 MiB. Neither comparison rules out >5% regressions at GET or SET p95 and p99. Even the 192/64 SET p99 upper bound is 1.054761. Six blocks are exploratory, not a release test.

#### P13 event timing

Only the separate `diag` series used an instrumented server (`152af89e6669`) and SET trace client (`35b1a16df67d`). Join [forecast windows](azure-p13-windows-2026-12-30.csv) and [events](azure-p13-events-2026-12-30.csv) to probe SET rows by `id`. Times are relative to timed SET start on Linux `CLOCK_MONOTONIC`; `align_ns` reports the largest clock calibration span or discrepancy (at most 231 ns). GC pauses use approximate wall-clock conversion. `gc_start_us` and `gc_duration_us` are parallel lists. All windows select pipelines by **planned release**, not completion.

Each SET trial started at 50,999,830 active bytes and grew by 101,999,252 bytes. Before measurement, forecast boundary `j` at `(j × limit_bytes − 50,999,830) × 30 / 101,999,252` seconds: **4.737986 and 24.476032 s** at 64 MiB, **6.280021 and 27.560102 s** at 69 MiB, none at 192 MiB. All 24 measured rotations started within 0.16 ms of their forecast. Count individual replies over 4 ms within ±100 ms of each forecast, including the other size's forecasts as controls. Each window covers 1,250 pipelines × 16 commands; each forecast column covers 12 windows (240,000 replies) per row.

| Actual MiB | >4 ms at 64 MiB forecasts | >4 ms at 69 MiB forecasts | >4 ms in full runs |
| ---: | ---: | ---: | ---: |
| 64 | 9,696 | 80 | 19,225 |
| 69 | 224 | 12,000 | 20,989 |
| 192 | 0 | 224 | 7,200 |

All 24 matching windows had slow replies. `peak_release_us` is the planned release of the pipeline containing the run maximum. Relative to the nearest actual rotation, these releases ranged from **−84 to +199 µs** across the 12 rotating processes. Their median dispatch lag was 69 µs. The 192 MiB control still had slow replies away from the boundaries.

For a second check, use the **20 ms starting at each recorded event** (125 pipelines, 2,000 replies). For rotation, `start_us` precedes write drain; for background sync it precedes the file fsync, not the entire ticker cycle. None of these windows overlapped each other. Counts describe events nested within 18 processes, not independent trials.

| Event (`kind`) | Events | Median duration ms | Windows with replies >4 ms | Replies >4 ms / total |
| --- | ---: | ---: | ---: | ---: |
| Rotation (`2`) | 24 | 11.412 | 24/24 | 20,944 / 48,000 |
| Background file sync (`4`) | 540 | 9.480 | 10/540 | 784 / 1,080,000 |

- During rotation, old-file fsync took 190,572 µs and [directory sync](../internal/bitcask/platform_unix.go) 78,520 µs out of 271,194 µs total. Component medians were 8,303.5 and 2,936.5 µs, new-file open and mirror setup 64.5 µs, sealing 18 µs. Write drain rounded to 0 µs. The 99.2% share uses sums, not sums of medians.
- Every rotation window had a `max_after_dispatch_us` above 8 ms (last reply minus its own pipeline's dispatch lag). Late dispatch alone cannot explain the peaks. GC overlap rounded to zero for all 24 rotations. Only one overlapped any recorded `reserve` waits for `logMu` ≥100 µs. This identifies a stall on the [rotation path](#separating-rotation-from-periodic-sync), not the wait chain for every request.
- **Keep the defaults.** 192 MiB postponed rotation beyond 30 s and changed active mirror memory. Median end-of-SET heap allocations in the probe were 220.5 / 171.8 / 328.8 MiB at 64 / 69 / 192 MiB. Test through multiple real rotations before recommending a size. Investigate preparing the next file ahead of time without weakening file or directory durability; this alone would not remove the old-file sync. Recheck [rotated recovery](release.md#p13-rotated-crash-prefix-checks) and confirm any optimization in fresh uninstrumented pairs.

### Azure P14 rotation preflush

**At 100,000 SET/s, requesting a background file sync with 384 KiB left reduced SET p99.9 by 9.04% and the per-run maximum by 24.35%.** Saturated SET throughput changed by +0.025% (95% CI −0.258% to +0.309%). Only 384 KiB passed all the prespecified checks. The [independent P16 session](#azure-p16-preflush-confirmation) reproduced the two scheduled tail reductions but failed the joint confirmation rule. The experiment measured end-to-end latency, not time inside rotation.

#### P14 design and accounting

- **Hypothesis.** In the [P13 events](azure-p13-events-2026-12-30.csv), subtract the end of the preceding completed background sync in the same process from each rotation start. The correlation of this gap with old-file sync duration was 0.858 across 24 rotations, but −0.177 after centering both variables within each file size × rotation number. The gap is not a dirty-byte count. P14 tests an intervention rather than assuming a causal relationship.
- **Candidate.** All arms used the same experimental build, including off. The only difference was `-experimental-rotation-preflush-bytes` (0, 131072, 393216 or 1048576). This is not a release flag. A single worker takes at most one queued request per file, checks file and policy again when selecting the descriptor and shares the ordinary sync path. It does not precreate a visible file or replace [write drain, old-file fsync or directory sync](../internal/bitcask/group.go). No comparison of the disabled patch against stock RC.
- **Build.** Go 1.27.5 linux/amd64, production sources `52ee8f8` (unchanged at `4bfc47b`), reviewed patch SHA-256 `7b2c7176168cca5ebb91ea0b790bd69c12baff22969396c3448618ae7b24a018`. SHA-256 prefixes: experimental server `55b3da95f43e`, client `bec011b34731`, unmodified restart server `9bcdc049b3f4`. No profiler or event probe.
- **Host.** 2026-12-30 UTC, Azure Sweden Central, `Standard_B4s_v2`, Xeon Platinum 8370C, Ubuntu 24.04, `7.0.0-1017-azure`. SMT siblings 0–1 served requests and 2–3 ran the client and pacer, `GOMAXPROCS=2` each. Ext4 on the 30 GiB Standard SSD LRS OS disk, ReadWrite caching, 500 IOPS and 100 MB/s. A separate 2+2 session, not the 4+4 release comparison.
- **Workload.** Repeat the [P12 traces](#azure-p12-one-versus-four-logs) with one log, `everysec`, automatic merge off, 64 MiB files, 50 connections × depth 16. Each process used a fresh synced, digest-checked copy of stopped snapshot `8fb1974fa3d9` (one million non-expiring 10-byte keys, three-byte values). GET hits preceded SET overwrites. X/Y select directory and port 26471/26472 together.
- **Timing.** Scheduled: offer 100,000/s for 8 s GET and 30 s SET after 80,000 and 500,000 warm-up commands. Latency starts at planned release. Saturation: 160,000 warm-up then 1.6 million timed GETs (`count / seconds`), then 5 s warm-up and 30 s timed SET; latency starts at pipeline send. For `load` and `long`, divide `sum(per_second)` by the scheduled duration, excluding `drain`. Check `sum(per_second) + drain = count`. Full-run latencies include drain. CSV latency and dispatch lag are in µs.

| Stage and CSV | UTC | Trials | Checked replies | During drain | Rotations | Guest iowait |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [paceaa](azure-p14-aa-2026-12-30.csv) | 21:40:40–21:53:47 | 16 | 60,800,000 | 32 | 32 | 0.397% |
| [sataa](azure-p14-aa-2026-12-30.csv) | 21:56:00–22:17:14 | 24 | 512,081,040 | 19,200 | 240 | 1.974% |
| [paceab](azure-p14-screen-2026-12-30.csv) | 22:21:59–23:01:21 | 48 | 182,400,000 | 256 | 96 | 0.344% |
| [satab](azure-p14-screen-2026-12-30.csv) | 23:05:35–23:33:55 | 32 | 682,757,472 | 25,571 | 320 | 2.018% |

All **1,438,038,512 replies** (including 45,059 in drain) and **120 million reads after clean restart** passed. No scheduled work skipped. `id` identifies a process; count `restart_reads` only on SET. Repeated overwrites use the same final value per key. This checks final state, not each intermediate write or power-loss durability. Azure Monitor covered all 114 overlapping minutes for CPU and credits, 90 for disk IOPS and 98 for bandwidth. Credits remaining 99.99–124.96; peak minute averages 55.16% CPU, 6% of IOPS and 27% of bandwidth. No guest steal or added cgroup throttling. Missing samples and minute averages cannot exclude brief stalls.

#### P14 pilots and decision rules

Pair within `stage`, `op`, `block`. Use geometric means of ratios and two-sided 95% Student t intervals on paired log ratios (7 or 11 degrees of freedom). A/A compares B/A, both off. Cross AB/BA with A in X/Y equally. Require SET rate intervals inside [0.99, 1.01] in each mode, and scheduled GET as well. Both pilots passed. Scheduled rates check delivery of the offer, not capacity or latency equivalence.

| A/A | Pairs | Rate B/A [95%] | p95 B/A [95%] | p99 B/A [95%] | Log SD: rate / p95 / p99 / p99.9 |
| --- | ---: | --- | --- | --- | --- |
| Scheduled GET | 8 | 1.000005 [0.999993, 1.000017] | 1.15436 [0.71639, 1.86008] | 1.05071 [0.95383, 1.15744] | 0.00001 / 0.57065 / 0.11571 / 0.09497 |
| Scheduled SET | 8 | 1 [1, 1] | 0.82991 [0.47081, 1.46291] | 1.01106 [0.92402, 1.10630] | 0 / 0.67805 / 0.10768 / 1.33943 |
| Saturated GET | 12 | 1.000654 [0.993317, 1.008045] | 1.00768 [0.98850, 1.02723] | 1.02208 [0.98368, 1.06199] | 0.01158 / 0.03025 / 0.06028 / 0.15408 |
| Saturated SET | 12 | 1.000291 [0.998559, 1.002026] | 0.99884 [0.99534, 1.00236] | 0.99233 [0.98059, 1.00420] | 0.00273 / 0.00553 / 0.01872 / 0.32535 |

- **Noise and sizing.** Scheduled A/A SET p99.9 was 113.00 and 45.37 ms in trials `102` and `103`, accounting for 1,288 of 1,320 pipelines dispatched ≥8 ms late. Keep both trials. The p99.9 B/A interval was [0.63815, 5.99188]. With unrounded log SD `s`, `ceil(((1.959964 + 0.841621) × s / ln(target))²)` suggested 1,269 blocks for scheduled SET p99.9 (target 0.90) and one for saturated SET rate (0.97). Rounding up to a multiple of four and limiting to 8–12 fixed **12 and 8** before A/B. The scheduled sample is far below that noisy pilot estimate.
- **Screen.** Prespecify 384 KiB as primary; 128 and 1024 KiB are exploratory. Each block has all four settings once. Balance position and immediate predecessor within groups of four blocks (Williams design), and X/Y overall. Seeds `41420261231` through `41420261234` in stage order. Compare each setting with off in the same block. No exclusions, pooling with pilots or earlier sessions, or multiplicity correction.
- **Pass criteria.** Scheduled SET p99.9 and maximum upper bounds <1; saturated SET rate lower bound ≥0.97; every GET and SET p95 and p99 upper bound ≤1.05 in both modes. A failure to rule out a regression is not evidence of one.

#### P14 paired results

SET medians across processes. The maximum column is the median of per-run maxima, not the worst reply across all runs. CPU is server `(user_ns + system_ns) / count` from the warm-up boundary through drain, including background work. `fsyncs` counts successful file syncs of all kinds, not directory syncs or physical IOPS.

| Mode | KiB left | SET/s | p50 ms | p95 ms | p99 ms | p99.9 ms | Max ms | CPU ns/SET | Fsyncs / rotations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Scheduled | Off | 100,000 | 0.1405 | 0.6613 | 2.0182 | 4.5182 | 14.6177 | 3,963.3 | 32 / 2 |
| Scheduled | 128 | 100,000 | 0.1403 | 0.5139 | 1.9067 | 3.9230 | 8.6924 | 3,976.7 | 34 / 2 |
| Scheduled | 384 | 100,000 | 0.1401 | 0.5055 | 2.0029 | 4.0263 | 10.9661 | 3,970.0 | 34 / 2 |
| Scheduled | 1024 | 100,000 | 0.1400 | 0.6143 | 2.0048 | 3.9694 | 11.1333 | 3,980.0 | 34 / 2 |
| Saturated | Off | 658,558 | 0.9788 | 2.6707 | 4.6818 | 19.3124 | 157.2408 | 2,902.9 | 40 / 10 |
| Saturated | 128 | 657,849 | 0.9782 | 2.6729 | 4.6856 | 16.8049 | 171.0523 | 2,904.2 | 44 / 10 |
| Saturated | 384 | 657,825 | 0.9787 | 2.6745 | 4.7090 | 15.6148 | 165.5689 | 2,904.4 | 45 / 10 |
| Saturated | 1024 | 658,211 | 0.9787 | 2.6738 | 4.6620 | 15.4289 | 166.9392 | 2,904.1 | 44 / 10 |

Paired ratios to off [95%], **not** ratios of the medians above:

| Metric | 128 KiB | 384 KiB (primary) | 1024 KiB |
| --- | --- | --- | --- |
| Scheduled SET p99.9 | 0.86035 [0.80897, 0.91498] | 0.90965 [0.85692, 0.96562] | 0.90273 [0.85993, 0.94767] |
| Scheduled SET maximum | 0.62803 [0.55834, 0.70643] | 0.75651 [0.66141, 0.86529] | 0.78360 [0.69880, 0.87869] |
| Scheduled CPU/SET | 1.00389 [0.99639, 1.01144] | 1.00153 [0.99805, 1.00503] | 1.00173 [0.99623, 1.00726] |
| Saturated SET/s | 0.99937 [0.99525, 1.00350] | 1.00025 [0.99742, 1.00309] | 0.99954 [0.99677, 1.00233] |
| Saturated CPU/SET | 1.00031 [0.99797, 1.00265] | 1.00010 [0.99794, 1.00226] | 0.99972 [0.99602, 1.00343] |
| Saturated SET p99.9 | 0.88848 [0.68093, 1.15928] | 0.86022 [0.70369, 1.05157] | 0.85433 [0.63934, 1.14161] |
| Saturated SET maximum | 1.12721 [0.72451, 1.75372] | 1.09900 [0.78031, 1.54787] | 1.20138 [0.94004, 1.53538] |

| Upper 95% bounds vs off (p95 / p99) | Scheduled GET | Scheduled SET | Saturated GET | Saturated SET |
| --- | --- | --- | --- | --- |
| 128 KiB | 0.95849 / 0.97728 | **1.08913** / 0.97954 | 1.00842 / 1.00513 | 1.00408 / 1.01816 |
| 384 KiB | 1.02572 / 1.01314 | 1.00404 / 0.99824 | 1.02859 / 1.04617 | 1.00404 / 1.01635 |
| 1024 KiB | **1.30152** / **1.05534** | **1.10773** / 1.00539 | 1.01285 / 1.00593 | 1.00553 / 1.01109 |

- **384 KiB:** scheduled SET p99.9 fell in 10/12 blocks and maximum in 11/12. Splitting by whether 384 ran before or after off (six blocks each), p99.9 ratios were 0.862 / 0.959 and maximum ratios 0.694 / 0.825. Both orders favored preflush, but effect size varied. Median p99 dispatch lag was 1.482 ms off and 1.444 ms at 384 KiB. All 30 late pipelines in `paceab` were SETs with preflush off; drain replies were 160 off and 96 at 1024 KiB.
- **128 KiB** had the largest scheduled tail reductions but missed the SET p95 bound. **1024 KiB** missed three scheduled bounds. GET preceded all writes and had no file syncs; its variation is a control, not evidence that preflush accelerated reads.
- **Cost and limits.** At 384 KiB, file syncs increased by 6.25% under scheduled load and 10.87% at saturation. Rotation counts did not fall. Saturated p99.9 and maximum intervals include 1 for every setting; the data do not rule out worse peaks under saturation. Confirm 384 KiB against off in an independent session, time the actual rotation phases separately and repeat [recovery checks](release.md#p13-rotated-crash-prefix-checks) before considering a release change.

### Azure P16 preflush confirmation

**The 384 KiB setting reduced scheduled SET p99.9 by 5.60% and the per-run maximum by 18.04%, but failed the joint confirmation rule.** Three of the 11 checks could not rule out a latency increase above 5%. Separately, the experimental binary with preflush **disabled** served 3.80% fewer saturated GETs/s than the unmodified RC. No change to the release binary or defaults.

#### P16 design and accounting

- **Independent session.** 2026-12-31 UTC, Azure Sweden Central, `Standard_B4s_v2`, Xeon Platinum 8370C, Ubuntu 24.04, kernel `7.0.0-1020-azure`, ext4 on a 30 GiB Standard SSD LRS OS disk, ReadWrite caching, 500 IOPS and 100 MB/s. SMT siblings 0–1 served requests, 2–3 ran the client and pacer, `GOMAXPROCS=2` each. No profiler or background observer. No pooling with [P14](#azure-p14-rotation-preflush) or earlier pilots.
- **Builds.** Same Go 1.27.5 linux/amd64 binaries and reviewed patch as [P14](#p14-design-and-accounting). Production sources `52ee8f8` unchanged at `c61bd95`. CSV `arm`: `stock` = RC `9bcdc049b3f4` without the experimental flag; `off` and `384` = `55b3da95f43e` with 0 and 393216 bytes respectively. SHA-256 prefixes. Client `bec011b34731`. All restarts used stock.
- **Workload.** Fresh synced copies of stopped snapshot `8fb1974fa3d9`, one million keys, one log, `everysec`, 64 MiB files, automatic merge off, 50 connections × depth 16. Same traces and timing as P14. Scheduled: 100,000/s, GET 80,000 warm-up then 8 s, SET 500,000 warm-up then 30 s. Saturated: 160,000 warm-up then 1.6 million GETs, followed by 5 s warm-up then 30 s SET. Latency starts at scheduled release or, at saturation, pipeline send.
- **Replay.** Use `sum(per_second) / number of bins` for `load` and `long`, `count / seconds` for short saturated GET. Verify `sum(per_second) + drain = count` where bins exist. Latencies in µs include drain. Server CPU ns/reply = `(user_ns + system_ns) / count`. A blank `late_batches` means not measured. Count `restart_reads` on SET only.

| Stage and CSV | A → B | UTC | Pairs | Checked replies | Drain | Rotations | File fsyncs | Guest iowait |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [paceaa](azure-p16-aa-2026-12-31.csv) | off → off | 14:17:44–14:30:52 | 8 | 60,800,000 | 87 | 32 | 512 | 0.380% |
| [sataa](azure-p16-aa-2026-12-31.csv) | off → off | 14:32:46–14:54:05 | 12 | 510,228,880 | 19,178 | 240 | 960 | 1.723% |
| [pacecost](azure-p16-cost-2026-12-31.csv) | stock → off | 14:58:16–15:17:58 | 12 | 91,200,000 | 272 | 48 | 768 | 0.327% |
| [satcost](azure-p16-cost-2026-12-31.csv) | stock → off | 15:20:40–15:41:58 | 12 | 509,368,384 | 19,200 | 238 | 958 | 1.650% |
| [paceab](azure-p16-confirm-2026-12-31.csv) | off → 384 | 15:46:10–16:05:52 | 12 | 91,200,000 | 80 | 48 | 792 | 0.341% |
| [satab](azure-p16-confirm-2026-12-31.csv) | off → 384 | 16:08:33–16:29:53 | 12 | 510,012,816 | 19,193 | 240 | 1,056 | 1.702% |

All **1,772,810,080 replies** (58,010 in drain) and **136 million clean-restart reads** passed. Restart checks cover the final values, not power loss. No `dpkg` log entries during the six windows, no added guest steal or cgroup throttling. Azure Monitor covered 121/121 overlapping minutes for CPU and credits, 120/121 for disk IOPS and bandwidth. Credits 95.24–124.74; peak minute averages 56.21% CPU, 8% IOPS and 26% bandwidth. Minute averages cannot exclude short stalls.

#### P16 noise and sizing

Pair by `stage`, `op` and `block`. The table above identifies the labels, not run order. Each four pairs balance AB/BA × A in X/Y. Seeds `41620261231` through `41620261236` in stage order. Every process was fresh; no exclusions or shared off runs. Report geometric means B/A with two-sided 95% Student t intervals on paired log ratios. The unit is a process pair, not a reply or rotation.

| A/A | Rate B/A [95%] | p95 B/A [95%] | p99 B/A [95%] | Log SD: rate / p95 / p99 / p99.9 / max |
| --- | --- | --- | --- | --- |
| Scheduled GET | 1.000006 [0.999992, 1.000021] | 1.29659 [0.70352, 2.38962] | 1.11138 [0.93438, 1.32192] | 0.000017 / 0.73132 / 0.20751 / 0.08800 / 0.11341 |
| Scheduled SET | 0.999998 [0.999993, 1.000003] | 1.00331 [0.78914, 1.27560] | 1.00542 [0.97068, 1.04141] | 0.000006 / 0.28721 / 0.04207 / 0.11828 / 0.24675 |
| Saturated GET | 0.991623 [0.979035, 1.004372] | 1.01513 [0.99172, 1.03910] | 1.02638 [0.97493, 1.08055] | 0.02011 / 0.03673 / 0.08095 / 0.17203 / 0.11371 |
| Saturated SET | 1.001462 [0.997843, 1.005094] | 1.00106 [0.99741, 1.00473] | 0.99642 [0.98474, 1.00823] | 0.00570 / 0.00575 / 0.01854 / 0.22224 / 0.33877 |

Both pilots passed: scheduled GET and SET and saturated SET rate intervals inside [0.99, 1.01]. Saturated GET was a control. Scheduled rates test delivery, not capacity or latency equivalence. At 14:57:57 UTC, before either comparison, we fixed the sample size at **12 pairs per mode per comparison**. We used the [P14 sizing formula](#p14-pilots-and-decision-rules), taking the largest estimate per mode before rounding and limiting to 8–12. Targets: 1.05 for GET and SET p95/p99, 0.90 for scheduled SET p99.9 and maximum, 0.97 for saturated SET rate. Scheduled SET p99.9 and maximum suggested 10 and 44 pairs; scheduled GET p95 suggested 1,764, saturated GET p99 22. The cap limits precision. Neither series was extended after inspecting results.

#### P16 paired results

| SET, 384/off | Scheduled [95%] | Saturated [95%] |
| --- | --- | --- |
| p99.9 | 0.94400 [0.90350, 0.98632] | 0.79738 [0.70292, 0.90453] |
| Per-run maximum | 0.81956 [0.72880, 0.92161] | 1.17063 [0.91309, 1.50083] |
| Completed/s | 1.00000 [0.99999, 1.00000] | 1.00003 [0.99737, 1.00270] |
| CPU/SET | 1.00164 [0.99581, 1.00749] | 0.99965 [0.99785, 1.00145] |

| 384/off | Scheduled GET | Scheduled SET | Saturated GET | Saturated SET |
| --- | ---: | ---: | ---: | ---: |
| p95 upper 95% bound | **1.42545** | **1.11869** | 1.02358 | 1.00261 |
| p99 upper 95% bound | **1.07541** | 1.00946 | 1.03477 | 1.01366 |

- **Decision: 8/11 passed.** Both scheduled SET tail upper bounds were below 1 and the saturated SET rate lower bound exceeded 0.97. Three bounds in bold exceeded 1.05. Their point estimates were below 1: the intervals are too wide to rule out harm, not evidence that latency rose.
- Scheduled SET p99.9 and maximum each fell in 9/12 pairs. Neither arm had late pipelines. At saturation p99.9 fell in 11/12 pairs but maximum rose in 8/12; its interval includes 1. The 5 s warm-up left `active_start` offsets more than 384 KiB apart in 8/12 saturated pairs.
- Scheduled file fsyncs rose from 384 to 408 at 24 rotations per arm. Saturated file fsyncs rose from 480 to 576 at 120 rotations per arm. Aggregate differences do not count completed preflush requests or isolate time in either mandatory rotation barrier.

**Disabled patch versus stock (separate descriptive comparison).** Saturated GET throughput fell in all 12 pairs, with off/stock 0.96199 [0.95174, 0.97235], CPU/GET 1.03902 [1.02776, 1.05041] and p50 1.04527 [1.03798, 1.05262]. Both orders and both slots showed lower throughput. GET ran before SET without file syncs or rotations. This identifies a build difference, not its cause. Saturated SET/s was 1.00389 [1.00093, 1.00686] and SET p99.9 was 1.27680 [1.02796, 1.58587]. Stock ran 118 rotations versus 120 off. There was **no direct 384/stock comparison**. Isolate the GET difference in a longer read-only experiment before considering integration.

### P08 routing audit

CDB-P08 studied the actual RC (`c0e835c`), not the unpublished baseline from [P07](#external-get-and-set-audit). Rechecking the 24 TCP rows, 40 engine diagnostics and 16 candidate rows confirmed its conclusions. In six alternating pairs on a cloud Xeon, CasketDB / Redis 7.2.16 throughput was 1.554 [0.823, 2.937] for GET and 1.132 [0.635, 2.018] for SET. Each command had worse CasketDB p99 in four pairs. The intervals do not establish a 10% lead. Do not pool these with the [local WSL2 runs](#paired-redis-7216-check): the cloud client used nine-byte keys, accepted either of two constant values for GET and restarted its random streams after warm-up.

With 16 distinct shards per **engine** batch and disjoint worker shard sets, touching four logs instead of one gave 0.645× throughput and 2.380× logical writes. Spawning goroutines per batch to wait on independent logs reduced writes to 0.798× but also reduced throughput to 0.848× in this case. That candidate was rejected. These are not RESP latency measurements.

#### Actual TCP batch sizes

On 2026-12-29 a local Go test overlay instrumented the [SET working-set benchmark](#repeating-the-set-working-set-control) under WSL2. Three runs per depth, each with 50 connections, one million keys, 400,000 checked SETs after warm-up, four logs and `everysec`. The probe counted `runBatch` widths (including singletons), distinct locked shards at callback entry and actual log wait points after `db.update`. It checked command and batch totals, per-log reservations against drained queue entries, and logical writes against the change in `DB.Stats().Writes`. No keys or payloads were recorded.

| Depth | Batches | Touching 1 / 2 / 3 / 4 logs | Mean shards | Writes/SET | Acquire / hold / await µs per batch |
| ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 1,200,000 | 1,200,000 / 0 / 0 / 0 | 1.000 | 0.96359 | 0.62 / 3.98 / 6.14 |
| 4 | 300,000 | 4,650 / 97,608 / 169,527 / 28,215 | 3.994 | 0.54769 | 1.95 / 11.34 / 25.33 |
| 16 | 75,000 | 0 / 6 / 2,793 / 72,201 | 15.885 | 0.17464 | 66.77 / 36.25 / 67.59 |
| 64 | 18,750 | 0 / 0 / 0 / 18,750 | 62.066 | 0.06033 | 9,102.58 / 162.85 / 35.58 |

Batch counts are pooled. Writes/SET and phase times are medians of run averages. Acquire includes transaction setup and shard selection; hold spans callback entry to return from `db.update`, including commit and release; await is the subsequent `db.await` time. These are instrumented elapsed times, **not** pure lock wait times, client percentiles or an A/B comparison.

All measured batches in these runs matched the requested depth; this is not guaranteed by TCP. At depth 16, 96.27% touched all four logs, but only 66,708 of 75,000 locked 16 distinct shards. A separate 4,097-command race check at depth 16 observed 250 full batches, 47 pairs and three singletons. The depth-64 result also shows why reducing post-release wait alone need not resolve contention.

To repeat the probe, run the [overlay driver](../internal/server/testdata/settrace/main.go) from the module root. It starts only the 50-client `everysec` SET benchmark at depths 1, 4, 16 and 64 with `-cpu=4`. It rewrites **temporary copies** for `go test -overlay`, not the checkout. The [counters](../internal/server/testdata/settrace/bitcask/probe.go) are absent from regular builds. Do not compare instrumented timings with uninstrumented throughput.

```bash
go run ./internal/server/testdata/settrace
go run ./internal/server/testdata/settrace -race -n 4097
```

For the table, repeat the first command three times. Use the `DIAG` records with `n=400000`, not one-command benchmark calibration. `width`, `shards` and `fan` are histograms, `parts` and `writes` are counts by log, `wr_op` is logical writes per SET, and `acq`, `hold`, `await` are µs per batch. The second command exercises short final pipelines on a race-enabled toolchain. A separate check of the driver reproduced 24,067 four-log batches out of 25,000 at depth 16; it is not a fourth observation in the table.

#### One drain worker per log

A separate local build woke one long-lived worker per log after an independent multi-log reservation. A single-slot notification coalesced wakeups; the existing queue, writer election, sequence checks and caller's `await` remained in use. No change to atomic commit markers or `always` acknowledgement. Neither build used the trace overlay during timing.

Eight alternating pairs per case used the [separate-process snapshot protocol](#paired-tcp-measurements), with case order balanced over blocks. Warm-up was 10% except 16,000 commands for `always`. All 44.8 million timed replies were checked. Ratios below are worker build / unchanged RC, geometric means with approximate 95% paired log-ratio intervals. Neither build was Redis.

| Clients × depth | Policy | SETs/process | Throughput [95%] | p95 | p99 [95%] | Logical writes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 50 × 16 | everysec | 1,600,000 | 0.9886 [0.8856, 1.1036] | 1.0092 | 1.0252 [0.8970, 1.1716] | 1.0091 |
| 4 × 16 | everysec | 320,000 | 1.0141 [0.9390, 1.0952] | 0.9902 | 0.9939 [0.8798, 1.1228] | 1.0416 |
| 50 × 64 | everysec | 800,000 | 1.0935 [1.0083, 1.1860] | 0.9187 | 0.9106 [0.7908, 1.0484] | 1.0071 |
| 50 × 16 | always | 80,000 | 0.9908 [0.9129, 1.0753] | 1.0680 | 1.0775 [0.7576, 1.5326] | 1.0740 |

**Not adopted.** The exploratory throughput improvement at depth 64 did not carry over to depth 16. None of the p99 intervals excluded 1. No journal routing, writer scheduling or durability changes were made to the RC.

#### GET server footprint

The [single-client benchmark](#repeating-the-working-set-control) ran all nine combinations of 64, 10,000 and one million active keys at depths 1, 16 and 64. The figures below come from **separate server-only runs** of the RC using the [snapshot protocol](#paired-tcp-measurements), 50 clients, depth 16, 80,000 warm-up and 800,000 checked GETs. Every database contained one million keys. Only the sampled subset changed.

| Active keys | Allocated B/GET | Allocations/GET | Server RSS after, MiB |
| ---: | ---: | ---: | ---: |
| 64 | 93.32 | 3.001 | 216.06 |
| 10,000 | 93.34 | 3.001 | 216.44 |
| 1,000,000 | 93.33 | 3.001 | 220.70 |

One memory run per row. RSS is the whole process (`/proc/PID/smaps_rollup`), not the live Go heap or the size of the active keys. No storage writes were recorded. In a separate one-million-key CPU profile (5.56 sampled CPU seconds), `DB.GetString` accounted for 34.35% cumulatively, including `readStored` at 29.14% and the `s.m[key]` line at 0.93 s (16.7%). Writer flush accounted for 34.17%. Nested samples must not be added together. This WSL2 guest exposed no hardware cache-miss counters; these samples cannot establish LLC misses or justify changing the map layout.

### Redis 8 thread screening

Before the RC comparison, the screen ran three configurations in all six orders, once each: Redis 7.2.16 with one I/O thread and Redis 8.12.2 with one and three I/O threads. This screening used the [longer 50-client protocol](#paired-redis-7216-check) below, including the four-CPU server budget, 16-command pipelines and `everysec`. All used jemalloc 5.3.0. Redis 8 was built from `redis-full-8.12.2.tar.gz` (SHA-256 `29541480b7c953f555e18f0405fa3444a4df60e0140fcbfb7064d151b528d29a`). All 57.6 million timed replies and 18 million post-restart reads passed.

| Redis / I/O threads | Median GET/s | Median SET/s |
| --- | ---: | ---: |
| 7.2.16 / 1 | 336,776 | 212,664 |
| 8.12.2 / 1 | 403,164 | 217,550 |
| 8.12.2 / 3 | 582,659 | 327,760 |

Three threads beat one in **all six Redis 8 pairs** for each command. Geometric throughput ratios (3 / 1) were 1.4195 [1.3384, 1.5055] for GET and 1.4927 [1.4162, 1.5733] for SET; p99 ratios were 0.7344 and 0.5213. `INFO` confirmed threaded reads and writes. **Redis 8.12.2 with three I/O threads** was fixed as the reference before the next series. Screening rows are not RC comparisons.

### Paired Redis 8.12.2 check

**Neither command established a 10% lead.** On 2026-12-29 the uninstrumented standalone RC (`c0e835c`) and the fixed Redis 8 reference ran in eight new blocks on WSL2. Each block contained a saturation pair and a fixed-rate pair, with fresh processes and directories for each. Server order alternated within each series, opposite between series. The first series in a block switched every two blocks. No blocks were discarded, and neither the screening nor the [Redis 7.2.16 comparison](#paired-redis-7216-check) is pooled here.

Use the same deterministic traces, process affinity (server 0–3, client 4–7), prefill and restart checks as the [Redis 7.2.16 protocol](#paired-redis-7216-check): 50 connections, depth 16, one million 10-byte keys, 3-byte values, four CasketDB logs, `everysec` on both sides, no automatic merge or AOF rewrite. Run GET hits then SET overwrites in the same process, warming up each operation with 10% of its timed count. All **76.8 million** timed replies and **32 million** reads after clean restart were checked. Matching sync settings does not demonstrate equal power-loss behavior.

Each pair of numbers separated by `/` below lists CasketDB first and Redis second, using medians across runs. Ratios are geometric means of **within-block CasketDB / Redis** ratios, not quotients of those medians. Brackets are approximate two-sided 95% Student t intervals on log ratios with seven degrees of freedom. For each command, the separate one-sided 95% lower bound is `exp(mean(log ratio) − 1.89458 × sd(log ratio) / √8)`. Both throughput bounds must exceed 1.10, with acceptable matched-load latency and the [release gates](release.md#release-gates) met, before claiming a lead.

#### Saturation

Closed loop, 1,600,000 timed commands per operation per server. Latency starts when the client sends a pipeline.

| Command | Completed/s | Throughput ratio [95%] | Lower bound | p95 ms | p99 ms | p99 ratio [95%] |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 651,522 / 597,905 | 0.9983 [0.8748, 1.1392] | 0.8981 | 2.746 / 1.957 | 4.355 / 2.369 | 1.8378 [1.6078, 2.1007] |
| SET | 375,885 / 330,840 | 1.0819 [0.8960, 1.3064] | 0.9302 | 5.553 / 3.198 | 9.010 / 3.798 | 2.2852 [1.7944, 2.9103] |

CasketDB had higher throughput in four GET and five SET pairs, but higher p95 and p99 in **all eight** for both commands. The sample standard deviations of the paired log throughput ratios were 0.1579 and 0.2255. Plan replication from a pilot on the target host, not from the number of replies on this laptop.

#### Matched load

Offer 100,000 commands/s for eight seconds per operation (800,000 replies). A separate Go client schedules one 16-command pipeline every 160 µs, round-robin across 50 connections, using a common monotonic start. Each connection has one pipeline in flight at a time and an 8 ms period. Its queue can hold the entire run. Late batches keep their scheduled time, without dropping work or delaying the other queues. Measure from **scheduled release** to each reply, including client lateness and backlog. Completed rates include final drain time; they are not capacity estimates.

| Command | Completed/s | p95 ms | p95 ratio [95%] | p99 ms | p99 ratio [95%] |
| --- | ---: | ---: | ---: | ---: | ---: |
| GET | 99,997 / 99,996 | 0.699 / 0.774 | 0.8546 [0.6874, 1.0625] | 1.473 / 2.278 | 0.7761 [0.5631, 1.0696] |
| SET | 99,995 / 99,995 | 0.965 / 1.224 | 0.6395 [0.3633, 1.1256] | 2.922 / 3.263 | 0.7191 [0.3324, 1.5557] |

The client started no GET batches a full period late. For SET, 39 / 724 of 400,000 batches per server started at least 8 ms late. All were counted. The median p95 and p99 were lower for CasketDB at this load, but all four intervals include 1. This does not demonstrate lower or non-regressing tail latency.

### P08 recommendation status

As of 2026-12-29, **four of five** recommendations in P08 §6 are complete for the local RC. The target-host comparison is partial. This counts work performed, not accepted optimizations or release approvals.

| Recommendation | Status | Evidence and remaining limits |
| --- | --- | --- |
| 1. Measure real TCP batches | Done locally | [Opt-in trace](#actual-tcp-batch-sizes) verified widths, shards, log fan-out, writes and phase times, including short batches. No probe in final timings. |
| 2. Test a bounded worker per log | Done locally | [Eight pairs per case](#one-drain-worker-per-log). No consistent benefit; keep the RC algorithm. Neither experimental scheduler was merged. |
| 3. Check recovery and replication | Done locally on the RC | All seven named regressions, concurrent log failure, sync transitions, duplicate order, merge/reopen, process kills, [mixed traffic](#mixed-getset-recovery), race and [three ten-minute fault scenarios](release.md#local-getset-checks--2026-12-29). This is not validation of a rejected patch or a physical power-loss test. |
| 4. Separate GET locality and pipeline depth | Done where supported | [Nine combinations and server profiles](#get-server-footprint), including RSS. Hardware counters unavailable. |
| 5. Select Redis 8 and test the release claim | Partial | [Screened 1 vs 3 threads](#redis-8-thread-screening), then [compared saturation and fixed load](#paired-redis-8122-check) separately. Neither throughput bound passed. The [Azure A/A pilot](#azure-getset-aa-pilot) tested only the RC on 2+2 vCPUs. Repeat A/A and then the comparison on the 4+4 target with matched durability, latency criteria and full [release checks](release.md#release-gates). |

### External GET and SET audit

The external CDB-P07 audit used its author's unpublished P06 direct-read patch on `671f32d` as the baseline, **not** the release branch or the implementation measured above. Recomputing its eight blocks gave baseline / Redis 7.2.16 throughput ratios of 0.997 [0.889, 1.118] for GET and 0.734 [0.657, 0.820] for SET; p99 ratios were 1.977 and 2.140. The specialized SET batch and mixed-profile PGO builds gave SET ratios of 1.004 and 1.002 against that baseline. On six further blocks starting from identical files, neither candidate's GET or SET interval excluded 1. Neither change was adopted. These results do not establish a 10% lead over Redis.

Both datasets in CDB-P07 were checked separately: 64 rows in the eight original blocks (25.6 million timed replies) and 36 in the six snapshot blocks (14.4 million). Order, coverage, counts, hit/OK totals and latency ordering matched; no missing or duplicate runs. The SET p99 ratio from the raw rows is 2.14047, not 2.141 when rounded to three decimals. Redis was **not** in the snapshot control. These are checks of the report, not reruns of its binaries.

### P07 recommendation status

Section 6 of the external audit makes five recommendations. As of 2026-12-29, two decisions are complete and three experiments are partial. The audit's 14 completed blocks are not 14 release checks.

| Recommendation | Status | Evidence and outstanding work |
| --- | --- | --- |
| 1. Retain direct GET | Done | [Standalone reads](#standalone-get) landed in `2c4b843`; EXEC, scripts and replicated reads retain their original paths. |
| 2. Keep the plain SET shortcut and mixed-profile PGO out of the RC | Done | Neither candidate established a consistent gain. The release write path is unchanged. |
| 3. Separate GET locality from pipeline depth | Partial | [Three working sets × three depths](#repeating-the-working-set-control), fixed-snapshot TCP controls and [server profiles](#get-server-footprint). P07 also calls for hardware cache-miss counters on physical hardware; unavailable in this WSL2 guest. |
| 4. Measure SET contention and log routing | Partial | [48/48 routing cases](#set-routing-and-lock-contention) with `everysec`, three `always` controls, [TCP fan-out](#actual-tcp-batch-sizes) and a separate ordered-lock comparison. Keep adaptive locking. Repeat both sync policies on a physical SSD. |
| 5. Repeat on target hardware and check mixed traffic | Partial | Separate [Redis 7.2.16](#paired-redis-7216-check) and [8.12.2](#paired-redis-8122-check) runs and a [longer mixed test](#mixed-getset-recovery) on WSL2. The [Azure pilot](#azure-getset-aa-pilot) ran GET then SET, not mixed traffic. Repeat on the target host. Standalone results do not describe Raft. |

### Paired Redis 7.2.16 check

**Higher throughput at 50 connections, lower at four; higher p99 at both.** On 2026-12-29 the standalone server at `c0e835c` was compared with Redis 7.2.16 (jemalloc 5.3.0, one I/O thread). This is a new comparison, not the P07 baseline, the [group commit experiment](#set-group-commit-experiments) or the earlier `redis-benchmark` workload.

Each row summarizes eight pairs of fresh processes. Rates are medians of completed commands/s. Ratios are geometric means of **CasketDB / Redis within pairs**, with approximate 95% Student t intervals on log ratios. Higher throughput is better; **lower** latency ratios are better. The intervals are conditional on this host and these builds, without a multiple-comparison adjustment.

| Command | Clients | Timed per process | CasketDB/s | Redis/s | Throughput ratio [95%] | p50 ratio | p95 ratio | p99 ratio [95%] |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 50 | 400,000 | 608,374 | 447,785 | 1.3808 [1.2672, 1.5045] | 0.6280 | 1.0355 | 1.2040 [1.0546, 1.3745] |
| SET | 50 | 400,000 | 412,366 | 302,079 | 1.3244 [1.1941, 1.4688] | 0.6138 | 1.2091 | 1.5236 [1.3624, 1.7038] |
| GET | 4 | 1,600,000 | 146,602 | 210,902 | 0.6827 [0.6541, 0.7126] | 1.4764 | 1.3885 | 1.4037 [1.2230, 1.6111] |
| SET | 4 | 1,600,000 | 128,506 | 180,437 | 0.7073 [0.6827, 0.7328] | 1.4107 | 1.4021 | 1.3877 [1.2711, 1.5149] |
| GET | 50 | 1,600,000 | 623,598 | 452,552 | 1.4145 [1.3117, 1.5253] | 0.6289 | 1.0073 | 1.1789 [1.0997, 1.2638] |
| SET | 50 | 1,600,000 | 368,818 | 306,706 | 1.2122 [1.1731, 1.2527] | 0.6875 | 1.2806 | 1.7161 [1.5813, 1.8623] |

Some short SET windows lasted less than a second, so the longer series is a separate check, not pooled with the first. At 50 clients in the longer series, median p99 was 3.94 vs 3.33 ms for GET and 8.75 vs 5.07 ms for SET. Both throughput intervals cleared 1.10 at 50 clients, but **neither command did at four**. This does not establish a general 10% lead or a tail-latency improvement.

Protocol for this local control:

- Ryzen 5 3500U, Linux amd64 under WSL2, virtual disk, Go 1.27.5. CasketDB built with `CGO_ENABLED=0`, `-buildvcs=false -pgo=off`, four logs, automatic merge off. Both servers used `everysec`; Redis used AOF without automatic rewrite or periodic RDB saves. Loopback TCP; logical CPUs 0–3 for the server, 4–7 for the same separate Go client, `GOMAXPROCS=4`. No profiler during timing.
- Start with empty directories. Alternate server order between pairs. In the longer series, alternate which client count runs first every two pairs. At the specified concurrency, prefill exactly one million keys, verify `DBSIZE` and wait 1.2 s. Run GET hits, then SET overwrites. Each operation has its own warm-up: 80,000 for the shorter series, 160,000 for the longer one. SET follows GET in the same process, not an isolated write test.
- For zero-based client `k` and request `i`, prefill with index `i × clients + k`. For each operation restart `rand/v2.NewPCG(71, 100+k)` and draw indices uniformly from `[0, 1000000)`, continuing after warm-up. Map each index to `(61403 × index + 421) mod 1000000`. Use [10-byte keys and three-byte values](../internal/server/get_bench_test.go); overwrite with the bitwise complement. Check every GET byte and SET acknowledgement. Use closed-loop pipelines of 16; measure latency from pipeline send to each reply, not under a fixed arrival rate.
- Check command counts and cardinality outside timing. Stop cleanly, reopen the same directory and verify **all** values, including untouched keys, against the SET trace. All 24 pairs completed: 115.2 million timed replies plus 48 million post-restart reads across both servers. This does not test abrupt failure or power loss.

### Mixed GET/SET recovery

[TestMixedWorkingSetRecovery](../internal/server/mixed_working_set_test.go) checks visibility across TCP connections and persistence across a **clean** restart. Each pass reads the previous version of every key and overwrites it with a new three-byte value. Clients alternate GET and SET pipelines of up to 16 commands. A key has one writer per pass; after all replies arrive, responsibility moves to another connection. This makes stale reads detectable without guessing the order of competing writers. The test checks reply bytes, command counts, cardinality and every final value after reopening.

The default test uses 1,000 keys, eight clients and three passes, including short final pipelines. For the longer standalone check, allow at least 2 GiB of temporary disk space:

```bash
CASKETDB_TEST_MIXED=1 go test -run '^TestMixedWorkingSetRecovery$' -count=1 -cpu=4 -timeout=20m ./internal/server
```

The longer run passed on Linux amd64 under WSL2 on 2026-12-29: 50 connections, 32 passes over one million prefilled keys, 32 million GETs and 32 million SETs, then one million values checked after reopening. The workload uses `everysec` with automatic merge disabled. The client keeps only one batch of each command per connection. This is an in-process correctness check, not a throughput comparison, a crash test or a Raft test.

## Standalone SET

### Repeating the SET working-set control

[BenchmarkServerSetWorkingSet](../internal/server/set_bench_test.go) measures checked TCP writes to one million **existing** keys. For an older baseline that already has `DB.GetString`, copy both `get_bench_test.go` and `set_bench_test.go` into the same package. Use the same iteration count on both builds and alternate their order. For example:

```bash
CASKETDB_BENCH_SET=1 go test -run '^$' -bench '^BenchmarkServerSetWorkingSet$/^everysec$/^clients=(8|50)$/^pipeline=16$' -benchtime=1600000x -benchmem -cpu=4 ./internal/server
CASKETDB_BENCH_SET=1 go test -run '^$' -bench '^BenchmarkServerSetWorkingSet$/^always$' -benchtime=80000x -benchmem -cpu=4 ./internal/server
```

Use `-bench '^BenchmarkServerSetWorkingSet$'` for all nine cases. With `everysec`, vary connections (1, 8, 16, 50) at depth 16 or depth (1, 4, 8, 16, 64) at 50 connections. `always` is a separate durability control at 50 connections and depth 16. The original `BenchmarkServerPipelinedSet` still writes 64 hot keys with `SyncNo`.

Each case opens a fresh copy of the same closed four-log database with automatic merge off. Keys are 10 bytes. Each writer replaces the original 3-byte value with its bitwise complement, so the expected value for a key is independent of writer order. Each connection has a deterministic trace and warms up with 10% of its share rounded down to whole pipelines (at least one). The clients start timed work together. One operation is one checked `+OK`, not one pipeline. The test splits the requested count across at most that many clients and includes partial final pipelines. Use counts divisible by clients × depth for full pipelines.

`p95-ms` and `p99-ms` are nearest-rank percentiles across timed replies, from sending a pipeline to reading each reply. On Windows, clock resolution can give zero for a short pipeline; use Linux for latency comparisons. `ns/op` measures elapsed time divided by completed commands, **not** individual latency. `writes/op` and `fsyncs/op` use changes in Bitcask counters, not physical device operations. Short `everysec` runs may see no fsync. The test checks the command count, key count, live bytes and final values of all touched keys. Trace preparation, warm-up, verification and sorting are outside the timer. Requests and latency samples use memory proportional to the iteration count. This test uses the server's manual clock for expiry and shares one process and CPU budget with its clients; it is not the separate-process experiment below.

### SET group commit experiments

**No change to the release write path.** On 2026-12-29, local experiments compared [c0e835c](https://github.com/acneism/casketdb/commit/c0e835c47bd7f1f69ac6a33a3a93400a5a52e477) with isolated builds using the [paired TCP setup](#paired-tcp-measurements): Go 1.27.5, WSL2, four logs, one million keys, separate client and server processes on disjoint logical CPUs. Each trial reopened a byte-checked copy of the same stopped database. All replies were checked. Ratios are geometric means of candidate/base within alternating pairs, with approximate 95% t intervals on log ratios. Higher throughput and lower latency are better. These exploratory intervals are not adjusted for trying multiple variants. **Neither build was Redis.**

The most promising variant counted active independent batches with at least twice as many input keys as logs. When their count exceeded `GOMAXPROCS` at open, a batch spanning multiple logs called `runtime.Gosched()` once after releasing the shards, before waiting for the writes. This gave other writers a chance to join a group commit. It did not bypass write completion, fsync or two-phase commit.

| Workload, clients × depth | Timed commands per process | Pairs | Throughput ratio [95%] | p95 ratio | p99 ratio [95%] |
| --- | ---: | ---: | ---: | ---: | ---: |
| SET 50 × 16 | 1,600,000 | 12 | 1.1496 [1.0995, 1.2019] | 0.8022 | 0.8099 [0.7665, 0.8558] |
| SET 50 × 16, repeat | 1,600,000 | 16 | 1.0979 [1.0533, 1.1445] | 0.8491 | 0.8316 [0.7840, 0.8821] |
| SET 8 × 16 | 320,000 | 12 | 0.9764 [0.9647, 0.9881] | 1.0220 | 1.0225 [0.9750, 1.0724] |
| SET 8 × 16, longer | 640,000 | 20 | 0.9835 [0.9739, 0.9933] | 1.0142 | 1.0123 [0.9919, 1.0331] |
| SET 1 × 16 | 160,000 | 12 | 0.9908 [0.9756, 1.0063] | 1.0107 | 1.0139 [0.9755, 1.0537] |
| SET 50 × 4 | 800,000 | 20 | 0.9802 [0.9298, 1.0333] | 1.0181 | 1.0134 [0.9408, 1.0915] |
| SET 50 × 64 | 800,000 | 8 | 1.3557 [1.3125, 1.4003] | 0.6952 | 0.6893 [0.6431, 0.7389] |
| SET 50 × 16, `always` | 80,000 | 12 | 1.0057 [0.9772, 1.0350] | 0.9918 | 0.9523 [0.7697, 1.1782] |
| GET 50 × 16 | 1,600,000 | 16 | 1.0116 [0.9870, 1.0367] | 0.9818 | 0.9674 [0.9076, 1.0311] |
| 50/50 GET and SET 50 × 16 | 3,200,000 | 8 | 1.0430 [1.0153, 1.0715] | 0.9379 | 0.9291 [0.8736, 0.9881] |

Unless marked `always`, these runs used `everysec`. Warm-up was 10% of the timed count, except 16,000 commands for `always` and 160,000 for mixed traffic. Mixed pipelines rewrote the original values to make every GET verifiable. In the repeat at 50 clients, median SET p99 fell from 8.22 to 6.97 ms and logical writes fell by about 60%. But at eight clients throughput fell in **30 of 32 pairs** across two series. The first eight-client p95 ratio was 1.0220 [1.0010, 1.0435]; neither eight-client series established a p99 increase. With `always`, fewer writes did not establish an improvement in either throughput or p99. The single high-load result would have missed the trade-off.

Other rejected variants:

- Yielding for every independent multi-log batch raised single-client p99 in all six pairs (ratio 1.1621). Counting all active multi-key pipelines without the size guard raised p99 at depth 4 in 18 of 20 pairs (1.0875). Counting only multi-log waiters and yielding when they outnumbered logs raised it in all eight pairs (1.1257). Sorting waits by log id did not reduce writes in a four-pair pilot. Yielding only after a shard try-lock failed gave a throughput ratio of 0.9938 [0.9629, 1.0257] at 50 × 16.
- At 50 × 16, looking up pending values in the write queue instead of the overlay maps increased logical writes by 11.7% without a clear speedup (1.0085 [0.8772, 1.1594]). Storing batch descriptors by value reduced allocated bytes per SET from 452.6 to 432.9 in separate server profiles, but throughput improved in only five of 12 pairs (1.0423 [0.9756, 1.1135]). Allocation rate is not live memory or client latency.

## Single-key PFCOUNT

For a single HyperLogLog with an invalid cached count, the candidate builds the estimator's histogram directly. It counts nonzero registers while validating sparse runs and reads four dense registers per three bytes. Only unions need the 16,384-byte array of register maxima. No result is written back. Redis can cache a count on read, so these numbers compare **two CasketDB builds**, not CasketDB with Redis.

Measured 2026-12-28 against [4fb856a](https://github.com/acneism/casketdb/commit/4fb856a7e6c56f2c030aae961cbda6691cfdbc6b) on Linux amd64 under WSL2, Ryzen 5 3500U, Go 1.27.5, `-cpu=4`. Each case reads one unchanged key built from `item-0` through `item-(n-1)` before timing. Zero means an existing empty sketch. Each operation checks the exact answer against the register-by-register union path. The direct benchmark includes `DB.View` and the handler. TCP includes a single loopback client, one RESP request and one reply at a time.

| Inputs | Direct µs/op, base → candidate | TCP µs/op, base → candidate | TCP time change |
| ---: | ---: | ---: | ---: |
| 0 | 36.59 → 0.615 | — | — |
| 32 | 37.22 → 1.105 | 65.22 → 30.14 | −53.8% |
| 512 | 41.09 → 6.173 | 73.44 → 36.02 | −51.0% |
| 3,000 | 99.72 → 45.09 | — | — |
| 100,000 | 56.74 → 24.98 | 99.84 → 63.26 | −36.6% |

These are `benchstat` medians of ten process-level means per build, not request percentiles. All eight timing comparisons had p < 0.001. Counts of heap allocations stayed the same. For 100,000 inputs the direct path still allocated 13,800 B/op, mostly for copying the value. Removing the register array saves stack work, not a 16 KiB heap allocation.

To repeat, copy only [pfcount_test.go](../internal/server/pfcount_test.go) into `internal/server` of the baseline. Build each revision with `go test -c -o server.test ./internal/server` and run this in each directory, alternating base/candidate then candidate/base for ten pairs. Save each side's output separately and compare with the [pinned benchstat](#pipeline-benchmark-control).

```bash
./server.test -test.run '^$' -test.bench '^BenchmarkPFCount(TCP)?$' -test.benchtime=150ms -test.cpu=4 -test.benchmem -test.count=1
```

The same runs included local controls. With a pipeline of 16, single-key PFCOUNT took 42.16 → 4.30 µs/command for 32 inputs and 71.66 → 29.70 for 100,000. There was no significant timing change for two-key unions, duplicate PFADD or pipelined GET and SET. The controls are not part of the command above.

### Four-client latency check

A separate loopback check used four client processes and 4,000 sequential requests each after 32 warm-up reads. The read-only cases shared a key. In the mixed case each client started with its own 512-input sketch and sent one PFADD with a new element followed by nine PFCOUNTs per cycle. Both builds used `appendfsync no`, merge disabled. Reply sequences matched. The table reports the median of each run's nearest-rank **PFCOUNT** percentiles across six alternating pairs, in microseconds.

| Workload | p50, base → candidate | p95, base → candidate | p99, base → candidate |
| --- | ---: | ---: | ---: |
| 512 inputs | 319 → 277 | 485 → 435 | 678 → 599 |
| 100,000 inputs | 335 → 297 | 557 → 503 | 810 → 746 |
| Mixed, 90% reads | 318 → 273 | 485 → 449 | 660 → 636 |

The candidate had a lower p99 in six of six dense pairs but only three of six pairs in each other case. The latter two medians do not establish a repeatable tail-latency improvement. These closed-loop measurements include client scheduling and do not model an externally paced production load.

## Comparison with Redis and etcd

Measured on 2026-10-06 under WSL2. The builds were:

- CasketDB at commit `bbe90eb`, after `v0.15.0` and before `1.0.0-rc.1`;
- Redis 7.2.16, built with its default jemalloc;
- etcd 3.7.2.

Clients and servers ran on the same 4-core laptop, so the client takes CPU from the server, and the numbers are lower than a server would give. The ratios say more than the numbers.

How it was measured:

- CasketDB ran with its defaults: four logs and `appendfsync everysec`. Redis ran in three ways: without persistence; with AOF and `appendfsync everysec`, the closest durability; and with AOF plus `io-threads 4`.
- The load came from `redis-benchmark`: 50 connections per process, 3-byte values, keys drawn from a million (`-r 1000000`). Its list, set, hash and sorted-set tests each use one key.
- There were three rounds, with the configurations alternating within each round. Tables give the median of the rounds.
- The ratio columns are the median of the ratios within each round, so they can differ from the quotient of the medians shown.
- Throughput was timed with the monotonic clock. The wall clock under WSL2 jumps by two hours every few seconds, which now and then corrupts the figure that redis-benchmark computes itself. Latencies are redis-benchmark's.

### One client, pipeline of 16

Thousands of commands per second, one `redis-benchmark -P 16` process:

| Command | Redis, no persistence | Redis, AOF everysec | CasketDB | CasketDB / Redis AOF |
| --- | --- | --- | --- | --- |
| SET | 358 | 236 | 344 | 1.21 |
| GET | 409 | 402 | 426 | 1.08 |
| INCR | 404 | 280 | 247 | 0.95 |
| PING | 649 | 625 | 464 | 0.73 |
| MSET of 10 keys | 85 | 55 | 20 | 0.36 |
| LPUSH | 510 | 336 | 130 | 0.39 |
| LPOP | 471 | 310 | 144 | 0.46 |
| SADD | 429 | 251 | 114 | 0.39 |
| SPOP | 438 | 231 | 95 | 0.37 |
| HSET | 383 | 191 | 101 | 0.51 |
| ZADD | 133 | 97 | 27 | 0.24 |
| ZPOPMIN | 418 | 366 | 88 | 0.24 |

### Several clients

Thousands of commands per second, four `redis-benchmark -P 16` processes at once (200 connections):

| Command | Redis, no persistence | Redis, AOF everysec | Redis, AOF and `io-threads 4` | CasketDB |
| --- | --- | --- | --- | --- |
| SET | 282 | 239 | 246 | 260 |
| GET | 334 | 343 | 400 | 475 |

Against Redis with AOF, that is 1.3 times the SETs and 1.5 times the GETs; against Redis with I/O threads, 1.2 and 1.3 times.

### Without pipelining

With one command per round trip and 50 connections, every server here ran at 20–55 thousand commands a second, and the benchmark client was the limit. CasketDB reached 0.65–0.85 of Redis with AOF on strings and 0.4–0.7 on collections.

### Latency

Milliseconds, p50 / p99:

| Load | Redis, AOF everysec | CasketDB |
| --- | --- | --- |
| SET, one client, pipeline of 16 | 2.8 / 9.8 | 1.2 / 8.4 |
| SET, four clients, pipeline of 16 | p99 49 | p99 83 |
| MSET of 10 keys, one client, pipeline of 16 | 13.6 / 30 | 11.9 / 365 |

### A cluster against etcd

Three nodes of each on the same laptop. Both acknowledge a write after the Raft log is fsynced on a majority, and the fsync of the WSL2 virtual disk, about 2.5 ms, keeps the write numbers low for both. etcd was driven by its own `benchmark` tool against the leader, with 8-byte keys and 256-byte values. CasketDB was driven by `redis-benchmark` with 256-byte values, in four processes from 50 clients up.

| Load | etcd | CasketDB | CasketDB / etcd |
| --- | --- | --- | --- |
| Writes, 1 client | 279/s, 3.2 / 8.2 ms | 439/s, 2.1 / 5.2 ms | 1.6 |
| Writes, 50 clients | 2,833/s, 17 / 36 ms | 4,994/s, 9.1 / 19 ms | 1.7 |
| Writes, 500 clients | 6,194/s, 73 / 158 ms | 19,569/s, 22 / 77 ms | 3.1 |
| Reads, serializable / `-raft-reads local`, 500 clients | 17,624/s, 21 / 92 ms | 99,010/s, 2.4 / 13 ms | 5.6 |
| Reads, linearizable, 500 clients | 13,699/s, 28 / 102 ms | 51,724/s, 7.9 / 20 ms | 3.7 |

Latencies are p50 / p99. etcd does more for each write than CasketDB: it keeps every revision of a key for MVCC and watches. The comparison shows what each costs on the same hardware, not that one replaces the other.

### What the numbers show

- Strings on one node keep up with Redis with AOF and pass it when several clients load the node, because CasketDB runs commands on every core.
- Commands on one hot key are 2–4 times slower than Redis. Every command on a key takes the lock of its shard, and a large collection keeps each element in a record of its own, with a log write and an index update. Redis changes memory in place on one thread.
- MSET, and MULTI/EXEC over keys in several logs, commit in two phases while they hold their locks, so under load their tail latency is long. Pipelines of commands that each touch one key skip the two-phase commit, see [how a write reaches disk](persistence.md#how-a-write-reaches-disk).
- Without pipelining, CasketDB serves about three quarters of what Redis does on strings. Its CPU goes to waking a goroutine in Go's network poller for each request, where Redis serves every ready connection in one loop.

### Reproducing

Start the server, then run, for example:

```bash
redis-benchmark -p 6379 -n 2000000 -r 1000000 -c 50 -P 16 -t set,get,incr,lpush,lpop,sadd,spop,hset,zadd,zpopmin,mset
benchmark --endpoints=127.0.0.1:2379 --conns=100 --clients=500 put --key-size=8 --val-size=256 --key-space-size=1000000 --total=200000
```

Run the configurations in alternating rounds and compare within a round: a laptop's speed changes with its temperature by tens of percent.

## Throughput, single node

Thousands of operations per second, 8 threads unless stated otherwise, median of 3 runs, v0.2 → v0.3 → v0.4. v0.3 replaced the global lock with 1024 shards; v0.4 added parallel logs.

| Scenario | Windows | Linux (WSL2) |
| --- | --- | --- |
| 90% GET / 10% SET | 104 → 177 → 395 | 206 → 791 → 1,060 |
| SET, distinct keys, 1 / 4 / 8 logs (v0.4) | 224 / 314 / 272 | 251 / 365 / 240 |
| INCR | 55 → 196 → 205 | 126 → 176 → 186 |
| MSET of two keys in different logs (v0.4) | 104 | 50–160 (high variance) |
| Engine PUT with `appendfsync always`, 128 writers | 59 → 67 → 58 | 19 → 18 → 16 |
| SET over TCP, 8 connections, pipeline of 64 | 121 → 136 → 142 | 127 → 155 → 153 |

Four logs are the best choice on 4 cores: eight add system calls and context switches. With `always`, several logs are slightly slower, because each log fsyncs separately and each fsync covers fewer writes.

v0.6 executes consecutive pipelined writes of one connection as one transaction. SET over TCP with a pipeline of 64, without replication, went from 298k to 472k ops/s on Windows.

## Read latency

Nanoseconds per operation, v0.7 → v0.8. v0.8 serves reads from memory-mapped files and an in-memory copy of the active file instead of a system call per read.

| Scenario | Windows | Linux (WSL2) |
| --- | --- | --- |
| GET, 1 thread | 7,000 → 1,000 | 2,540 → 1,220 |
| GET, 8 threads | 2,250 → 230 | 830 → 380 |
| 90% GET / 10% SET, 8 threads | 2,430 → 700 | 1,130 → 920 |
| GET over TCP, pipelined | 6,620 → 2,800 | 3,800 → 2,490 |

On Windows the `ReadFile` system call took about 70% of a GET, so the gain is larger there than on Linux, where `pread` is cheaper.

## Allocations

v0.9 cut allocations per command, test client included: SET 10 → 6, GET 12 → 7, INCR 9 → 6. Time per operation stayed within noise; the gain is less garbage-collection work.

## Comparing two builds in CI

The following describes the historical shared-runner workflow. For new measurements, use an approved [Azure benchmark VM](#methodology-notes) instead.

The [Benchmarks workflow](../.github/workflows/bench.yml) compares **two CasketDB builds**, not CasketDB and Redis. It benchmarks `bitcask`, `replica` and `server` on one runner for ten rounds by default, alternating which build runs first. Pass a commit, tag or branch as `base`. Identical commits are labeled **A/A**: use them to estimate noise, not speedup.

```bash
gh workflow run bench.yml --ref my-branch -f base=main
gh workflow run bench.yml --ref my-branch -f base=v0.11.1 -f bench=BenchmarkServer -f rounds=20
```

The summary and the `benchmarks` artifact identify both resolved commits, Go versions, the pinned `benchstat` version, filter and round count. The artifact contains `metadata.txt`, `base.txt`, `head.txt` and `benchstat.txt`. Each reported benchmark must have one sample per round on its side, and at least one benchmark must match by package and name across both builds. If these checks fail or `benchstat` fails or produces no output, the workflow stops before writing the summary.

A full run takes about an hour. Short runs can check the workflow but cannot establish a speedup. Review sample counts, confidence intervals and significance in `benchstat`, and confirm surprising changes on the benchmark VM. Shared runners are noisy; do not compare numbers across runs.

### Pipeline benchmark control

[Benchmarks run 52264313711](https://github.com/acneism/casketdb/actions/runs/52264313711) on 2026-12-28 compared [07789b2](https://github.com/acneism/casketdb/commit/07789b2457159d92e4bc900161ae66eb9d4d6567) with [2e73b99](https://github.com/acneism/casketdb/commit/2e73b99f2e80d7258e4c69af01fd91f7004c2aa8). Both revisions already counted partial pipelines correctly. Only the benchmark checks, workflows and documentation changed, not the server. This run checked the measurement process, not performance against Redis.

The Linux amd64 runner reported an AMD EPYC 9V74, `GOMAXPROCS=4` and Go 1.27.5 on both sides. The filter was `^BenchmarkServer(Parallel)?Pipelined(Set|Get|Incr)$`. Ten interleaved rounds yielded 40 samples per build. Times below are the rounded `benchstat` estimates in ns per command. Allocation figures were identical across all samples of each benchmark.

| Pipeline | Base ns/op | Head ns/op | p-value | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| SET | 1,140 ± 3% | 1,142 ± 1% | 0.985 | 713 | 5 |
| GET | 1,090 ± 1% | 1,109 ± 2% | 0.159 | 864 | 10 |
| INCR | 617.7 ± 2% | 620.4 ± 2% | 0.210 | 127 | 5 |
| Parallel SET | 609.8 ± 2% | 603.7 ± 2% | 0.631 | 719 | 5 |

`benchstat` found no significant timing difference for any of the four benchmarks. The downloaded archive matched GitHub's SHA-256 digest (`e9f3dab306b1006ed761f019c7d3958f810bb6d14a34f9486b365aba476255f3`). Reprocessing the raw files reproduced `benchstat.txt` byte for byte. While GitHub retains the artifact, repeat the check from a fresh directory:

```bash
gh run download 52264313711 -R acneism/casketdb -n benchmarks
go run golang.org/x/perf/cmd/benchstat@v0.0.0-20261209194708-331cfee220ce base.txt head.txt > replay.txt
cmp benchstat.txt replay.txt
```

## Methodology notes

Run new CasketDB benchmarks and performance profiles only on an approved Microsoft Azure VM. Keep the historical WSL2 and hosted CI results separate. Moving to a VM removes laptop contention but does not guarantee less noise; see the [first Azure A/A pilot](#azure-getset-aa-pilot).

- Prefer a non-burstable Linux VM. Record region, VM size, CPU model and topology, kernel, disk SKU, host caching and any CPU or disk throttling. For the [GET/SET comparison](#paired-redis-8122-check), reserve four logical CPUs each for the server and client, keeping SMT siblings on the same side. Use the same storage and affinity for both servers.
- Start with an A/A pilot: alternate fresh processes of the same binary under the intended workload. Report paired throughput and p95/p99 variation before fixing the number of A/B pairs. Keep every block, including noisy ones. Do not pool across VM sizes, host changes or storage configurations.
- Count replies, not batches sent. The Go pipelined server benchmarks send only the requested part of the final 64-command buffer, including each parallel worker's tail. After reading the replies, they check the server's processed-command count against `b.N` outside the timed loop, excluding GET warm-up. CI exercises 1, 65 and 129 commands at `-cpu=1,4` under the race detector. A benchmark iteration there is one command; in `BenchmarkWriteBatch16` it is a batch of 16 commands.
- For a release comparison, record both commit IDs, Go and Redis versions, allocator, CPU and thread counts, payload, key space, initial cardinality, clients and pipeline depth. Match persistence policies; keep Redis without persistence separate. Measure hot and distributed keys separately, alternate builds and keep the raw runs. Report completed commands/s and p50, p95, p99 and p99.9 where available. Historical runs cannot supply unrecorded percentiles.
- Fsync time on this machine is bimodal on Windows and varies by 10–30% between runs. Compare two builds with interleaved runs, never runs taken hours apart.
- WSL2 fsyncs a virtual disk, about 2.5 ms per call, so fsync-bound numbers on Linux here are pessimistic compared to a server with NVMe.
- Latency percentiles are only meaningful on Linux: the Windows timer is too coarse.
