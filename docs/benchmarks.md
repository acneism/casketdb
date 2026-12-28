# Benchmarks

The local measurements used one AMD Ryzen 5 3500U laptop (4 cores, 8 threads) running Windows 10 and Linux under WSL2. The write measurements, the earlier Redis and etcd comparison and the [GitHub Actions control](#pipeline-benchmark-control) are separate experiments.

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

### External GET and SET audit

The external CDB-P07 audit used its author's unpublished P06 direct-read patch on `671f32d` as the baseline, **not** the release branch or the implementation measured above. Recomputing its eight blocks gave baseline / Redis 7.2.16 throughput ratios of 0.997 [0.889, 1.118] for GET and 0.734 [0.657, 0.820] for SET; p99 ratios were 1.977 and 2.140. The specialized SET batch and mixed-profile PGO builds gave SET ratios of 1.004 and 1.002 against that baseline. On six further blocks starting from identical files, neither candidate's GET or SET interval excluded 1. Neither change was adopted. The audit and the local controls do not establish a 10% lead over Redis.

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

The [Benchmarks workflow](../.github/workflows/bench.yml) compares **two CasketDB builds**, not CasketDB and Redis. It benchmarks `bitcask`, `replica` and `server` on one runner for ten rounds by default, alternating which build runs first. Pass a commit, tag or branch as `base`. Identical commits are labeled **A/A**: use them to estimate noise, not speedup.

```bash
gh workflow run bench.yml --ref my-branch -f base=main
gh workflow run bench.yml --ref my-branch -f base=v0.11.1 -f bench=BenchmarkServer -f rounds=20
```

The summary and the `benchmarks` artifact identify both resolved commits, Go versions, the pinned `benchstat` version, filter and round count. The artifact contains `metadata.txt`, `base.txt`, `head.txt` and `benchstat.txt`. Each reported benchmark must have one sample per round on its side, and at least one benchmark must match by package and name across both builds. If these checks fail or `benchstat` fails or produces no output, the workflow stops before writing the summary.

A full run takes about an hour. Short runs can check the workflow but cannot establish a speedup. Review sample counts, confidence intervals and significance in `benchstat`, and confirm surprising changes locally. Shared runners are noisy; do not compare numbers across runs.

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

- Count replies, not batches sent. The Go pipelined server benchmarks send only the requested part of the final 64-command buffer, including each parallel worker's tail. After reading the replies, they check the server's processed-command count against `b.N` outside the timed loop, excluding GET warm-up. CI exercises 1, 65 and 129 commands at `-cpu=1,4` under the race detector. A benchmark iteration there is one command; in `BenchmarkWriteBatch16` it is a batch of 16 commands.
- For a release comparison, record both commit IDs, Go and Redis versions, allocator, CPU and thread counts, payload, key space, initial cardinality, clients and pipeline depth. Match persistence policies; keep Redis without persistence separate. Measure hot and distributed keys separately, alternate builds and keep the raw runs. Report completed commands/s and p50, p95, p99 and p99.9 where available. Historical runs cannot supply unrecorded percentiles.
- Fsync time on this machine is bimodal on Windows and varies by 10–30% between runs. Compare two builds with interleaved runs, never runs taken hours apart.
- WSL2 fsyncs a virtual disk, about 2.5 ms per call, so fsync-bound numbers on Linux here are pessimistic compared to a server with NVMe.
- Latency percentiles are only meaningful on Linux: the Windows timer is too coarse.
