package bitcask

import (
	"bytes"
	"fmt"
	"maps"
	"strconv"
	"sync/atomic"
	"testing"
)

const (
	pairLogs      = 4
	pairsPerShard = 2
	pairCount     = numShards * pairsPerShard
)

type atomicPair struct {
	a, b  string
	scope Scope
}

func atomicPairKeys(tb testing.TB, prefix byte) [numShards][pairsPerShard]string {
	tb.Helper()
	var keys [numShards][pairsPerShard]string
	var sizes [numShards]int
	remaining := pairCount
	for i := 0; i < 100_000 && remaining > 0; i++ {
		key := fmt.Sprintf("%c:%08d", prefix, i)
		s := shardIndex(key)
		if sizes[s] < pairsPerShard {
			keys[s][sizes[s]] = key
			sizes[s]++
			remaining--
		}
	}
	if remaining != 0 {
		tb.Fatalf("missing %d keys for prefix %c after 100000 candidates", remaining, prefix)
	}
	return keys
}

func atomicPairs(tb testing.TB, db *DB, cross bool) []atomicPair {
	tb.Helper()
	if n := len(db.groups); n != pairLogs {
		tb.Fatalf("logs = %d, want %d", n, pairLogs)
	}
	offset := pairLogs
	if cross {
		offset = 1
	}
	a, b := atomicPairKeys(tb, 'a'), atomicPairKeys(tb, 'b')
	pairs := make([]atomicPair, 0, pairCount)
	var routes [pairLogs][pairLogs]int
	for s := range a {
		for j, k1 := range a[s] {
			k2 := b[(s+offset)%numShards][j]
			from, to := db.groupOfKey(k1), db.groupOfKey(k2)
			if shardIndex(k1) == shardIndex(k2) || (from != to) != cross {
				tb.Fatalf("%q -> %q: logs %d -> %d, want distinct shards and cross=%t", k1, k2, from.id, to.id, cross)
			}
			routes[from.id][to.id]++
			pairs = append(pairs, atomicPair{k1, k2, Keys(k1, k2)})
		}
	}
	for from := range routes {
		to := (from + offset) % pairLogs
		if got, want := routes[from][to], pairCount/pairLogs; got != want {
			tb.Fatalf("logs %d -> %d: %d pairs, want %d", from, to, got, want)
		}
	}
	return pairs
}

func TestAtomicPairRoutes(t *testing.T) {
	db := openCleanup(t, t.TempDir(), multiOptions(pairLogs))
	keys := func(cross bool, offset int) map[string]bool {
		t.Helper()
		seen := make(map[string]bool, 2*pairCount)
		var counts [numShards]int
		for _, p := range atomicPairs(t, db, cross) {
			if len(p.a) != 10 || len(p.b) != 10 || p.a[:2] != "a:" || p.b[:2] != "b:" {
				t.Fatalf("unexpected keys %q, %q", p.a, p.b)
			}
			s, dest := shardIndex(p.a), shardIndex(p.b)
			if dest != (s+offset)%numShards {
				t.Fatalf("shards %d -> %d, want offset %d", s, dest, offset)
			}
			counts[s]++
			seen[p.a], seen[p.b] = true, true
		}
		for s, n := range counts {
			if n != pairsPerShard {
				t.Fatalf("shard %d: %d pairs, want %d", s, n, pairsPerShard)
			}
		}
		if len(seen) != 2*pairCount {
			t.Fatalf("distinct keys = %d, want %d", len(seen), 2*pairCount)
		}
		return seen
	}
	if !maps.Equal(keys(false, 4), keys(true, 1)) {
		t.Fatal("same-log and cross-log key sets differ")
	}
}

func TestHistoricalPairRoutes(t *testing.T) {
	db := openCleanup(t, t.TempDir(), multiOptions(0))
	var same, cross, sameShard int
	for i := int64(1); i <= benchKeys; i++ {
		a := "a:" + strconv.FormatInt(i%benchKeys, 10)
		b := "b:" + strconv.FormatInt((i*7)%benchKeys, 10)
		if db.groupOfKey(a) == db.groupOfKey(b) {
			same++
		} else {
			cross++
		}
		if shardIndex(a) == shardIndex(b) {
			sameShard++
		}
	}
	t.Logf("logs=%d cross=%d same=%d same_distinct_shards=%d same_shard=%d", len(db.groups), cross, same, same-sameShard, sameShard)
	if cross == 0 || same == 0 {
		t.Fatal("expected a mix of same-log and cross-log pairs")
	}
}

func BenchmarkAtomicPairs(b *testing.B) {
	for _, policy := range []SyncPolicy{SyncNo, SyncAlways} {
		for _, mode := range []string{"serial", "parallel"} {
			for _, route := range []string{"same-log", "cross-log"} {
				b.Run(policy.String()+"/"+mode+"/"+route, func(b *testing.B) {
					db := benchDB(b, policy, pairLogs)
					pairs := atomicPairs(b, db, route == "cross-log")
					benchAtomicPairs(b, db, pairs, mode == "parallel")
				})
			}
		}
	}
}

func benchAtomicPairs(b *testing.B, db *DB, pairs []atomicPair, parallel bool) {
	seed := bytes.Repeat([]byte("s"), 100)
	value := bytes.Repeat([]byte("v"), 100)
	if err := db.Update(All(), func(tx *Tx) error {
		for _, p := range pairs {
			tx.Put(p.a, seed, 0)
			tx.Put(p.b, seed, 0)
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	before := db.Stats()
	if before.Keys != 2*pairCount {
		b.Fatalf("prefill keys = %d, want %d", before.Keys, 2*pairCount)
	}
	run := func(i int) error {
		p := &pairs[i%len(pairs)]
		return db.Update(p.scope, func(tx *Tx) error {
			tx.Put(p.a, value, 0)
			tx.Put(p.b, value, 0)
			return nil
		})
	}
	var n atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	if parallel {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := run(int(n.Add(1) - 1)); err != nil {
					b.Error(err)
					return
				}
			}
		})
	} else {
		for i := range b.N {
			if err := run(i); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	if parallel && n.Load() != int64(b.N) {
		b.Fatalf("parallel iterations = %d, want %d", n.Load(), b.N)
	}
	after := db.Stats()
	if after.Keys != before.Keys {
		b.Fatalf("final keys = %d, want %d", after.Keys, before.Keys)
	}
	b.ReportMetric(float64(after.Fsyncs-before.Fsyncs)/float64(b.N), "fsyncs/op")
}
