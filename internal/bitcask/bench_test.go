package bitcask

import (
	"bytes"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

const benchKeys = 100000

func benchDB(b *testing.B, policy SyncPolicy, logs int) *DB {
	b.Helper()
	o := DefaultOptions()
	o.Sync = policy
	o.MergeInterval = 0
	o.Logs = logs
	db, err := Open(b.TempDir(), o)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

func benchPut(b *testing.B, db *DB, key string, value []byte) {
	if err := write(db, key, value, 0); err != nil {
		b.Fatal(err)
	}
}

func benchParallelPuts(b *testing.B, db *DB) {
	value := bytes.Repeat([]byte("v"), 100)
	var n atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := write(db, "key:"+strconv.FormatInt(n.Add(1)%benchKeys, 10), value, 0); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkPut(b *testing.B) {
	db := benchDB(b, SyncNo, 0)
	value := bytes.Repeat([]byte("v"), 100)
	b.SetBytes(int64(len(value)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchPut(b, db, "key:"+strconv.Itoa(i%benchKeys), value)
	}
}

func BenchmarkPutSyncAlways(b *testing.B) {
	db := benchDB(b, SyncAlways, 0)
	value := bytes.Repeat([]byte("v"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchPut(b, db, "key:"+strconv.Itoa(i%benchKeys), value)
	}
}

func BenchmarkPutSyncAlwaysParallel(b *testing.B) {
	db := benchDB(b, SyncAlways, 0)
	b.SetParallelism(16)
	benchParallelPuts(b, db)
}

func BenchmarkPutParallel(b *testing.B) {
	for _, logs := range []int{1, 4, 8} {
		b.Run("logs="+strconv.Itoa(logs), func(b *testing.B) {
			benchParallelPuts(b, benchDB(b, SyncNo, logs))
		})
	}
}

func BenchmarkStage(b *testing.B) {
	db := &DB{opts: DefaultOptions(), kd: newKeydir()}
	for _, n := range []int{1, 8, 15, 16, 17, 32, 64, 160, 512} {
		b.Run("writes="+strconv.Itoa(n), func(b *testing.B) {
			b.Run("unique", func(b *testing.B) { benchStage(b, db, n, n) })
			b.Run("repeat1", func(b *testing.B) { benchStage(b, db, n, 1) })
			if n > 16 {
				b.Run("repeat16", func(b *testing.B) { benchStage(b, db, n, 16) })
			}
		})
	}
}

func benchStage(b *testing.B, db *DB, writes, distinct int) {
	keys := make([]string, writes)
	for i := range keys {
		keys[i] = strings.Clone(strconv.Itoa(i % distinct))
	}
	op := pendingOp{value: []byte("abc")}
	probe := db.begin(Keys(keys...), true)
	hint := probe.keyHint
	growths := 0
	for _, key := range keys {
		before := cap(probe.pending.list)
		probe.stage(key, op)
		if before != 0 && cap(probe.pending.list) > before {
			growths++
		}
	}
	probe.release()

	b.ReportAllocs()
	var tx Tx
	for b.Loop() {
		tx = Tx{writable: true, keyHint: hint}
		for _, key := range keys {
			tx.stage(key, op)
		}
	}
	if got := len(tx.pending.list); got != distinct {
		b.Fatalf("staged %d distinct keys, want %d", got, distinct)
	}
	indexed := 0
	if tx.pending.index != nil {
		indexed = 1
	}
	b.ReportMetric(float64(hint), "keyHint/op")
	b.ReportMetric(float64(len(tx.pending.list)), "unique/op")
	b.ReportMetric(float64(cap(tx.pending.list)), "list-cap/op")
	b.ReportMetric(float64(growths), "list-grows/op")
	b.ReportMetric(float64(indexed), "indexed/op")
}

func BenchmarkCrossLogPairParallel(b *testing.B) {
	db := benchDB(b, SyncNo, 0)
	value := bytes.Repeat([]byte("v"), 100)
	var n atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := n.Add(1)
			k1 := "a:" + strconv.FormatInt(i%benchKeys, 10)
			k2 := "b:" + strconv.FormatInt((i*7)%benchKeys, 10)
			err := db.Update(Keys(k1, k2), func(tx *Tx) error {
				tx.Put(k1, value, 0)
				tx.Put(k2, value, 0)
				return nil
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMixedParallel(b *testing.B) {
	db := loadedDB(b)
	value := bytes.Repeat([]byte("w"), 100)
	var seed atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		rng := rand.New(rand.NewPCG(seed.Add(1), 11))
		for pb.Next() {
			key := "key:" + strconv.Itoa(rng.IntN(benchKeys))
			var err error
			if rng.IntN(10) == 0 {
				err = write(db, key, value, 0)
			} else {
				err = db.View(Keys(key), func(tx *Tx) error {
					_, _, err := tx.Get(key)
					return err
				})
			}
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkIncrParallel(b *testing.B) {
	db := benchDB(b, SyncNo, 0)
	var n atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := "counter:" + strconv.FormatInt(n.Add(1)%1000, 10)
			err := db.Update(Keys(key), func(tx *Tx) error {
				v, _, err := tx.Get(key)
				if err != nil {
					return err
				}
				x, _ := strconv.Atoi(string(v))
				tx.Put(key, strconv.AppendInt(nil, int64(x+1), 10), 0)
				return nil
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func loadedDB(b *testing.B) *DB {
	b.Helper()
	db := benchDB(b, SyncNo, 0)
	value := bytes.Repeat([]byte("v"), 100)
	for i := range benchKeys {
		benchPut(b, db, "key:"+strconv.Itoa(i), value)
	}
	return db
}

func BenchmarkGet(b *testing.B) {
	db := loadedDB(b)
	rng := rand.New(rand.NewPCG(1, 2))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := "key:" + strconv.Itoa(rng.IntN(benchKeys))
		err := db.View(Keys(key), func(tx *Tx) error {
			_, _, err := tx.Get(key)
			return err
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetParallel(b *testing.B) {
	db := loadedDB(b)
	var seed atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		rng := rand.New(rand.NewPCG(seed.Add(1), 7))
		for pb.Next() {
			key := "key:" + strconv.Itoa(rng.IntN(benchKeys))
			err := db.View(Keys(key), func(tx *Tx) error {
				_, _, err := tx.Get(key)
				return err
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMerge(b *testing.B) {
	db := loadedDB(b)
	value := bytes.Repeat([]byte("w"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		for k := 0; k < benchKeys; k += 2 {
			benchPut(b, db, "key:"+strconv.Itoa(k), value)
		}
		b.StartTimer()
		if err := db.Merge(); err != nil {
			b.Fatal(err)
		}
	}
}
