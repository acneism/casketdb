// Compiled as part of internal/bitcask only by the settrace overlay.
package bitcask

import (
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"
)

var activeTrace atomic.Pointer[setTrace]

type setTrace struct {
	db                     *DB
	width, shards          [65]atomic.Int64
	fan                    [5]atomic.Int64
	writes, drained, parts [4]atomic.Int64
	acquire, hold, wait    atomic.Int64
}

func TraceStart(db *DB) {
	if len(db.groups) != 4 || !activeTrace.CompareAndSwap(nil, &setTrace{db: db}) {
		panic("SET tracing requires one four-log benchmark")
	}
}

func currentTrace(db *DB) *setTrace {
	if t := activeTrace.Load(); t != nil && t.db == db {
		return t
	}
	return nil
}

func TraceWidth(db *DB, n int) {
	if t := currentTrace(db); t != nil {
		t.width[n].Add(1)
	}
}

func (t *setTrace) drain(log, entries int) {
	t.writes[log].Add(1)
	t.drained[log].Add(int64(entries))
}

type setSpan struct {
	start, acquired time.Time
	shards          int
}

func (s *setSpan) wrap(fn func(*Tx) error) func(*Tx) error {
	s.start = time.Now()
	return func(tx *Tx) error {
		s.acquired = time.Now()
		s.shards = len(tx.shards)
		return fn(tx)
	}
}

func (t *setTrace) await(s setSpan, waits []waitPoint) error {
	released := time.Now()
	if err := t.db.await(waits); err != nil {
		return err
	}
	t.wait.Add(time.Since(released).Nanoseconds())
	t.acquire.Add(s.acquired.Sub(s.start).Nanoseconds())
	t.hold.Add(released.Sub(s.acquired).Nanoseconds())
	t.shards[s.shards].Add(1)
	t.fan[len(waits)].Add(1)
	for _, w := range waits {
		t.parts[w.g.id].Add(1)
	}
	return nil
}

func histogram(a []atomic.Int64) (map[int]int64, int64, int64) {
	m := make(map[int]int64)
	var count, sum int64
	for i := range a {
		if v := a[i].Load(); v > 0 {
			m[i] = v
			count += v
			sum += int64(i) * v
		}
	}
	return m, count, sum
}

func TraceFinish(db *DB, n, depth, clients int, writes int64) string {
	t := activeTrace.Swap(nil)
	if t == nil || t.db != db {
		panic("wrong SET trace target")
	}
	width, batches, commands := histogram(t.width[:])
	shards, txs, locked := histogram(t.shards[:])
	fan, completions, waits := histogram(t.fan[:])
	byLog, calls, _ := histogram(t.writes[:])
	parts, reservations, _ := histogram(t.parts[:])
	for i := range t.parts {
		if t.parts[i].Load() != t.drained[i].Load() {
			panic(fmt.Sprintf("log %d: reservations differ from drained entries", i))
		}
	}
	if commands != int64(n) || batches == 0 || batches != txs || batches != completions ||
		width[0]+shards[0]+fan[0] != 0 || waits != reservations || waits > locked || locked > commands ||
		calls != writes || calls > reservations || (depth == 1 && width[1] != commands) {
		panic(fmt.Sprintf("inconsistent SET trace: n=%d writes=%d width=%v shards=%v fan=%v writes/log=%v parts=%v", n, writes, width, shards, fan, byLog, parts))
	}
	us := func(x *atomic.Int64) float64 { return float64(x.Load()) / 1000 / float64(batches) }
	data, err := json.Marshal(map[string]any{
		"n": n, "depth": depth, "clients": clients, "batches": batches,
		"width": width, "shards": shards, "fan": fan, "writes": byLog, "parts": parts,
		"wr_op": float64(calls) / float64(commands), "acq": us(&t.acquire), "hold": us(&t.hold), "await": us(&t.wait),
	})
	if err != nil {
		panic(err)
	}
	return string(data)
}
