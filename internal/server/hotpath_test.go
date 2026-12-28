package server

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/acneism/casketdb/internal/resp"
)

const (
	writeDepth    = 16
	msetPairs     = 10
	msetBatchKeys = writeDepth * msetPairs
	msetKeyspace  = 1_000_000
)

type writeTrace struct {
	command string
	hot     bool
	order   []int
}

func newWriteTrace(name string) writeTrace {
	switch name {
	case "mset-hot160":
		return writeTrace{command: "mset", hot: true}
	case "mset-fixed-hot160", "mset-fixed-random":
		return writeTrace{command: "mset", hot: name == "mset-fixed-hot160", order: rand.New(rand.NewPCG(1, 2)).Perm(msetKeyspace)}
	default:
		return writeTrace{command: name}
	}
}

func (trace writeTrace) batch(index int) [writeDepth]queued {
	if trace.hot {
		index = 0
	}
	name := trace.command
	var batch [writeDepth]queued
	for j := range batch {
		i := index*writeDepth + j
		args := [][]byte{[]byte(name), []byte("hot")}
		switch name {
		case "mset":
			args = args[:1]
			for k := range msetPairs {
				key := (msetPairs*i + k) % msetKeyspace
				if trace.order != nil {
					key = trace.order[key]
				}
				args = append(args, strconv.AppendInt(nil, int64(key), 10), []byte("abc"))
			}
		case "lpush":
			args = append(args, []byte("abc"))
		case "sadd":
			args = append(args, strconv.AppendInt(nil, int64(i), 10))
		case "zadd":
			args = append(args, strconv.AppendInt(nil, int64(i)*7919%1000003, 10), strconv.AppendInt(nil, int64(i), 10))
		}
		batch[j] = queued{cmd: commands[name], args: args}
	}
	return batch
}

func TestMSetWriteTraces(t *testing.T) {
	keys := func(trace writeTrace, index int) []int {
		t.Helper()
		batch := trace.batch(index)
		var result []int
		for i := range batch {
			args := batch[i].args
			if batch[i].cmd.name != "mset" || len(args) != 1+2*msetPairs || string(args[0]) != "mset" {
				t.Fatalf("invalid MSET: %q", args)
			}
			for j := 1; j < len(args); j += 2 {
				key, err := strconv.Atoi(string(args[j]))
				if err != nil || key < 0 || key >= msetKeyspace || string(args[j+1]) != "abc" {
					t.Fatalf("invalid pair: %q", args[j:j+2])
				}
				result = append(result, key)
			}
		}
		return result
	}
	for _, pair := range [][2]string{{"mset", "mset-hot160"}, {"mset-fixed-random", "mset-fixed-hot160"}} {
		wide, hot := newWriteTrace(pair[0]), newWriteTrace(pair[1])
		first := keys(wide, 0)
		if !slices.Equal(first, keys(hot, 0)) || !slices.Equal(first, keys(hot, 256)) {
			t.Fatalf("%s did not repeat the first %s batch", pair[1], pair[0])
		}
		if !slices.Equal(first, keys(wide, msetKeyspace/msetBatchKeys)) {
			t.Fatalf("%s did not wrap after a full pass", pair[0])
		}
		seen := make(map[int]bool)
		for _, key := range append(first, keys(wide, 1)...) {
			if seen[key] {
				t.Fatalf("%s repeated key %d in the first two batches", pair[0], key)
			}
			seen[key] = true
		}
	}
}

func BenchmarkWriteBatch16(b *testing.B) {
	for _, name := range []string{"mset", "mset-hot160", "mset-fixed-hot160", "mset-fixed-random", "lpush", "lpop", "sadd", "spop", "zadd", "zpopmin"} {
		b.Run(name, func(b *testing.B) {
			srv, db, _ := startServer(b, b.TempDir())
			b.Cleanup(func() { stopServer(b, srv, db) })
			var buf bytes.Buffer
			c := &client{w: resp.NewWriter(&buf), user: srv.autoUser()}
			run := func(batch []queued) {
				buf.Reset()
				srv.runBatch(c, batch)
				if err := c.w.Flush(); err != nil {
					b.Fatal(err)
				}
				out := buf.Bytes()
				lines := writeDepth
				switch batch[0].cmd.name {
				case "lpop", "spop":
					lines *= 2
				case "zpopmin":
					lines *= 5
				}
				if bytes.Count(out, []byte{'\n'}) != lines || out[0] == '-' || bytes.Contains(out, []byte("\n-")) {
					b.Fatalf("unexpected %s replies: %q", batch[0].cmd.name, out)
				}
			}
			trace := newWriteTrace(name)
			checkKeyspace := func() {
				if n := db.Len(); n != msetKeyspace {
					b.Fatalf("got %d keys, want %d", n, msetKeyspace)
				}
			}
			if trace.order != nil {
				seed := newWriteTrace("mset")
				for i := range msetKeyspace / msetBatchKeys {
					batch := seed.batch(i)
					run(batch[:])
				}
				checkKeyspace()
			}
			seed := map[string]string{"lpop": "lpush", "spop": "sadd", "zpopmin": "zadd"}[name]
			if seed != "" {
				fill := newWriteTrace(seed)
				for i := range b.N {
					batch := fill.batch(i)
					run(batch[:])
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for first := 0; first < b.N; {
				b.StopTimer()
				batches := make([][writeDepth]queued, min(256, b.N-first))
				for i := range batches {
					batches[i] = trace.batch(first + i)
				}
				b.StartTimer()
				for i := range batches {
					run(batches[i][:])
				}
				first += len(batches)
			}
			b.StopTimer()
			if trace.order != nil {
				checkKeyspace()
			}
		})
	}
}
