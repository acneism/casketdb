package server

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/acneism/casketdb/internal/resp"
)

const writeDepth = 16

func writeBatch(name string, base int) [writeDepth]queued {
	var batch [writeDepth]queued
	for j := range batch {
		i := base + j
		args := [][]byte{[]byte(name), []byte("hot")}
		switch name {
		case "mset":
			args = args[:1]
			for k := range 10 {
				args = append(args, strconv.AppendInt(nil, int64((10*i+k)%1000000), 10), []byte("abc"))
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

func BenchmarkWriteBatch16(b *testing.B) {
	for _, name := range []string{"mset", "lpush", "lpop", "sadd", "spop", "zadd", "zpopmin"} {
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
			seed := map[string]string{"lpop": "lpush", "spop": "sadd", "zpopmin": "zadd"}[name]
			if seed != "" {
				for i := range b.N {
					batch := writeBatch(seed, i*writeDepth)
					run(batch[:])
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for first := 0; first < b.N; {
				b.StopTimer()
				batches := make([][writeDepth]queued, min(256, b.N-first))
				for i := range batches {
					batches[i] = writeBatch(name, (first+i)*writeDepth)
				}
				b.StartTimer()
				for i := range batches {
					run(batches[i][:])
				}
				first += len(batches)
			}
		})
	}
}
