package server

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/bitcask"
)

func BenchmarkServerSetWorkingSet(b *testing.B) {
	if os.Getenv("CASKETDB_BENCH_SET") != "1" {
		b.Skip("set CASKETDB_BENCH_SET=1 to load one million keys")
	}
	seed := setBenchSeed(b)
	for _, tc := range []struct {
		policy         bitcask.SyncPolicy
		clients, depth int
	}{
		{bitcask.SyncEverySec, 1, 16},
		{bitcask.SyncEverySec, 8, 16},
		{bitcask.SyncEverySec, 16, 16},
		{bitcask.SyncEverySec, 50, 1},
		{bitcask.SyncEverySec, 50, 4},
		{bitcask.SyncEverySec, 50, 8},
		{bitcask.SyncEverySec, 50, 16},
		{bitcask.SyncEverySec, 50, 64},
		{bitcask.SyncAlways, 50, 16},
	} {
		name := fmt.Sprintf("%s/clients=%d/pipeline=%d", tc.policy, tc.clients, tc.depth)
		b.Run(name, func(b *testing.B) {
			dir := b.TempDir()
			if err := os.CopyFS(dir, os.DirFS(seed)); err != nil {
				b.Fatal(err)
			}
			srv, db, addr := startServer(b, dir)
			b.Cleanup(func() { stopServer(b, srv, db) })
			db.SetSync(tc.policy)
			benchSetWorkingSet(b, srv, db, addr, tc.clients, tc.depth)
		})
	}
}

func setBenchSeed(b *testing.B) string {
	dir := b.TempDir()
	srv, db, _ := startServer(b, dir)
	defer stopServer(b, srv, db)
	seedBenchStrings(b, db, getKeyspace)
	return dir
}

type setBenchClient struct {
	w        io.Writer
	r        io.Reader
	requests []byte
	latency  []time.Duration
}

var setBenchWidth = len(encode("SET", getBenchKey(0), "abc"))

func setBenchTrace(client, count int, touched []bool) []byte {
	rng := rand.New(rand.NewPCG(71, uint64(100+client)))
	data := make([]byte, 0, count*setBenchWidth)
	for range count {
		id := int((int64(rng.IntN(getKeyspace))*61403 + 421) % getKeyspace)
		touched[id] = true
		v := getBenchValue(^id)
		data = append(data, encode("SET", getBenchKey(id), string(v[:]))...)
	}
	return data
}

func (c *setBenchClient) send(depth int, latency []time.Duration) error {
	var reply [5]byte
	for len(latency) > 0 {
		n := min(depth, len(latency))
		size := n * setBenchWidth
		start := time.Now()
		written, err := c.w.Write(c.requests[:size])
		if err != nil {
			return err
		}
		if written != size {
			return io.ErrShortWrite
		}
		c.requests = c.requests[size:]
		for i := range n {
			if _, err := io.ReadFull(c.r, reply[:]); err != nil {
				return err
			}
			latency[i] = time.Since(start)
			if string(reply[:]) != "+OK\r\n" {
				return fmt.Errorf("unexpected SET reply %q", reply)
			}
		}
		latency = latency[n:]
	}
	return nil
}

func TestSetBenchPipeline(t *testing.T) {
	const depth = 4
	touched := make([]bool, getKeyspace)
	trace := setBenchTrace(0, 10, touched)
	if len(trace) != 10*setBenchWidth || !bytes.Equal(trace, setBenchTrace(0, 10, touched)) {
		t.Fatal("SET trace changed width or did not replay")
	}
	var sent bytes.Buffer
	acks := bytes.Repeat([]byte("+OK\r\n"), 9)
	c := setBenchClient{w: &sent, r: bytes.NewReader(append(acks, "-ERR\r\n"...)), requests: trace}
	if err := c.send(depth, make([]time.Duration, depth)); err != nil {
		t.Fatal(err)
	}
	samples := []time.Duration{-1, -1, -1, -1, -1}
	if err := c.send(depth, samples); err != nil {
		t.Fatal(err)
	}
	if slices.Min(samples) < 0 || !bytes.Equal(sent.Bytes(), trace[:9*setBenchWidth]) {
		t.Fatal("incomplete SET trace or missing latency sample")
	}
	if err := c.send(depth, samples[:1]); err == nil {
		t.Fatal("accepted a failed SET")
	}
	c.r, c.requests = bytes.NewBufferString("+OK"), trace
	if err := c.send(depth, samples[:1]); err == nil {
		t.Fatal("accepted a truncated SET reply")
	}
}

func benchSetWorkingSet(b *testing.B, srv *Server, db *bitcask.DB, addr string, clients, depth int) {
	clients = min(clients, b.N)
	warm := max(1, b.N/(10*clients*depth)) * depth
	workers := make([]setBenchClient, clients)
	touched := make([]bool, getKeyspace)
	latency := make([]time.Duration, b.N)
	remaining := latency
	for i := range workers {
		n := b.N / clients
		if i < b.N%clients {
			n++
		}
		c := &workers[i]
		c.requests = setBenchTrace(i, warm+n, touched)
		c.latency, remaining = remaining[:n], remaining[n:]
	}
	for i := range workers {
		workers[i].w, workers[i].r = benchConn(b, addr)
	}
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(clients)
	for i := range workers {
		c := &workers[i]
		done.Go(func() {
			err := c.send(depth, make([]time.Duration, warm))
			ready.Done()
			if err != nil {
				b.Errorf("client %d warm-up: %v", i, err)
				return
			}
			<-start
			if err := c.send(depth, c.latency); err != nil {
				b.Errorf("client %d: %v", i, err)
			}
		})
	}
	ready.Wait()
	before := db.Stats()
	checkPipelineCount(b, srv)
	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	done.Wait()
	b.StopTimer()
	if b.Failed() {
		return
	}
	after := db.Stats()
	if before.Logs != 4 || before.Keys != getKeyspace || after.Keys != before.Keys || after.LiveBytes != before.LiveBytes ||
		after.Writes <= before.Writes || after.Merges != before.Merges || (db.Options().Sync == bitcask.SyncAlways && after.Fsyncs <= before.Fsyncs) {
		b.Fatalf("unexpected SET stats: before %+v, after %+v", before, after)
	}
	checkSetBenchValues(b, db, touched)
	slices.Sort(latency)
	for _, p := range []int{95, 99} {
		rank := (int64(p)*int64(b.N) + 99) / 100
		b.ReportMetric(float64(latency[rank-1])/float64(time.Millisecond), fmt.Sprintf("p%d-ms", p))
	}
	b.ReportMetric(float64(after.Writes-before.Writes)/float64(b.N), "writes/op")
	b.ReportMetric(float64(after.Fsyncs-before.Fsyncs)/float64(b.N), "fsyncs/op")
}

func checkSetBenchValues(b *testing.B, db *bitcask.DB, touched []bool) {
	b.Helper()
	for id, updated := range touched {
		if !updated {
			continue
		}
		got, ok, err := db.GetString(getBenchKey(id))
		want := getBenchValue(^id)
		if err != nil || !ok || !bytes.Equal(got, want[:]) {
			b.Fatalf("key %d: got %x, %t, %v; want %x", id, got, ok, err, want)
		}
	}
}
