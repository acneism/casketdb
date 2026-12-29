package server

import (
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"

	"github.com/acneism/casketdb/internal/bitcask"
)

const getKeyspace = 1_000_000

func getBenchKey(i int) string {
	return "k:" + strconv.Itoa(10_000_000+i)
}

func getBenchValue(i int) [3]byte {
	return [3]byte{byte(i), byte(i >> 8), byte(i >> 16)}
}

func seedBenchStrings(t testing.TB, db *bitcask.DB, count int) {
	t.Helper()
	keys := make([]string, 1000)
	for first := 0; first < count; first += len(keys) {
		keys = keys[:min(len(keys), count-first)]
		for i := range keys {
			keys[i] = getBenchKey(first + i)
		}
		if err := db.Update(bitcask.Keys(keys...).Independent(), func(tx *bitcask.Tx) error {
			for i, key := range keys {
				v := getBenchValue(first + i)
				tx.Put(key, v[:], 0)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if n := db.Len(); n != count {
		t.Fatalf("loaded %d keys, want %d", n, count)
	}
}

func BenchmarkServerGetWorkingSet(b *testing.B) {
	if os.Getenv("CASKETDB_BENCH_GET") != "1" {
		b.Skip("set CASKETDB_BENCH_GET=1 to load one million keys")
	}
	srv, db, addr := startServer(b, b.TempDir())
	b.Cleanup(func() { stopServer(b, srv, db) })
	seedBenchStrings(b, db, getKeyspace)
	for _, size := range []int{64, 10_000, getKeyspace} {
		for _, depth := range []int{1, 16, 64} {
			b.Run(fmt.Sprintf("keys=%d/pipeline=%d", size, depth), func(b *testing.B) {
				benchGetWorkingSet(b, srv, addr, size, depth)
			})
		}
	}
}

func benchGetWorkingSet(b *testing.B, srv *Server, addr string, size, depth int) {
	conn, r := benchConn(b, addr)
	checkPipelineCount(b, srv)
	rng := rand.New(rand.NewPCG(71, 100))
	const block = 4096
	width := len(encode("GET", getBenchKey(0)))
	requests := make([]byte, 0, block*width)
	var want [block][3]byte
	var reply [5]byte
	b.ReportAllocs()
	b.ResetTimer()
	for done := 0; done < b.N; {
		b.StopTimer()
		n := min(block, b.N-done)
		requests = requests[:0]
		for i := range n {
			id := int((int64(rng.IntN(size))*61403 + 421) % getKeyspace)
			requests = append(requests, encode("GET", getBenchKey(id))...)
			want[i] = getBenchValue(id)
		}
		b.StartTimer()
		for lo := 0; lo < n; lo += depth {
			hi := min(lo+depth, n)
			if _, err := conn.Write(requests[lo*width : hi*width]); err != nil {
				b.Fatal(err)
			}
			for i := lo; i < hi; i++ {
				line, err := r.ReadSlice('\n')
				if err != nil || string(line) != "$3\r\n" {
					b.Fatalf("GET %d: header %q, %v", done+i, line, err)
				}
				if _, err := io.ReadFull(r, reply[:]); err != nil {
					b.Fatal(err)
				}
				if [3]byte(reply[:3]) != want[i] || string(reply[3:]) != "\r\n" {
					b.Fatalf("GET %d: reply %q, want %q followed by CRLF", done+i, reply, want[i])
				}
			}
		}
		done += n
	}
}
