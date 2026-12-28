package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
	"testing"

	"github.com/acneism/casketdb/internal/bitcask"
)

func pfCountFixture(t testing.TB, n int) ([]byte, int64) {
	t.Helper()
	h := newHLL()
	for i := range n {
		var result int
		h, result = hllAdd(h, fmt.Appendf(nil, "item-%d", i))
		if result < 0 {
			t.Fatalf("invalid HLL after item %d", i)
		}
	}
	h[15] |= 0x80
	var regs [hllRegisters]uint8
	if !mergeHLL(&regs, h) {
		t.Fatalf("invalid HLL with %d inputs", n)
	}
	return h, hllCount(&regs)
}

func TestPFCountReadOnly(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	for _, n := range []int{0, 1, 2, 32, 128, 512, 1000, 1500, 2000, 3000, 10000, 100000} {
		h, want := pfCountFixture(t, n)
		c.expect(status("OK"), "SET", "h", string(h), "PX", "60000")
		writes := db.Stats().Writes
		c.expect(want, "PFCOUNT", "h")
		c.expect(want, "PFCOUNT", "h", "missing")
		c.expect(want, "PFCOUNT", "h", "h")
		c.expect(string(h), "GET", "h")
		c.expect(int64(60000), "PTTL", "h")
		if db.Stats().Writes != writes {
			t.Fatalf("PFCOUNT wrote to the log for %d inputs", n)
		}
	}
}

func TestPFCountCachedValue(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	const cached int64 = 1<<40 + 17
	for _, n := range []int{32, 3000} {
		h, want := pfCountFixture(t, n)
		binary.LittleEndian.PutUint64(h[8:hllHeader], uint64(cached))
		c.expect(status("OK"), "SET", "h", string(h))
		c.expect(cached, "PFCOUNT", "h")
		c.expect(want, "PFCOUNT", "h", "missing")
		c.expect(int64(0), "PFADD", "h", "item-0", "item-0")
		c.expect(cached, "PFCOUNT", "h")
		c.expect(string(h), "GET", "h")
	}
}

func benchPFCount(b *testing.B, n int) (*bitcask.DB, string, int64) {
	b.Helper()
	srv, db, addr := startServer(b, b.TempDir())
	b.Cleanup(func() { stopServer(b, srv, db) })
	h, want := pfCountFixture(b, n)
	if err := db.Update(bitcask.Keys("h"), func(tx *bitcask.Tx) error {
		tx.Put("h", h, 0)
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	return db, addr, want
}

func BenchmarkPFCount(b *testing.B) {
	for _, n := range []int{0, 32, 512, 3000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			db, _, want := benchPFCount(b, n)
			keys := bitcask.Keys("h")
			args := [][]byte{[]byte("pfcount"), []byte("h")}
			for b.Loop() {
				if err := db.View(keys, func(tx *bitcask.Tx) error {
					got, err := cmdPFCount(tx, args)
					if err == nil && got != intReply(want) {
						b.Fatalf("PFCOUNT = %v, want %d", got, want)
					}
					return err
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPFCountTCP(b *testing.B) {
	for _, n := range []int{32, 512, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			_, addr, count := benchPFCount(b, n)
			conn, r := benchConn(b, addr)
			msg, want := encode("PFCOUNT", "h"), fmt.Sprintf(":%d\r\n", count)
			for b.Loop() {
				if _, err := io.WriteString(conn, msg); err != nil {
					b.Fatal(err)
				}
				if got, err := r.ReadString('\n'); err != nil || got != want {
					b.Fatalf("PFCOUNT = %q, %v; want %q", got, err, want)
				}
			}
		})
	}
}
