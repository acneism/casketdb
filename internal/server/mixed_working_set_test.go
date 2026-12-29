package server

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/bitcask"
)

func TestMixedWorkingSetRecovery(t *testing.T) {
	keys, clients, passes := 1000, 8, 3
	if os.Getenv("CASKETDB_TEST_MIXED") == "1" {
		keys, clients, passes = getKeyspace, 50, 32
	}
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	defer func() { stopServer(t, srv, db) }()
	seedBenchStrings(t, db, keys)
	db.SetSync(bitcask.SyncEverySec)
	conns := make([]*testConn, clients)
	for i := range conns {
		conns[i] = dial(t, addr)
	}
	// Each pass has one writer per key. Rotate ownership at the barrier so
	// GET must see a different connection's last acknowledged SET.
	for pass := 1; pass <= passes; pass++ {
		var wg sync.WaitGroup
		for i, c := range conns {
			wg.Go(func() {
				if err := mixedPass(c, (i+pass)%clients, clients, keys, pass); err != nil {
					t.Errorf("pass %d, client %d: %v", pass, i, err)
				}
			})
		}
		wg.Wait()
		if t.Failed() {
			return
		}
		if got, want := srv.processed.Load(), int64(2*keys*pass); got != want {
			t.Fatalf("pass %d: processed %d commands, want %d", pass, got, want)
		}
	}
	stopServer(t, srv, db)
	srv, db, _ = startServer(t, dir)
	if got := db.Len(); got != keys {
		t.Fatalf("reopened %d keys, want %d", got, keys)
	}
	for id := range keys {
		got, ok, err := db.GetString(getBenchKey(id))
		want := mixedValue(id, passes)
		if err != nil || !ok || !bytes.Equal(got, want[:]) {
			t.Fatalf("reopened key %d: got %x, %t, %v; want %x", id, got, ok, err, want)
		}
	}
}

func mixedValue(id, pass int) [3]byte {
	v := getBenchValue(id)
	v[2] ^= byte(pass)
	return v
}

func mixedPass(c *testConn, first, stride, keys, pass int) error {
	if err := c.conn.SetDeadline(time.Now().Add(time.Minute)); err != nil {
		return err
	}
	const depth = 16
	var gets, sets bytes.Buffer
	var ids [depth]int
	var reply [5]byte
	for first < keys {
		n := 0
		for n < depth && first < keys {
			// A permutation of both keyspaces, with the same spread as the GET benchmark.
			id := int((int64(first)*61403 + 421) % int64(keys))
			ids[n] = id
			key, value := getBenchKey(id), mixedValue(id, pass)
			gets.WriteString(encode("GET", key))
			sets.WriteString(encode("SET", key, string(value[:])))
			n++
			first += stride
		}
		if _, err := gets.WriteTo(c.conn); err != nil {
			return err
		}
		for _, id := range ids[:n] {
			header, err := c.r.ReadSlice('\n')
			if err != nil || string(header) != "$3\r\n" {
				return fmt.Errorf("GET %d: header %q, %v", id, header, err)
			}
			if _, err := io.ReadFull(c.r, reply[:]); err != nil {
				return err
			}
			want := mixedValue(id, pass-1)
			if [3]byte(reply[:3]) != want || string(reply[3:]) != "\r\n" {
				return fmt.Errorf("GET %d: got %x, want %x followed by CRLF", id, reply, want)
			}
		}
		if _, err := sets.WriteTo(c.conn); err != nil {
			return err
		}
		for _, id := range ids[:n] {
			line, err := c.r.ReadSlice('\n')
			if err != nil || string(line) != "+OK\r\n" {
				return fmt.Errorf("SET %d: got %q, %v", id, line, err)
			}
		}
	}
	return nil
}
