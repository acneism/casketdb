package server

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/acneism/casketdb/internal/bitcask"
)

func BenchmarkLInsert(b *testing.B) {
	for _, size := range []int{256, 4096} {
		for _, position := range []string{"head", "middle", "tail", "missing"} {
			b.Run(fmt.Sprintf("%d/%s", size, position), func(b *testing.B) {
				benchLInsert(b, size, position)
			})
		}
	}
}

func benchLInsert(b *testing.B, size int, position string) {
	srv, db, _ := startServer(b, b.TempDir())
	defer stopServer(b, srv, db)
	keys := bitcask.Keys("list")
	seed := [][]byte{[]byte("rpush"), []byte("list")}
	for i := range size {
		seed = append(seed, fmt.Appendf(nil, "p-%06d", i))
	}
	if err := db.Update(keys, func(tx *bitcask.Tx) error {
		got, err := cmdRPush(tx, seed)
		if err == nil && got != intReply(size) {
			b.Fatalf("RPUSH = %v, want %d", got, size)
		}
		return err
	}); err != nil {
		b.Fatal(err)
	}

	items := seed[2:]
	side, pivot := []byte("BEFORE"), []byte("no-such-pivot")
	index := 0
	switch position {
	case "head":
		pivot = items[0]
	case "middle":
		index, pivot = size/2, items[size/2]
	case "tail":
		index, pivot, side = size, items[size-1], []byte("AFTER")
	}
	var inserted [][]byte
	commands := make([][][]byte, min(1024, b.N))
	before := db.Stats().TotalBytes
	b.ReportAllocs()
	b.StopTimer()
	b.ResetTimer()
	for first := 0; first < b.N; first += len(commands) {
		commands = commands[:min(len(commands), b.N-first)]
		for j := range commands {
			v := fmt.Appendf(nil, "i-%06d", first+j)
			commands[j] = [][]byte{[]byte("linsert"), seed[1], side, pivot, v}
			if position != "missing" {
				inserted = append(inserted, v)
			}
			if position == "head" || position == "tail" {
				pivot = v
			}
		}
		b.StartTimer()
		for j, args := range commands {
			want := intReply(size + first + j + 1)
			if position == "missing" {
				want = -1
			}
			if err := db.Update(keys, func(tx *bitcask.Tx) error {
				got, err := cmdLInsert(tx, args)
				if err == nil && got != want {
					b.Fatalf("LINSERT = %v, want %d", got, want)
				}
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
	}
	b.ReportMetric(float64(db.Stats().TotalBytes-before)/float64(b.N), "log-B/op")
	if position == "head" {
		slices.Reverse(inserted)
	}
	want := slices.Insert(items, index, inserted...)
	if err := db.View(keys, func(tx *bitcask.Tx) error {
		l, bad, err := openList(tx, seed[1])
		if err != nil || bad != nil || !l.table {
			b.Fatalf("expected a table list, got %v, %v", bad, err)
		}
		got, err := l.all()
		if err == nil && !slices.EqualFunc(got, want, bytes.Equal) {
			b.Fatal("final list differs from the model")
		}
		return err
	}); err != nil {
		b.Fatal(err)
	}
}
