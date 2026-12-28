package server

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/acneism/casketdb/internal/bitcask"
)

func listNumbers(n int) []string {
	items := make([]string, n)
	for i := range items {
		items[i] = strconv.Itoa(i)
	}
	return items
}

func TestLInsertBoundaries(t *testing.T) {
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	defer func() { stopServer(t, srv, db) }()
	c := dial(t, addr)
	items := listNumbers(128)
	items[0], items[126] = "dup", "dup"
	c.expect(int64(128), append([]string{"RPUSH", "l"}, items...)...)
	c.expect("listpack", "OBJECT", "ENCODING", "l")
	c.expect(int64(1), "PEXPIRE", "l", "60000")
	c.expect(int64(129), "LINSERT", "l", "AFTER", "127", "last")
	c.expect("quicklist", "OBJECT", "ENCODING", "l")
	items = append(items, "last")
	for i := range 33 {
		v := fmt.Sprintf("neg-%d", i)
		items = slices.Insert(items, 0, v)
		c.expect(int64(len(items)), "LPUSH", "l", v)
	}
	for _, tc := range []struct{ side, pivot, value string }{
		{"BEFORE", items[0], "head"},
		{"AFTER", "dup", ""},
		{"BEFORE", "47", "middle"},
		{"AFTER", "95", "\x00binary"},
		{"BEFORE", "", "first-dup"},
		{"AFTER", "last", "tail"},
		{"BEFORE", "missing", "ignored"},
	} {
		i := slices.Index(items, tc.pivot)
		want := int64(-1)
		if i >= 0 {
			if tc.side == "AFTER" {
				i++
			}
			items = slices.Insert(items, i, tc.value)
			want = int64(len(items))
		}
		c.expect(want, "LINSERT", "l", tc.side, tc.pivot, tc.value)
		c.expect(strs(items...), "LRANGE", "l", "0", "-1")
		c.expect(int64(60000), "PTTL", "l")
	}
	if err := db.Merge(); err != nil {
		t.Fatal(err)
	}
	stopServer(t, srv, db)
	srv, db, addr = startServer(t, dir)
	c = dial(t, addr)
	c.expect(strs(items...), "LRANGE", "l", "0", "-1")
	c.expect(int64(60000), "PTTL", "l")
	c.expect(strs(items...), "LPOP", "l", strconv.Itoa(len(items)))
	c.expect(int64(0), "EXISTS", "l")
	long := strings.Repeat("x", maxListpackItem+1)
	c.expect(int64(2), "RPUSH", "l", long, "")
	c.expect(int64(3), "LINSERT", "l", "BEFORE", "", "new")
	c.expect(strs(long, "new", ""), "LRANGE", "l", "0", "-1")
	c.expect(int64(-1), "PTTL", "l")
}

func TestLInsertProposal(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	items := listNumbers(160)
	c.expect(int64(len(items)), append([]string{"RPUSH", "l"}, items...)...)
	key := []byte("l")
	for step, pivot := range []string{"0", "17", "79", "118", "159", "absent"} {
		i := slices.Index(items, pivot)
		side := "BEFORE"
		if pivot == "159" {
			side = "AFTER"
			i++
		}
		var ops []bitcask.Op
		var gen uint64
		var head, tail int64
		args := [][]byte{[]byte("linsert"), key, []byte(side), []byte(pivot), []byte("new")}
		id, err := db.Propose(bitcask.Keys("l"), 1, func(tx *bitcask.Tx) error {
			l, bad, err := openList(tx, key)
			if err != nil || bad != nil || !l.table {
				t.Fatalf("open: %v, %v", bad, err)
			}
			gen, head, tail = l.gen, l.head, l.tail
			got, err := cmdLInsert(tx, args)
			want := intReply(len(items) + 1)
			if i < 0 {
				want = -1
			}
			if err == nil && got != want {
				t.Fatalf("%s %s: got %v, want %d", side, pivot, got, want)
			}
			return err
		}, func(batch []bitcask.Op) (uint64, error) {
			ops = batch
			return uint64(step + 1), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if i < 0 {
			if ops != nil {
				t.Fatal("missing pivot published a proposal")
			}
			continue
		}
		from, to := head+int64(i), tail+1
		if i <= len(items)-i {
			head--
			from, to = head, head+int64(i)+1
		} else {
			tail++
		}
		want := make(map[string]bool)
		for pos := from; pos < to; pos++ {
			want[bitcask.ListMember(pos)] = true
		}
		if len(ops) != len(want)+1 {
			t.Fatalf("%s %s: %d operations, want %d", side, pivot, len(ops), len(want)+1)
		}
		for _, op := range ops {
			if op.Key != "l" || op.Delete || (op.IsMember && !want[op.Member]) {
				t.Fatalf("unexpected operation: %+v", op)
			}
			if op.IsMember {
				delete(want, op.Member)
			}
		}
		if len(want) != 0 {
			t.Fatalf("missing %d proposed members", len(want))
		}
		if err := db.Apply(ops, id); err != nil {
			t.Fatal(err)
		}
		if err := db.View(bitcask.Keys("l"), func(tx *bitcask.Tx) error {
			l, bad, err := openList(tx, key)
			if err != nil || bad != nil || !l.table || l.gen != gen || l.head != head || l.tail != tail {
				t.Fatalf("expected generation %d and range [%d,%d), got %+v, %v, %v", gen, head, tail, l, bad, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		items = slices.Insert(items, i, "new")
		c.expect(strs(items...), "LRANGE", "l", "0", "-1")
	}
}

func TestLInsertMissingMember(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	items := listNumbers(8)
	items[0] = strings.Repeat("x", maxListpackItem+1)
	c.expect(int64(len(items)), append([]string{"RPUSH", "l"}, items...)...)
	for _, pivot := range []string{"5", ""} {
		err := db.Update(bitcask.Keys("l"), func(tx *bitcask.Tx) error {
			if !tx.DeleteMember("l", bitcask.ListMember(7)) {
				t.Fatal("could not remove the last member")
			}
			_, err := cmdLInsert(tx, [][]byte{[]byte("linsert"), []byte("l"), []byte("BEFORE"), []byte(pivot), []byte("new")})
			for i := 5; i <= 8; i++ {
				v, found, readErr := tx.GetMember("l", bitcask.ListMember(int64(i)))
				if readErr != nil || found != (i < 7) || (found && string(v) != items[i]) {
					t.Fatalf("partial shift at %d: %q, found=%t, err=%v", i, v, found, readErr)
				}
			}
			return err
		})
		if !errors.Is(err, bitcask.ErrCorrupt) {
			t.Fatalf("pivot %q: got %v, want a corrupt list error", pivot, err)
		}
		c.expect(strs(items...), "LRANGE", "l", "0", "-1")
	}
}

func listLogImage(t *testing.T, dir string) (string, []byte) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "log-*", "*.data"))
	if err != nil {
		t.Fatal(err)
	}
	var path string
	var image []byte
	for _, name := range files {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) == 0 {
			continue
		}
		if path != "" {
			t.Fatal("expected only one non-empty data file")
		}
		path, image = name, data
	}
	if path == "" {
		t.Fatal("missing list data file")
	}
	return path, image
}

func TestLInsertCorruptSuffix(t *testing.T) {
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	items := listNumbers(8)
	items[7] = strings.Repeat("z", maxListpackItem+1)
	dial(t, addr).expect(int64(8), append([]string{"RPUSH", "l"}, items...)...)
	if err := db.Merge(); err != nil {
		t.Fatal(err)
	}
	stopServer(t, srv, db)
	path, image := listLogImage(t, dir)
	offset := bytes.Index(image, []byte(items[7]))
	if offset < 0 {
		t.Fatal("last element not found in merged log")
	}
	image[offset] ^= 1
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatal(err)
	}

	srv, db, _ = startServer(t, dir)
	defer stopServer(t, srv, db)
	err := db.Update(bitcask.Keys("l"), func(tx *bitcask.Tx) error {
		_, err := cmdLInsert(tx, [][]byte{[]byte("linsert"), []byte("l"), []byte("before"), []byte("5"), []byte("new")})
		for i := 5; i <= 8; i++ {
			v, found, readErr := tx.GetMember("l", bitcask.ListMember(int64(i)))
			if i == 7 {
				if !errors.Is(readErr, bitcask.ErrCorrupt) {
					t.Fatalf("corrupted member overwritten: %q, %v", v, readErr)
				}
			} else if readErr != nil || found != (i < 8) || (found && string(v) != items[i]) {
				t.Fatalf("partial shift at %d: %q, found=%t, err=%v", i, v, found, readErr)
			}
		}
		return err
	})
	if !errors.Is(err, bitcask.ErrCorrupt) {
		t.Fatalf("LINSERT on damaged suffix: %v", err)
	}
}

func TestLInsertTornBatch(t *testing.T) {
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	c := dial(t, addr)
	items := listNumbers(160)
	c.expect(int64(160), append([]string{"RPUSH", "l"}, items...)...)
	c.expect(status("OK"), "MULTI")
	c.expect(status("QUEUED"), "LINSERT", "l", "BEFORE", "32", "left")
	c.expect(status("QUEUED"), "LINSERT", "l", "AFTER", "120", "right")
	c.expect([]any{int64(161), int64(162)}, "EXEC")
	stopServer(t, srv, db)

	path, image := listLogImage(t, dir)
	if err := os.Truncate(path, int64(len(image)-1)); err != nil {
		t.Fatal(err)
	}
	srv, db, addr = startServer(t, dir)
	defer stopServer(t, srv, db)
	c = dial(t, addr)
	c.expect(strs(items...), "LRANGE", "l", "0", "-1")
	c.expect(int64(161), "LINSERT", "l", "AFTER", "120", "retry")
	c.expect(strs(slices.Insert(items, 121, "retry")...), "LRANGE", "l", "0", "-1")
}
