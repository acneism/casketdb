package bitcask

import (
	"fmt"
	"os"
	"testing"
)

// Recovery can truncate tails and repair missing markers, so each case needs
// its own copy of the closed database.
func copyLogPrefixes(t *testing.T, seed string, sizes ...int64) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(seed)); err != nil {
		t.Fatal(err)
	}
	for log, size := range sizes {
		if err := os.Truncate(lastFileOfLog(t, dir, log), size); err != nil {
			t.Fatalf("log %d, prefix %d: %v", log, size, err)
		}
	}
	return dir
}

func checkCrossLogRecovery(t *testing.T, dir string, opts Options, keys []string, want string) {
	t.Helper()
	check := func(merge bool) {
		t.Helper()
		db := mustOpen(t, dir, opts)
		defer mustClose(t, db)
		for _, key := range keys {
			expect(t, db, key, want)
		}
		if n := db.Len(); n != len(keys) {
			t.Fatalf("keys = %d, want %d", n, len(keys))
		}
		if merge {
			if err := db.Merge(); err != nil {
				t.Fatal(err)
			}
		}
	}
	check(true)
	check(false)
}

// Model retained prefixes during one atomic Update, not loss of a synced
// write after ACK. With SyncAlways, no marker can precede a durable part.
func TestP12AlwaysCrossLogPrefixMatrix(t *testing.T) {
	const logs = 4
	opts := multiOptions(logs)
	opts.Sync = SyncAlways
	opts.MaxFileSize = 64 << 20 // Keep all offsets in one file per log.
	seed := t.TempDir()
	db := mustOpen(t, seed, opts)
	var keys [logs]string
	var oldEnds, partEnds, markerEnds [logs]int64
	for i := range keys {
		keys[i] = keyInLog(logs, i, "prefix")
		put(t, db, keys[i], "old", 0)
		oldEnds[i] = db.groups[i].active.size
	}
	if err := db.Update(Keys(keys[:]...), func(tx *Tx) error {
		for _, key := range keys {
			tx.Put(key, []byte("new"), 0)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, g := range db.groups {
		markerEnds[i] = g.active.size
		partEnds[i] = markerEnds[i] - commitSize
		if partEnds[i] <= oldEnds[i] {
			t.Fatalf("log %d: missing transaction part", i)
		}
	}
	mustClose(t, db)

	// One ternary digit per log: no suffix, torn suffix, or complete suffix.
	for _, phase := range []string{"parts", "markers"} {
		for state := range 3 * 3 * 3 * 3 {
			t.Run(fmt.Sprintf("%s/%02d", phase, state), func(t *testing.T) {
				var sizes [logs]int64
				want := "old"
				n := state
				for i := range keys {
					start, end := oldEnds[i], partEnds[i]
					if phase == "markers" {
						start, end = partEnds[i], markerEnds[i]
					}
					switch n % 3 {
					case 0:
						sizes[i] = start
					case 1:
						sizes[i] = end - 1
					case 2:
						sizes[i] = end
						if phase == "markers" {
							want = "new" // One intact marker commits all parts.
						}
					}
					n /= 3
				}
				dir := copyLogPrefixes(t, seed, sizes[:]...)
				checkCrossLogRecovery(t, dir, opts, keys[:], want)
			})
		}
	}
}

func TestP12AlwaysSingleLogByteCuts(t *testing.T) {
	opts := multiOptions(1)
	opts.Sync = SyncAlways
	opts.MaxFileSize = 64 << 20
	seed := t.TempDir()
	db := mustOpen(t, seed, opts)
	const a, b = "one-a", "one-b"
	put(t, db, a, "old", 0)
	put(t, db, b, "old", 0)
	oldEnd := db.groups[0].active.size
	putPair(t, db, a, "new", b, "new")
	end := db.groups[0].active.size
	mustClose(t, db)
	if end <= oldEnd {
		t.Fatal("missing atomic batch")
	}

	for cut := oldEnd; cut <= end; cut++ {
		t.Run(fmt.Sprint(cut-oldEnd), func(t *testing.T) {
			dir := copyLogPrefixes(t, seed, cut)
			got := mustOpen(t, dir, opts)
			defer mustClose(t, got)
			want := "old"
			if cut == end {
				want = "new"
			}
			expect(t, got, a, want)
			expect(t, got, b, want)
			if n := got.Len(); n != 2 {
				t.Fatalf("keys = %d, want 2", n)
			}
		})
	}
}
