package bitcask

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Model retained files across rotations, not the probability or ordering of
// directory updates on a particular filesystem.
func TestP13AlwaysRotatedCrossLogPrefixes(t *testing.T) {
	const logs = 4
	opts := multiOptions(logs)
	opts.Sync = SyncAlways
	opts.MaxFileSize = 1 // Force the old value, part and marker into separate files.
	seed := t.TempDir()
	db := mustOpen(t, seed, opts)
	var keys [logs]string
	var oldIDs [logs]uint32
	for i := range keys {
		keys[i] = keyInLog(logs, i, "rotation-prefix")
		put(t, db, keys[i], "old", 0)
		oldIDs[i] = db.groups[i].active.id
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
		if g.active.id != oldIDs[i]+2 || g.active.size != commitSize {
			t.Fatalf("log %d: old file %d, marker file %d (%d bytes)", i, oldIDs[i], g.active.id, g.active.size)
		}
	}
	mustClose(t, db)

	for _, phase := range []string{"parts", "markers"} {
		for state := range 4 * 4 * 4 * 4 {
			t.Run(fmt.Sprintf("%s/%03d", phase, state), func(t *testing.T) {
				dir := copyLogPrefixes(t, seed)
				want := "old"
				n := state
				for i, oldID := range oldIDs {
					logDir := groupDir(dir, i)
					target := filepath.Join(logDir, fileName(oldID+2, dataExt))
					if phase == "parts" {
						// Before the first sync barrier no marker can survive.
						if err := os.Remove(target); err != nil {
							t.Fatal(err)
						}
						target = filepath.Join(logDir, fileName(oldID+1, dataExt))
					}
					// One base-four digit per log: absent, empty, torn or complete.
					switch n % 4 {
					case 0:
						if err := os.Remove(target); err != nil {
							t.Fatal(err)
						}
					case 1:
						if err := os.Truncate(target, 0); err != nil {
							t.Fatal(err)
						}
					case 2:
						cutTail(t, target, 1)
					case 3:
						if phase == "markers" {
							want = "new"
						}
					}
					n /= 4
				}
				checkCrossLogRecovery(t, dir, opts, keys[:], want)
			})
		}
	}
}
