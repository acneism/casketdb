package bitcask

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/clock"
)

func TestReplayAfterCollectionDeadline(t *testing.T) {
	c := clock.NewManual(time.Unix(100, 0))
	o := testOptions()
	o.DeferExpiry, o.Now = true, c.Now
	dir := t.TempDir()
	db := mustOpen(t, dir, o)
	meta := Op{Key: "hash", Kind: Table | 4, Value: []byte("gen00001"), ExpireAt: c.Now().Add(time.Second).UnixMilli()}
	first := Op{Key: meta.Key, Member: "first", IsMember: true, Value: []byte("one")}
	second := Op{Key: meta.Key, Member: "second", IsMember: true, Value: []byte("two")}
	if err := db.Apply([]Op{meta, first}, 1); err != nil {
		t.Fatal(err)
	}
	db.MarkApplied(1)
	if err := db.Merge(); err != nil {
		t.Fatal(err)
	}
	mustClose(t, db)
	c.Advance(2 * time.Second)
	db = mustOpen(t, dir, o)
	defer mustClose(t, db)
	db.expireCycle()
	if err := db.Merge(); err != nil {
		t.Fatal(err)
	}
	if err := db.Apply([]Op{meta, second}, 2); err != nil {
		t.Fatalf("late member write: %v", err)
	}
	if err := db.View(All(), func(tx *Tx) error {
		if tx.Exists(meta.Key) || tx.Len() != 0 {
			t.Fatal("expired key visible while catching up")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	to := mustOpen(t, t.TempDir(), o)
	defer mustClose(t, to)
	if err := db.CopyTo(to, 1); err != nil {
		t.Fatal(err)
	}
	meta.ExpireAt = 0
	for _, replica := range []*DB{db, to} {
		if err := replica.Apply([]Op{meta}, 3); err != nil {
			t.Fatal(err)
		}
		if err := replica.View(Keys(meta.Key), func(tx *Tx) error {
			for _, field := range []Op{first, second} {
				v, ok, err := tx.GetMember(meta.Key, field.Member)
				if !ok || err != nil || string(v) != string(field.Value) {
					t.Fatalf("after PERSIST: %s = %q, %v, %v", field.Member, v, ok, err)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMergePersistsConcurrentMetadataBeforeSwap(t *testing.T) {
	o := testOptions()
	o.DeferExpiry = true
	db := mustOpen(t, t.TempDir(), o)
	defer mustClose(t, db)
	meta := Op{Key: "h", Kind: Table | 4, Value: tableValue(5), ExpireAt: 123}
	field := Op{Key: "h", IsMember: true, Member: "f", Value: []byte("v")}
	if err := db.Apply([]Op{meta, field}, 1); err != nil {
		t.Fatal(err)
	}
	g := db.groups[0]
	inputs, boundary, reserve, err := g.beginMerge()
	if err != nil {
		t.Fatal(err)
	}
	meta.ExpireAt = 0
	if err := db.Apply([]Op{meta}, 2); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(g.dir, mergeDirName)
	res, err := g.writeMerge(dir, inputs, boundary, reserve)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.finishMerge(dir, boundary, res); err != nil {
		t.Fatal(err)
	}
	recovered := mustOpen(t, diskImage(t, db, nil), o)
	defer mustClose(t, recovered)
	if err := recovered.Apply([]Op{meta}, 2); err != nil {
		t.Fatal(err)
	}
	if err := recovered.View(Keys("h"), func(tx *Tx) error {
		v, ok, err := tx.GetMember("h", "f")
		if !ok || string(v) != "v" {
			t.Errorf("member after crash: %q, %v", v, err)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestProposedKeysInGlobalReads(t *testing.T) {
	c := clock.NewManual(time.Unix(100, 0))
	o := testOptions()
	o.DeferExpiry, o.Now = true, c.Now
	db := mustOpen(t, t.TempDir(), o)
	defer mustClose(t, db)
	put(t, db, "renewed", "v", c.Now().Add(time.Second).UnixMilli())
	put(t, db, "deleted", "v", 0)
	publish := func([]Op) (uint64, error) { return 11, nil }
	if _, err := db.Propose(All(), 1, func(tx *Tx) error {
		tx.Put("renewed", []byte("v"), 0)
		tx.Put("new", []byte("v"), 0)
		tx.Delete("deleted")
		return nil
	}, publish); err != nil {
		t.Fatal(err)
	}
	c.Advance(time.Second)
	if _, err := db.Propose(All(), 1, func(tx *Tx) error {
		check := func(want ...string) {
			t.Helper()
			_, keys := tx.Scan(0, 100, nil, nil)
			slices.Sort(keys)
			if tx.Len() != len(want) || !slices.Equal(keys, want) {
				t.Errorf("len %d, keys %q, want %q", tx.Len(), keys, want)
			}
		}
		check("new", "renewed")
		tx.Delete("new")
		tx.Put("deleted", []byte("again"), 0)
		check("deleted", "renewed")
		return nil
	}, publish); err != nil {
		t.Fatal(err)
	}
}

func TestExpiryInvalidatesTrackedKey(t *testing.T) {
	c := clock.NewManual(time.Unix(100, 0))
	o := testOptions()
	o.Now = c.Now
	db := mustOpen(t, t.TempDir(), o)
	defer mustClose(t, db)
	put(t, db, "key", "v", c.Now().Add(time.Second).UnixMilli())
	var notified []string
	db.WatchWrites(func(k string) { notified = append(notified, k) })
	c.Advance(time.Second)
	for range 10 {
		db.expireCycle()
	}
	if len(notified) != 1 || notified[0] != "key" {
		t.Fatalf("expired key notifications = %v", notified)
	}
}
