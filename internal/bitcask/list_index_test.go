package bitcask

import (
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"testing"
)

func TestListPositionIndex(t *testing.T) {
	dir, opts := t.TempDir(), testOptions()
	db := mustOpen(t, dir, opts)
	const key = "queue"
	position := func(i int64) string { return string(binary.BigEndian.AppendUint64(nil, uint64(i))) }
	want := map[string]string{}
	if err := db.Update(Keys(key), func(tx *Tx) error {
		tx.PutKind(key, Table|1, tableValue(7), 0)
		for i := int64(-160); i < 160; i++ {
			want[position(i)] = fmt.Sprint(i)
		}
		want[position(math.MinInt64)] = ""
		want[position(math.MaxInt64)] = "end"
		for m, v := range want {
			tx.PutMember(key, m, []byte(v))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(Keys(key), func(tx *Tx) error {
		for i := int64(-160); i < -17; i++ {
			m := position(i)
			if !tx.DeleteMember(key, m) || tx.DeleteMember(key, m) {
				t.Fatalf("incorrect deletion at %d", i)
			}
			delete(want, m)
		}
		for _, i := range []int64{-17, -1, 0, 15, 16, 159} {
			m := position(i)
			want[m] = fmt.Sprint("updated:", i)
			tx.PutMember(key, m, []byte(want[m]))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	check := func(db *DB) {
		t.Helper()
		if got := members(t, db, key); !maps.Equal(got, want) {
			t.Fatalf("list positions changed: got %d entries, want %d", len(got), len(want))
		}
		live := recordSize(len(key), 1+len(tableValue(7)))
		for m, v := range want {
			live += recordSize(memberRef{key, 7, m}.keyLen(), len(v))
		}
		if got := db.Stats().LiveBytes; got != live {
			t.Fatalf("live bytes = %d, want %d", got, live)
		}
		if n := len(db.kd.shard(key).tables[key].members); n != 0 {
			t.Errorf("retained %d string keys for list positions", n)
		}
	}
	check(db)
	if err := db.Merge(); err != nil {
		t.Fatal(err)
	}
	copyDB := openCleanup(t, t.TempDir(), opts)
	if err := db.CopyTo(copyDB, 19); err != nil {
		t.Fatal(err)
	}
	check(copyDB)
	checkAcrossRestart(t, db, dir, opts, check)
	if !del(t, copyDB, key) || copyDB.Stats().LiveBytes != 0 {
		t.Fatal("list deletion did not release all live bytes")
	}
}

func TestListPositionRecovery(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run(fmt.Sprint("cut=", cut), func(t *testing.T) {
			dir, opts := t.TempDir(), testOptions()
			db := mustOpen(t, dir, opts)
			const key = "queue"
			writeGeneration := func(gen uint64, first int64) map[string]string {
				t.Helper()
				want := map[string]string{}
				if err := db.Update(Keys(key), func(tx *Tx) error {
					tx.PutKind(key, Table|ListKind, tableValue(gen), 0)
					for i := first; i < first+35; i++ {
						m := ListMember(i)
						want[m] = fmt.Sprintf("%d:%d", gen, i)
						tx.PutMember(key, m, []byte(want[m]))
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return want
			}
			old := writeGeneration(1, -33)
			want := writeGeneration(2, -1)
			mustClose(t, db)
			if cut {
				cutTail(t, lastFileOfLog(t, dir, 0), 1)
				want = old
			}
			reopened := openCleanup(t, dir, opts)
			if got := members(t, reopened, key); !maps.Equal(got, want) {
				t.Fatalf("partial list after restart: %v", got)
			}
		})
	}
}

func TestListPositionCrossLog(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run(fmt.Sprint("cut=", cut), func(t *testing.T) {
			dir, opts := t.TempDir(), multiOptions(2)
			opts.Sync = SyncAlways
			db := mustOpen(t, dir, opts)
			a, b := keyInLog(2, 0, "a"), keyInLog(2, 1, "b")
			write := func(gen uint64) {
				t.Helper()
				if err := db.Update(Keys(a, b), func(tx *Tx) error {
					for _, k := range []string{a, b} {
						tx.PutKind(k, Table|ListKind, tableValue(gen), 0)
						tx.PutMember(k, ListMember(-1), []byte(fmt.Sprint(gen)))
						tx.PutMember(k, ListMember(int64(gen)*16), []byte(k))
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			write(1)
			write(2)
			mustClose(t, db)
			cutTail(t, lastFileOfLog(t, dir, 0), commitSize)
			gen := int64(2)
			if cut {
				cutTail(t, lastFileOfLog(t, dir, 1), commitSize+1)
				gen = 1
			}
			db = mustOpen(t, dir, opts)
			if err := db.Merge(); err != nil {
				t.Fatal(err)
			}
			checkAcrossRestart(t, db, dir, opts, func(db *DB) {
				for _, k := range []string{a, b} {
					want := map[string]string{ListMember(-1): fmt.Sprint(gen), ListMember(gen * 16): k}
					if got := members(t, db, k); !maps.Equal(got, want) {
						t.Errorf("%s after recovery: %v, want %v", k, got, want)
					}
				}
			})
		})
	}
}

func TestListPositionAfterEmptyRestart(t *testing.T) {
	dir, opts := t.TempDir(), testOptions()
	db := mustOpen(t, dir, opts)
	if err := db.Apply([]Op{{Key: "l", Kind: Table | ListKind, Value: tableValue(1)}}, 0); err != nil {
		t.Fatal(err)
	}
	mustClose(t, db)
	db = openCleanup(t, dir, opts)
	if err := db.Apply([]Op{{Key: "l", IsMember: true, Member: ListMember(-1), Value: []byte("first")}}, 0); err != nil {
		t.Fatal(err)
	}
	tbl := db.kd.shard("l").tables["l"]
	if len(tbl.pages) != 1 || len(tbl.members) != 0 {
		t.Fatalf("first position after restart: %d pages, %d string keys", len(tbl.pages), len(tbl.members))
	}
}

func TestListPositionMixedMembers(t *testing.T) {
	db := openCleanup(t, t.TempDir(), testOptions())
	if err := db.Update(Keys("l"), func(tx *Tx) error {
		tx.PutKind("l", Table|ListKind, tableValue(1), 0)
		tx.PutMember("l", "other", []byte("v"))
		for i := range listPageSize {
			tx.PutMember("l", ListMember(int64(i)), []byte("v"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	if err := db.View(Keys("l"), func(tx *Tx) error {
		for range 1024 {
			m, v, ok, err := tx.RandomMember("l", true, nil)
			if err != nil || !ok || string(v) != "v" {
				t.Fatalf("random member = %q, %q, %v, %v", m, v, ok, err)
			}
			seen[m] = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != listPageSize+1 {
		t.Fatalf("selected only %d distinct members", len(seen))
	}
}

func TestListPositionSparsePages(t *testing.T) {
	var s shard
	tbl := s.ensureTable("l", 1, Table|ListKind)
	ref := func(page int) memberRef { return memberRef{"l", 1, ListMember(int64(page * listPageSize))} }
	for i := range 4096 {
		s.setMember(ref(i), entry{fileID: 1, offset: int64(i)}, Table|ListKind, nil)
	}
	for i := range 4096 - 256 {
		s.removeMember(ref(i))
	}
	if len(tbl.pages) != 256 || tbl.peak != 256 || !s.memberAt(ref(4095), 1, 4095) {
		t.Fatalf("after compaction: %d pages, peak %d", len(tbl.pages), tbl.peak)
	}
}

func TestListPositionReuse(t *testing.T) {
	s := &shard{}
	tbl := s.ensureTable("l", 1, Table|ListKind)
	for i := int64(-32); i < 32; i++ {
		s.setMember(memberRef{"l", 1, ListMember(i)}, entry{fileID: 1, offset: i + 32}, Table|ListKind, nil)
	}
	for i := int64(-16); i < 15; i++ {
		s.removeMember(memberRef{"l", 1, ListMember(i)})
	}
	if len(tbl.pages) != 3 {
		t.Fatalf("retained %d pages, want 3", len(tbl.pages))
	}
	r := memberRef{"l", 1, ListMember(0)}
	if _, ok := s.member(r); ok {
		t.Fatal("deleted slot is still visible")
	}
	s.setMember(r, entry{fileID: 2, offset: 12}, Table|ListKind, nil)
	s.relocateMember(r, 1, 32, 3, 45)
	if !s.memberAt(r, 2, 12) {
		t.Fatal("a stale relocation replaced a reused slot")
	}
	other := memberRef{"l", 1, "short"}
	s.setMember(other, entry{fileID: 2, offset: 19}, Table|ListKind, nil)
	if !s.memberAt(other, 2, 19) {
		t.Fatal("non-position member lost")
	}
	s.removeMember(other)
	s.ensureTable("l", 2, Table|ListKind)
	if s.live != 0 || s.memberAt(r, 2, 12) {
		t.Fatal("positions survived a generation change")
	}
}
