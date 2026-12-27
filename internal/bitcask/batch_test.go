package bitcask

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
)

func TestMemberRecordEncoding(t *testing.T) {
	for _, size := range []int{0, 1, 127, 128, 16383, 16384} {
		r := memberRef{strings.Repeat("k", size), 0x1122334455667788, "a\x00b"}
		key := binary.AppendUvarint(nil, uint64(size))
		key = append(key, r.key...)
		key = binary.LittleEndian.AppendUint64(key, r.gen)
		key = append(key, r.member...)
		for _, flags := range []byte{0, flagMore, flagTombstone, flagMore | flagTombstone} {
			v := []byte("payload")
			if flags&flagTombstone != 0 {
				v = nil
			}
			want := appendRecord([]byte("prefix"), flags|flagMember, 0, string(key), 0, v)
			got := appendMemberRecord([]byte("prefix"), flags, r, v)
			if !bytes.Equal(got, want) || len(key) != r.keyLen() {
				t.Fatalf("different encoding at key length %d, flags %d", size, flags)
			}
		}
	}
}

func TestBatchShardScope(t *testing.T) {
	db := mustOpen(t, t.TempDir(), testOptions())
	defer mustClose(t, db)
	var keys []string
	var indexes []int
	for i := range 160 {
		key := fmt.Sprintf("key:%d", i%120)
		keys = append(keys, key)
		indexes = append(indexes, shardIndex(key))
	}
	slices.Sort(indexes)
	indexes = slices.Compact(indexes)
	err := db.Update(Keys(keys...), func(tx *Tx) error {
		if !slices.Equal(tx.shards, indexes) {
			t.Fatalf("locked shards %v, want %v", tx.shards, indexes)
		}
		for i := range numShards {
			if tx.holdsShard(i) != slices.Contains(indexes, i) {
				t.Fatalf("wrong lock for shard %d", i)
			}
		}
		tx.Put(keys[0], []byte("no commit"), 0)
		for i := 0; ; i++ {
			other := fmt.Sprintf("outside:%d", i)
			if !slices.Contains(indexes, shardIndex(other)) {
				tx.Put(other, []byte("refused"), 0)
				return nil
			}
		}
	})
	if !errors.Is(err, ErrNotLocked) || db.Len() != 0 {
		t.Fatalf("outside scope: %v, %d keys", err, db.Len())
	}
}

func TestCrossLogMemberRecovery(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprint("cut=", crash), func(t *testing.T) {
			dir, opts := t.TempDir(), multiOptions(4)
			db := mustOpen(t, dir, opts)
			a, b := keyInLog(4, 0, "a"), keyInLog(4, 1, "b")
			if err := db.Update(Keys(a, b), func(tx *Tx) error {
				for _, key := range []string{a, b} {
					tx.PutKind(key, Table|Ordered|3, tableValue(1), 0)
					tx.PutMember(key, "old", []byte("1"))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Update(Keys(a, b), func(tx *Tx) error {
				tx.PutMember(a, "stale", []byte("0"))
				tx.Delete(a)
				tx.PutKind(a, Table|Ordered|3, tableValue(2), 0)
				tx.PutMember(a, "new", []byte("2"))
				tx.PutKind(b, Table|Ordered|3, tableValue(1), 0)
				tx.DeleteMember(b, "old")
				tx.PutMember(b, "new", []byte("2"))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			mustClose(t, db)
			want := map[string]string{"new": "2"}
			if crash {
				cutTail(t, lastFileOfLog(t, dir, 0), commitSize)
				cutTail(t, lastFileOfLog(t, dir, 1), commitSize+1)
				want = map[string]string{"old": "1"}
			}
			db = openCleanup(t, dir, opts)
			for _, key := range []string{a, b} {
				if got := members(t, db, key); !maps.Equal(got, want) {
					t.Errorf("%s after restart: %v, want %v", key, got, want)
				}
			}
		})
	}
}

func TestOrderedEdgesWithProposals(t *testing.T) {
	db := mustOpen(t, t.TempDir(), testOptions())
	defer mustClose(t, db)
	if err := db.Update(Keys("z"), func(tx *Tx) error {
		tx.PutKind("z", Table|Ordered|3, tableValue(7), 0)
		for _, m := range []string{"a", "b", "c", "d"} {
			tx.PutMember("z", m, []byte("2"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err := db.Propose(Keys("z"), 3, func(tx *Tx) error {
		tx.PutKind("z", Table|Ordered|3, tableValue(7), 0)
		tx.DeleteMember("z", "a")
		tx.PutMember("z", "c", []byte("1"))
		tx.PutMember("z", "e", []byte("4"))
		return nil
	}, func([]Op) (uint64, error) { return 12, nil })
	if err != nil {
		t.Fatal(err)
	}
	dep, err := db.Propose(Keys("z"), 3, func(tx *Tx) error {
		if got := inOrder(t, tx, "z", false); !slices.Equal(got, []string{"c=1", "b=2", "d=2", "e=4"}) {
			t.Errorf("proposed order: %v", got)
		}
		tx.DeleteMember("z", "e")
		tx.PutMember("z", "b", []byte("0"))
		for _, m := range []string{"a", "b", "c", "d", "e"} {
			want, exists, err := tx.GetMember("z", m)
			if err != nil {
				t.Fatal(err)
			}
			got, found, err := tx.IndexedValue("z", m)
			if err != nil || found != exists || !bytes.Equal(got, want) {
				t.Errorf("indexed %q: %q, %v, %v; want %q, %v", m, got, found, err, want, exists)
			}
		}
		if got := inOrder(t, tx, "z", true); !slices.Equal(got, []string{"d=2", "c=1", "b=0"}) {
			t.Errorf("pending reverse order: %v", got)
		}
		if m, _, ok, err := tx.RandomMember("z", false, func(m string) bool { return m != "d" && m != "a" }); err != nil || !ok || m != "d" {
			t.Errorf("random selection with proposed delete: %q %v %v", m, ok, err)
		}
		return nil
	}, func([]Op) (uint64, error) { t.Fatal("unexpected publication"); return 0, nil })
	if err != nil || dep != 12 {
		t.Fatalf("proposal dependency = %d, %v", dep, err)
	}
}
