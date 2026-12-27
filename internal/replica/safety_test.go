package replica

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/bitcask"
	"github.com/acneism/casketdb/internal/clock"
	"github.com/acneism/raft"
	"github.com/acneism/raft/node"
)

func testFSM(t *testing.T, logs int) *bitcaskFSM {
	t.Helper()
	return testFSMWithOptions(t, logs, bitcask.DefaultOptions())
}

func testFSMWithOptions(t *testing.T, logs int, opts bitcask.Options) *bitcaskFSM {
	t.Helper()
	dir := t.TempDir()
	if logs == 0 {
		must(t, os.WriteFile(filepath.Join(dir, "000000001.data"), nil, 0o600))
	}
	opts.Logs = logs
	db, err := bitcask.Open(dir, opts)
	must(t, err)
	t.Cleanup(func() { must(t, db.Close()) })
	f, err := newBitcaskFSM(db, t.TempDir())
	must(t, err)
	return f
}

func TestLeaderReplicatesExpiry(t *testing.T) {
	c := clock.NewManual(time.Unix(100, 0))
	nodes := newCluster(t, 3, false, func(tn *testNode) { tn.now = c.Now })
	l := leader(t, nodes)
	deadline := c.Now().Add(time.Minute).UnixMilli()
	meta := []byte("gen00001")
	must(t, l.node.Update(bitcask.Keys("hash", "temporary"), func(tx *bitcask.Tx) error {
		tx.PutKind("hash", bitcask.Table|4, meta, deadline)
		tx.PutMember("hash", "field", []byte("value"))
		tx.Put("temporary", []byte("old"), deadline)
		return nil
	}))
	eventually(t, "initial state", converged(nodes, "temporary", "old", 2))
	f := follower(nodes, l)
	f.stop(t)
	must(t, l.node.Update(bitcask.Keys("hash"), func(tx *bitcask.Tx) error {
		tx.PutKind("hash", bitcask.Table|4, meta, 0)
		return nil
	}))
	before := l.node.Status().Applied
	c.Advance(2 * time.Minute)
	eventually(t, "expiry in the leader log", func() bool {
		return l.db.Len() == 1 && l.node.Status().Applied > before
	})
	f.start(t)
	eventually(t, "persisted collection on restarted follower", func() bool {
		if f.node.Status().Applied < l.node.Status().Applied || f.db.Len() != 1 {
			return false
		}
		var got string
		err := f.node.View(bitcask.Keys("hash"), func(tx *bitcask.Tx) error {
			v, _, err := tx.GetMember("hash", "field")
			got = string(v)
			return err
		})
		return err == nil && got == "value"
	}, clusterState(nodes))
}

func TestExpiryClockJumps(t *testing.T) {
	start := time.Unix(10000, 0)
	clocks := make(map[*testNode]*clock.Manual)
	nodes := newCluster(t, 3, false, func(tn *testNode) {
		clocks[tn] = clock.NewManual(start)
		tn.now = clocks[tn].Now
		tn.reads = ReadLinearizable
	})
	l := leader(t, nodes)
	f := follower(nodes, l)
	deadline := start.Add(time.Minute).UnixMilli()
	meta := []byte("gen00001")
	pos := bitcask.ListMember(-1)
	must(t, l.node.Update(bitcask.Keys("queue", "temporary"), func(tx *bitcask.Tx) error {
		tx.PutKind("queue", bitcask.Table|bitcask.ListKind, meta, deadline)
		tx.PutMember("queue", pos, []byte("item"))
		tx.Put("temporary", []byte("live"), deadline)
		return nil
	}))
	eventually(t, "initial deadlines", converged(nodes, "temporary", "live", 2))
	clocks[f].Advance(time.Hour)
	if get(f, "temporary") != "" || get(l, "temporary") != "live" {
		t.Fatal("read visibility did not follow each node's clock")
	}
	must(t, f.db.Merge())
	clocks[f].Advance(-time.Hour)
	if get(f, "temporary") != "live" {
		t.Fatal("fast follower discarded an unexpired key during merge")
	}
	clocks[f].Advance(time.Hour)
	must(t, l.node.Update(bitcask.Keys("queue"), func(tx *bitcask.Tx) error {
		tx.PutKind("queue", bitcask.Table|bitcask.ListKind, meta, 0)
		return nil
	}))
	must(t, f.node.View(bitcask.Keys("queue"), func(tx *bitcask.Tx) error {
		v, ok, err := tx.GetMember("queue", pos)
		if err == nil && (!ok || string(v) != "item") {
			t.Fatalf("lost persisted list position on fast follower: %q", v)
		}
		return err
	}))
	clocks[l].Advance(time.Hour)
	eventually(t, "replicated expiry on slow voter", converged(nodes, "temporary", "", 1), clusterState(nodes))
	for _, c := range clocks {
		c.Advance(-2 * time.Hour)
	}
	if !converged(nodes, "temporary", "", 1)() {
		t.Fatal("a committed expiry reappeared after a backward clock jump")
	}
}

func TestRefusesBootstrapWithoutRaftState(t *testing.T) {
	for _, name := range []string{"keys", "system", "durable index"} {
		t.Run(name, func(t *testing.T) {
			db := testFSM(t, 2).db
			switch name {
			case "keys":
				must(t, db.Apply([]bitcask.Op{{Key: "k", Value: []byte("v")}}, 0))
			case "system":
				must(t, db.SetSystem([]byte("users")))
			case "durable index":
				db.MarkApplied(42)
				must(t, db.Sync())
			}
			for _, join := range []bool{false, true} {
				cfg := Config{ID: "n0", Peers: map[string]string{"n0": freeAddr(t)}, Dir: t.TempDir(), Join: join}
				n, err := Open(db, cfg)
				if n != nil {
					must(t, n.Close())
				}
				if !errors.Is(err, ErrNotEmpty) {
					t.Errorf("join=%v: Open = %v, want ErrNotEmpty", join, err)
				}
				hasState, err := node.HasState(cfg.Dir)
				must(t, err)
				if hasState {
					t.Errorf("join=%v: created raft state on rejected start", join)
				}
			}
		})
	}
}

func TestStandaloneRejectsRaftLogWithoutDurableMark(t *testing.T) {
	dir := t.TempDir()
	db := testFSM(t, 1).db
	must(t, CheckStandalone(db, dir))
	n, err := Open(db, Config{ID: "n", Peers: map[string]string{"n": freeAddr(t)}, Dir: dir})
	must(t, err)
	must(t, n.Close())
	other := testFSM(t, 1).db
	if err := CheckStandalone(other, dir); err == nil || !strings.Contains(err.Error(), "-raft-id") {
		t.Fatalf("standalone with existing Raft log: %v", err)
	}
}

func TestExclusiveRaftDirectory(t *testing.T) {
	db := testFSM(t, 1).db
	other := testFSM(t, 1).db
	cfg := Config{ID: "n", Peers: map[string]string{"n": freeAddr(t)}, Dir: t.TempDir(), Join: true}
	n, err := Open(db, cfg)
	must(t, err)
	cfg.Peers = map[string]string{"n": freeAddr(t)}
	n2, err := Open(other, cfg)
	if n2 != nil {
		must(t, n2.Close())
	}
	must(t, n.Close())
	if !errors.Is(err, bitcask.ErrLocked) {
		t.Fatalf("concurrent open: %v", err)
	}
	n, err = Open(db, cfg)
	must(t, err)
	must(t, n.Close())
}

func TestProposalSizeLimit(t *testing.T) {
	l := leader(t, newCluster(t, 1, false))
	value := strings.Repeat("x", 32)
	limit := len(encodeEntry(kindOps, []bitcask.Op{{Key: "k", Value: []byte(value)}}))
	l.node.maxProposalBytes = limit
	must(t, put(l, "k", value))
	before := l.node.Status().LastIndex
	for name, write := range map[string]func() error{
		"one byte over": func() error { return put(l, "k", value+"x") },
		"batch": func() error {
			return l.node.Update(bitcask.Keys("a", "b"), func(tx *bitcask.Tx) error {
				tx.Put("a", []byte(value[:16]), 0)
				tx.Put("b", []byte(value[:16]), 0)
				return nil
			})
		},
		"typed": func() error {
			return l.node.Update(bitcask.Keys("t"), func(tx *bitcask.Tx) error {
				tx.PutKind("t", 4, []byte(value), 0)
				return nil
			})
		},
		"system": func() error { return l.node.SetSystem(make([]byte, limit)) },
		"publish": func() error {
			_, err := l.node.Publish([]byte("ch"), []byte(value), false)
			return err
		},
	} {
		if err := write(); !errors.Is(err, ErrProposalTooLarge) {
			t.Errorf("%s: got %v, want ErrProposalTooLarge", name, err)
		}
	}
	if after := l.node.Status().LastIndex; after != before || l.db.Len() != 1 || l.db.System() != nil {
		t.Fatalf("rejected writes changed state: log %d -> %d, keys %d, system %q", before, after, l.db.Len(), l.db.System())
	}
	must(t, l.node.Update(bitcask.Keys("k"), func(tx *bitcask.Tx) error {
		got, ok, err := tx.Get("k")
		if err != nil || !ok || string(got) != value {
			t.Fatalf("value seen by next writer = %q, %v, %v", got, ok, err)
		}
		tx.Put("k", []byte("next"), 0)
		return nil
	}))
	if got := get(l, "k"); got != "next" {
		t.Fatalf("next write = %q", got)
	}
}

func snapshotList(logs int, files ...bitcask.SnapshotFile) []byte {
	b := appendFileList(nil, logs, len(files))
	for _, f := range files {
		b = appendFileEntry(b, f)
	}
	return b
}

func TestRejectsMalformedSnapshotList(t *testing.T) {
	file := func(name string) bitcask.SnapshotFile { return bitcask.SnapshotFile{Path: name, Size: 29} }
	data := file("log-000/000000001.data")
	legacy := file("000000001.data")
	for name, b := range map[string][]byte{
		"empty":            snapshotList(1),
		"trailing bytes":   append(snapshotList(1, data), 1),
		"duplicate":        snapshotList(1, data, data),
		"alias":            snapshotList(1, data, file("log-000/../log-000/000000001.data")),
		"mixed layouts":    snapshotList(1, legacy, data),
		"missing log":      snapshotList(2, data, file("SYSTEM")),
		"out of range log": snapshotList(1, file("log-001/000000001.data")),
		"metadata":         snapshotList(1, data, file("META")),
		"orphan hint":      snapshotList(1, data, file("log-000/000000002.hint")),
		"zero length":      snapshotList(1, bitcask.SnapshotFile{Path: data.Path}),
	} {
		if _, _, err := readFileList(bytes.NewReader(b)); !errors.Is(err, errSnapshot) {
			t.Errorf("%s: got %v, want errSnapshot", name, err)
		}
	}
}

func TestSnapshotRejectsShortenedSealedFile(t *testing.T) {
	from := testFSM(t, 1)
	must(t, from.Apply([]raft.Entry{entry(1, kindOps, bitcask.Op{Key: "a", Value: []byte("v")}, bitcask.Op{Key: "b", Value: []byte("v")})}))
	must(t, from.db.Merge())
	dir := t.TempDir()
	meta, err := from.Snapshot(dir)
	must(t, err)
	path := filepath.Join(dir, snapshotInfo)
	info, err := os.ReadFile(path)
	must(t, err)
	logs, files, err := readFileList(bytes.NewReader(info))
	must(t, err)
	files[0].Size /= 2
	must(t, os.WriteFile(path, snapshotList(logs, files...), 0o600))
	to := testFSM(t, 1)
	if err := to.Restore(node.SnapshotSource{Meta: meta, Dir: dir}); !errors.Is(err, errSnapshot) {
		t.Fatalf("shortened snapshot: %v, restored %d keys", err, to.db.Len())
	}
}

func TestBadSnapshotPreservesDatabase(t *testing.T) {
	from := testFSM(t, 2)
	must(t, from.Apply([]raft.Entry{
		entry(6, kindOps, bitcask.Op{Key: "new", Value: []byte("v")}),
		{Index: 7, Data: append([]byte{kindSystem}, "new system"...)},
	}))
	must(t, from.db.Merge())
	dir := t.TempDir()
	meta, err := from.Snapshot(dir)
	must(t, err)
	info, err := os.ReadFile(filepath.Join(dir, snapshotInfo))
	must(t, err)
	logs, files, err := readFileList(bytes.NewReader(info))
	must(t, err)
	withoutSystem := slices.DeleteFunc(slices.Clone(files), func(sf bitcask.SnapshotFile) bool { return sf.Path == "SYSTEM" })
	for _, tc := range []struct {
		name  string
		index uint64
		list  []byte
	}{
		{"empty", 7, snapshotList(logs)},
		{"duplicate", 7, snapshotList(logs, append(slices.Clone(files), files[0])...)},
		{"trailing", 7, append(slices.Clone(info), 0)},
		{"missing system", 7, snapshotList(logs, withoutSystem...)},
		{"invalid system", 7, info},
		{"index ahead", 8, info},
		{"index behind", 6, info},
		{"damaged data with hint", 7, info},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := node.SnapshotSource{Meta: meta, Dir: t.TempDir()}
			src.Meta.Index = tc.index
			copyDir(t, dir, src.Dir)
			must(t, os.WriteFile(filepath.Join(src.Dir, snapshotInfo), tc.list, 0o600))
			if tc.name == "damaged data with hint" {
				i := slices.IndexFunc(files, func(sf bitcask.SnapshotFile) bool { return strings.HasSuffix(sf.Path, ".hint") })
				if i < 0 {
					t.Fatal("expected a merged file")
				}
				path := filepath.Join(src.Dir, strings.TrimSuffix(files[i].Path, ".hint")+".data")
				b, err := os.ReadFile(path)
				must(t, err)
				b[len(b)-1] ^= 1
				must(t, os.WriteFile(path, b, 0o600))
			}
			opts := bitcask.DefaultOptions()
			if tc.name == "invalid system" {
				opts.ValidateSystem = func(b []byte) error {
					if string(b) == "new system" {
						return errors.New("bad SYSTEM")
					}
					return nil
				}
			}
			to := testFSMWithOptions(t, 1, opts)
			must(t, to.Apply([]raft.Entry{
				entry(1, kindOps, bitcask.Op{Key: "old", Value: []byte("kept")}),
				{Index: 2, Data: append([]byte{kindSystem}, "old system"...)},
			}))
			must(t, to.db.Sync())
			flushed := false
			to.db.WatchFlush(func() { flushed = true })
			if err := to.Restore(src); err == nil {
				t.Error("restored an invalid snapshot")
			}
			if flushed || to.applied.Load() != 2 || to.DurableIndex() != 2 || string(to.db.System()) != "old system" || get(&testNode{db: to.db}, "old") != "kept" {
				t.Errorf("changed target: flushed=%t applied=%d durable=%d system=%q", flushed, to.applied.Load(), to.DurableIndex(), to.db.System())
			}
		})
	}
}

func TestReadDuringSnapshotInstall(t *testing.T) {
	from, to := testFSM(t, 1), testFSM(t, 1)
	must(t, from.Apply([]raft.Entry{entry(2, kindOps, bitcask.Op{Key: "k", Value: []byte("new")})}))
	dir := t.TempDir()
	meta, err := from.Snapshot(dir)
	must(t, err)
	n := &Node{db: to.db, fsm: to}
	must(t, to.Apply([]raft.Entry{entry(1, kindOps, bitcask.Op{Key: "k", Value: []byte("old")})}))
	read := func() (value string, err error) {
		err = n.View(bitcask.Keys("k"), func(tx *bitcask.Tx) error {
			v, _, err := tx.Get("k")
			value = string(v)
			return err
		})
		return value, err
	}
	if v, err := read(); v != "old" || err != nil {
		t.Fatalf("before: %q, %v", v, err)
	}
	var during error
	to.db.WatchFlush(func() { _, during = read() })
	must(t, to.Restore(node.SnapshotSource{Meta: meta, Dir: dir}))
	if !errors.Is(during, ErrRestoring) {
		t.Fatalf("during: %v", during)
	}
	if v, err := read(); v != "new" || err != nil {
		t.Fatalf("after: %q, %v", v, err)
	}
}

func TestSnapshotOfEmptyKeyspace(t *testing.T) {
	from, to := testFSM(t, 2), testFSM(t, 1)
	for _, e := range []raft.Entry{
		{Index: 1, Type: raft.EntryNoop},
		entry(2, kindOps),
		{Index: 3, Data: encodePublish(1, []byte("ch"), nil, false)},
		{Index: 4, Data: append([]byte{kindSystem}, "users"...)},
		entry(5, kindFlush),
		{Index: 6, Type: raft.EntryConfChange},
	} {
		must(t, from.Apply([]raft.Entry{e}))
		dir := t.TempDir()
		meta, err := from.Snapshot(dir)
		must(t, err)
		must(t, to.Restore(node.SnapshotSource{Meta: meta, Dir: dir}))
		if meta.Index != e.Index || to.DurableIndex() != e.Index || to.db.Len() != 0 || !bytes.Equal(to.db.System(), from.db.System()) {
			t.Fatalf("after index %d: snapshot=%d, durable=%d, keys=%d, system=%q", e.Index, meta.Index, to.DurableIndex(), to.db.Len(), to.db.System())
		}
	}
}

func TestRestoreLegacySnapshotPrefix(t *testing.T) {
	from, to := testFSM(t, 0), testFSM(t, 2)
	must(t, from.Apply([]raft.Entry{entry(1, kindOps, bitcask.Op{Key: "k", Value: []byte("before")})}))
	must(t, from.db.Merge())
	dir := t.TempDir()
	meta, err := from.Snapshot(dir)
	must(t, err)
	must(t, from.Apply([]raft.Entry{entry(2, kindOps, bitcask.Op{Key: "k", Value: []byte("after")})}))
	must(t, from.db.Sync())
	for range 2 {
		must(t, to.Restore(node.SnapshotSource{Meta: meta, Dir: dir}))
		if got := get(&testNode{db: to.db}, "k"); got != "before" || to.DurableIndex() != 1 {
			t.Fatalf("restored k=%q, durable=%d", got, to.DurableIndex())
		}
	}
}
