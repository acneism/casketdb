package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/bitcask"
	"github.com/acneism/casketdb/internal/replica"
	"github.com/acneism/casketdb/internal/testcert"
)

func TestInvalidSettingsFailBeforeOpen(t *testing.T) {
	for name, set := range map[string]func(*config){
		"maxclients":            func(c *config) { c.maxClients = -1 },
		"timeout":               func(c *config) { c.timeout = -time.Second },
		"proto-max-bulk-len":    func(c *config) { c.maxBulk = 0 },
		"max-file-size":         func(c *config) { c.opts.MaxFileSize = 0 },
		"logs":                  func(c *config) { c.opts.Logs = bitcask.MaxLogs + 1 },
		"raft-reads":            func(c *config) { c.raftReads = "unsupported" },
		"merge-ratio":           func(c *config) { c.opts.MergeRatio = math.NaN() },
		"merge-min-bytes":       func(c *config) { c.opts.MergeMinBytes = -1 },
		"merge-interval":        func(c *config) { c.opts.MergeInterval = -1 },
		"raft-id":               func(c *config) { c.raftPeers = "n=localhost:7000" },
		"raft-peers":            func(c *config) { c.raftID = "n" },
		"raft-max-clock-drift":  func(c *config) { c.raftDrift = math.Inf(1) },
		"raft-election-timeout": func(c *config) { c.raftTimeout = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := config{dir: filepath.Join(t.TempDir(), "data"), opts: bitcask.DefaultOptions(), maxBulk: 512 << 20, fsync: "everysec", raftReads: "local", raftTimeout: time.Second, raftDrift: 0.1}
			set(&cfg)
			if err := run(slog.New(slog.DiscardHandler), cfg); err == nil || !strings.Contains(err.Error(), "-"+name) {
				t.Fatalf("invalid -%s: %v", name, err)
			}
			if _, err := os.Stat(cfg.dir); !os.IsNotExist(err) {
				t.Fatalf("touched the data directory: %v", err)
			}
		})
	}
}

func TestStandaloneRejectsReplicatedDatabase(t *testing.T) {
	dir := t.TempDir()
	db, err := bitcask.Open(dir, bitcask.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	db.MarkApplied(12)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := config{dir: dir, opts: bitcask.DefaultOptions(), maxBulk: 512 << 20, fsync: "everysec", raftReads: "local", raftTimeout: time.Second}
	if err := run(slog.New(slog.DiscardHandler), cfg); err == nil || !strings.Contains(err.Error(), "-raft-id") {
		t.Fatalf("standalone start on replicated data: %v", err)
	}
	db, err = bitcask.Open(dir, bitcask.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.DurableIndex() != 12 {
		t.Fatalf("durable index after failed start: %d", db.DurableIndex())
	}
}

func TestInvalidSystemPreventsStartup(t *testing.T) {
	for _, image := range []string{
		"", `null`, `{}`, `{"users":`, `{"users":{}}`,
		`{"users":{"default":["#not-a-secret"]}}`,
		`{"functions":"!"}`, `{"functions":"YmFk"}`,
		`{"users":{"default":null}}`,
		`{"users":{"default":["on"]},"users":null}`,
		`{"users":{"default":["on"]},"unknown":true}`,
		"{\"users\":{\"default\":[\"~\xff\"]}}",
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, "SYSTEM")
		if err := os.WriteFile(path, []byte(image), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg := config{dir: dir, opts: bitcask.DefaultOptions(), maxBulk: 512 << 20, fsync: "everysec", raftReads: "local", raftTimeout: time.Second, raftDrift: 0.1}
		err := run(slog.New(slog.DiscardHandler), cfg)
		if err == nil || !strings.Contains(err.Error(), "SYSTEM") || strings.Contains(err.Error(), "not-a-secret") {
			t.Errorf("invalid SYSTEM %q: %v", image, err)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != image {
			t.Fatal("startup changed SYSTEM")
		}
	}
}

func TestListen(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	for name, cfg := range map[string]config{
		"no address":                        {},
		"TLS address without a key":         {tlsAddr: "127.0.0.1:0", tlsCert: "server.crt"},
		"certificate without a TLS address": {addr: "127.0.0.1:0", tlsCert: "server.crt", tlsKey: "server.key"},
	} {
		if lns, err := listen(cfg, logger, true); err == nil {
			for _, ln := range lns {
				ln.Close()
			}
			t.Fatalf("%s: listen accepted the flags", name)
		}
	}
	ca := testcert.New(t, "casketdb test ca")
	cert, key := ca.Issue(t, "server", []string{"localhost"}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	lns, err := listen(config{tlsAddr: "127.0.0.1:0", tlsCert: cert, tlsKey: key}, logger, true)
	if err != nil || len(lns) != 1 {
		t.Fatalf("TLS only: %d listeners, %v", len(lns), err)
	}
	defer lns[0].Close()
	go func() {
		if c, err := lns[0].Accept(); err == nil {
			_ = c.(*tls.Conn).Handshake()
			c.Close()
		}
	}()
	pem, err := os.ReadFile(ca.File)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pem)
	conn, err := tls.Dial("tcp", lns[0].Addr().String(), &tls.Config{RootCAs: pool, ServerName: "localhost"})
	if err != nil {
		t.Fatalf("TLS handshake with the listener: %v", err)
	}
	conn.Close()
}

type closeFunc func() error

func (f closeFunc) Close() error { return f() }

func TestShutdown(t *testing.T) {
	db, err := bitcask.Open(t.TempDir(), bitcask.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	rep, err := replica.Open(db, replica.Config{ID: "n", Peers: map[string]string{"n": "127.0.0.1:0"}, Dir: t.TempDir(), Join: true})
	if err != nil {
		t.Fatal(errors.Join(err, db.Close()))
	}
	serverErr, dbErr := errors.New("server close"), errors.New("database close")
	srv := closeFunc(func() error {
		if err := rep.Promote("learner"); !errors.Is(err, replica.ErrChangeUnknown) {
			t.Errorf("membership change while draining clients: %v, want ErrChangeUnknown", err)
		}
		return serverErr
	})
	err = shutdown(nil, srv, rep, closeFunc(func() error { return errors.Join(dbErr, db.Close()) }))
	if !errors.Is(err, serverErr) || !errors.Is(err, dbErr) {
		t.Fatalf("shutdown lost a close error: %v", err)
	}
}

func TestServeMetrics(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	logger := slog.New(slog.NewTextHandler(&log, nil))
	metrics := &http.Server{}
	serveMetrics(logger, metrics, ln)
	if !strings.Contains(log.String(), net.ErrClosed.Error()) {
		t.Fatalf("missing metrics listener failure: %s", log.String())
	}
	log.Reset()
	if err := metrics.Close(); err != nil {
		t.Fatal(err)
	}
	serveMetrics(logger, metrics, ln)
	if log.Len() != 0 {
		t.Fatalf("logged a normal metrics shutdown: %s", log.String())
	}
}

func TestApplyEnv(t *testing.T) {
	fs := flag.NewFlagSet("casketdb", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:6379", "")
	peers := fs.String("raft-peers", "", "")
	join := fs.Bool("raft-join", false, "")
	timeout := fs.Duration("raft-election-timeout", time.Second, "")
	if err := fs.Parse([]string{"-addr", "0.0.0.0:7000"}); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		"CASKETDB_ADDR":                  "10.0.0.1:6379",
		"CASKETDB_RAFT_PEERS":            "n1=a:1,n2=b:2",
		"CASKETDB_RAFT_JOIN":             "true",
		"CASKETDB_RAFT_ELECTION_TIMEOUT": "2s",
	}
	lookup := func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
	shadowed, err := applyEnv(fs, lookup)
	if err != nil {
		t.Fatal(err)
	}
	if *addr != "0.0.0.0:7000" || *peers != "n1=a:1,n2=b:2" || !*join || *timeout != 2*time.Second {
		t.Fatalf("addr %q, peers %q, join %v, timeout %v", *addr, *peers, *join, *timeout)
	}
	if len(shadowed) != 1 || shadowed[0] != "CASKETDB_ADDR" {
		t.Fatalf("shadowed = %v, want [CASKETDB_ADDR]", shadowed)
	}
	fresh := flag.NewFlagSet("casketdb", flag.ContinueOnError)
	fresh.Duration("raft-election-timeout", time.Second, "")
	env["CASKETDB_RAFT_ELECTION_TIMEOUT"] = "soon"
	if _, err := applyEnv(fresh, lookup); err == nil || !strings.Contains(err.Error(), "CASKETDB_RAFT_ELECTION_TIMEOUT") {
		t.Fatalf("bad duration: %v", err)
	}
}

func TestRelog(t *testing.T) {
	src, dst := t.TempDir(), filepath.Join(t.TempDir(), "relogged")
	opts := bitcask.DefaultOptions()
	opts.Logs = 2
	db, err := bitcask.Open(src, opts)
	if err != nil {
		t.Fatal(err)
	}
	ops := []bitcask.Op{{Key: "t", Value: []byte("gen00000"), Kind: 0x84}}
	expireAt := time.Now().Add(time.Hour).UnixMilli()
	for i := range 300 {
		ops = append(ops, bitcask.Op{Key: fmt.Sprintf("k%d", i), Value: []byte("v"), ExpireAt: expireAt},
			bitcask.Op{Key: "t", Member: fmt.Sprintf("f%d", i), IsMember: true, Value: []byte("m")})
	}
	if err := db.Apply(ops, 0); err != nil {
		t.Fatal(err)
	}
	const system = `{"users":{"default":["on","nopass","~*","+@all"]}}`
	if err := db.SetSystem([]byte(system)); err != nil {
		t.Fatal(err)
	}
	db.MarkApplied(42)
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := config{dir: src, relogTo: dst, opts: bitcask.DefaultOptions()}
	cfg.opts.Logs = 8
	logger := slog.New(slog.DiscardHandler)
	if err := relog(logger, cfg); err != nil {
		t.Fatal(err)
	}
	if err := relog(logger, cfg); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatalf("second copy into the same directory: %v", err)
	}
	dump := func(dir string) (map[string]string, *bitcask.DB) {
		db, err := bitcask.Open(dir, bitcask.DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		m := map[string]string{}
		if err := db.Dump(func(op bitcask.Op) error {
			m[op.Key+"/"+op.Member] = fmt.Sprintf("%s %d %d", op.Value, op.ExpireAt, op.Kind)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return m, db
	}
	before, _ := dump(src)
	after, copied := dump(dst)
	if len(before) != 601 || !maps.Equal(before, after) {
		t.Fatalf("copied %d records, the source has %d", len(after), len(before))
	}
	if st := copied.Stats(); st.Logs != 8 || string(copied.System()) != system || copied.DurableIndex() != 42 {
		t.Fatalf("copy has %d logs, system %q, durable index %d", st.Logs, copied.System(), copied.DurableIndex())
	}
}
