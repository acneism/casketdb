package server

import (
	"bufio"
	"bytes"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/bitcask"
	"github.com/acneism/casketdb/internal/resp"
)

func batchReplies(t *testing.T, s *Server, proto int, args ...[]string) *testConn {
	t.Helper()
	batch := make([]queued, len(args))
	for i, cmd := range args {
		for _, arg := range cmd {
			batch[i].args = append(batch[i].args, []byte(arg))
		}
		batch[i].cmd = commands[strings.ToLower(cmd[0])]
	}
	var buf bytes.Buffer
	w := resp.NewWriter(&buf)
	w.Proto = proto
	s.runBatch(&client{w: w, user: s.autoUser()}, batch)
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	return &testConn{t: t, r: bufio.NewReader(&buf)}
}

func TestBatchACLChange(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	admin := dial(t, addr)
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "on", "nopass", "~*", "+@all")
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	var buf bytes.Buffer
	c := &client{conn: conn, w: resp.NewWriter(&buf), user: srv.users.get("app")}
	collect := func(keys ...string) []queued {
		t.Helper()
		var batch []queued
		for _, key := range keys {
			args := [][]byte{[]byte("MSET"), []byte(key), []byte("v")}
			cmd, ok := srv.batchable(c, args)
			if !ok {
				t.Fatal("expected MSET to be batchable")
			}
			batch = append(batch, queued{cmd: cmd, args: args})
		}
		return batch
	}
	batch := collect("a", "b", "c")
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "resetkeys", "~b")
	srv.runBatch(c, batch)
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	r := testConn{t: t, r: bufio.NewReader(&buf)}
	r.expectRead(errReply("NOPERM No permissions to access a key"))
	r.expectRead(status("OK"))
	r.expectRead(errReply("NOPERM No permissions to access a key"))
	admin.expect([]any{nil, "v", nil}, "MGET", "a", "b", "c")
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "~*")
	batch = collect("d", "e")
	admin.expect(int64(1), "ACL", "DELUSER", "app")
	srv.runBatch(c, batch)
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	if !c.quit || buf.Len() != 0 || r.r.Buffered() != 0 {
		t.Fatal("deleted user was not disconnected before the batch")
	}
	admin.expect(int64(0), "EXISTS", "d", "e")
}

func TestBatchACLChangeBeforeExecution(t *testing.T) {
	locked, resume := make(chan struct{}), make(chan struct{})
	var pause atomic.Bool
	opts := bitcask.DefaultOptions()
	opts.MergeInterval, opts.ExpireInterval = 0, 0
	opts.Now = func() time.Time {
		if pause.Swap(false) {
			close(locked)
			<-resume
		}
		return testClock.Now()
	}
	db, err := bitcask.Open(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(db, Config{})
	defer stopServer(t, srv, db)
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	var buf bytes.Buffer
	c := &client{conn: conn, w: resp.NewWriter(&buf), user: srv.autoUser()}
	batch := []queued{
		{cmd: commands["set"], args: [][]byte{[]byte("SET"), []byte("k"), []byte("10")}},
		{cmd: commands["incr"], args: [][]byte{[]byte("INCR"), []byte("k")}},
	}
	pause.Store(true)
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.runBatch(c, batch)
	}()
	select {
	case <-locked:
	case <-done:
		t.Fatal("batch did not enter a transaction")
	}
	msg := srv.users.setUser("default", []string{"-set"})
	close(resume)
	<-done
	if msg != "" {
		t.Fatal(msg)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	r := testConn{t: t, r: bufio.NewReader(&buf)}
	r.expectRead(errReply("NOPERM User default has no permissions to run the 'set' command"))
	r.expectRead(int64(1))
}

func TestCollectionBatch(t *testing.T) {
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	defer func() { stopServer(t, srv, db) }()
	c := dial(t, addr)
	long := strings.Repeat("z", maxListpackItem+1)
	r := batchReplies(t, srv, 2, []string{"LPUSH", "l", "a", "b"}, []string{"lpush", "l", long, "d"})
	r.expectRead(int64(2))
	r.expectRead(int64(4))
	c.expect(int64(1), "PEXPIRE", "l", "200")
	r = batchReplies(t, srv, 2, []string{"LPOP", "l"}, []string{"LPOP", "l"})
	r.expectRead("d")
	r.expectRead(long)
	r = batchReplies(t, srv, 2, []string{"RPUSH", "l", "e"}, []string{"RPUSH", "l", "f"})
	r.expectRead(int64(3))
	r.expectRead(int64(4))
	c.expect(int64(200), "PTTL", "l")
	r = batchReplies(t, srv, 2, []string{"SADD", "s", long, "a"}, []string{"SADD", "s", "a", "b"})
	r.expectRead(int64(2))
	r.expectRead(int64(1))
	c.expect(status("OK"), "WATCH", "s")
	r = batchReplies(t, srv, 2, []string{"SADD", "s", long}, []string{"SADD", "s", "b"})
	r.expectRead(int64(0))
	r.expectRead(int64(0))
	c.expect(status("OK"), "MULTI")
	c.expect(status("QUEUED"), "SCARD", "s")
	c.expect([]any{int64(3)}, "EXEC")
	r = batchReplies(t, srv, 2, []string{"ZADD", "z", "5", "b"}, []string{"ZADD", "z", "2", long}, []string{"ZADD", "z", "2", "b"}, []string{"ZADD", "z", "2", "a"})
	for _, want := range []int64{1, 1, 0, 1} {
		r.expectRead(want)
	}
	c.expect(int64(1), "PEXPIRE", "z", "500")
	r = batchReplies(t, srv, 3, []string{"ZPOPMIN", "z"}, []string{"ZPOPMIN", "z"})
	r.expectRead([]any{"a", respDouble("2")})
	r.expectRead([]any{"b", respDouble("2")})
	stopServer(t, srv, db)
	srv, db, addr = startServer(t, dir)
	c = dial(t, addr)
	testClock.Advance(199 * time.Millisecond)
	c.expect(strs("b", "a", "e", "f"), "LRANGE", "l", "0", "-1")
	c.expect(int64(301), "PTTL", "z")
	testClock.Advance(time.Millisecond)
	c.expect(int64(0), "EXISTS", "l")
	r = batchReplies(t, srv, 2, []string{"ZPOPMAX", "z"}, []string{"ZPOPMAX", "z"})
	r.expectRead(strs(long, "2"))
	r.expectRead([]any{})
	r = batchReplies(t, srv, 2, []string{"SPOP", "s"}, []string{"SPOP", "s"}, []string{"SPOP", "s"}, []string{"SPOP", "s"})
	remaining := map[any]bool{long: true, "a": true, "b": true}
	for range 3 {
		v := r.read()
		if !remaining[v] {
			t.Fatalf("unexpected or duplicate pop: %v", v)
		}
		delete(remaining, v)
	}
	r.expectRead(nil)
	c.expect(int64(0), "EXISTS", "s", "z")
}

func TestPipelineFlushBeforePartialCommand(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	get := encode("GET", "k")
	for _, tt := range []struct {
		cmd  string
		want status
	}{{encode("SET", "k", "v"), "OK"}, {encode("PING"), "PONG"}} {
		if _, err := c.conn.Write([]byte(tt.cmd + get[:len(get)-1])); err != nil {
			t.Fatal(err)
		}
		if err := c.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		c.expectRead(tt.want)
		if _, err := c.conn.Write([]byte{'\n'}); err != nil {
			t.Fatal(err)
		}
		c.expectRead("v")
	}
}

func TestBatchSetRecovery(t *testing.T) {
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	defer func() { stopServer(t, srv, db) }()
	c := dial(t, addr)
	c.expect(status("OK"), "SET", "ttl", "old", "PX", "60000")
	c.expect(int64(1), "LPUSH", "list", "element")
	c.expect(int64(1), "HSET", "hash", "field", strings.Repeat("x", maxListpackItem+1))
	c.expect("hashtable", "OBJECT", "ENCODING", "hash")

	sets := func(batch ...[]string) {
		t.Helper()
		r := batchReplies(t, srv, 2, batch...)
		for range batch {
			r.expectRead(status("OK"))
		}
	}
	sets(
		[]string{"SET", "ttl", "new"},
		[]string{"SET", "list", "str"},
		[]string{"SET", "k", "first"},
		[]string{"SET", "hash", "flat"},
		[]string{"SET", "k", "last"},
		[]string{"SET", "empty", ""},
		[]string{"SET", "\x00", "\x00v"},
	)
	c.expect(int64(-1), "PTTL", "ttl")
	c.expect(strs("new", "str", "flat", "last", "", "\x00v"), "MGET", "ttl", "list", "hash", "k", "empty", "\x00")
	sets([]string{"SET", "k", "one"}, []string{"SET", "k", "two"}, []string{"SET", "k", "three"})
	c.expect("three", "GET", "k")

	r := batchReplies(t, srv, 2,
		[]string{"SET", "k", "no", "NX"},
		[]string{"SET", "count", "1"},
		[]string{"INCR", "count"},
		[]string{"SET", "exp", "v", "PX", "60000"},
	)
	r.expectRead(nil)
	r.expectRead(status("OK"))
	r.expectRead(int64(2))
	r.expectRead(status("OK"))
	check := func() {
		t.Helper()
		c.expect(strs("new", "str", "flat", "three", "", "\x00v", "2", "v"), "MGET", "ttl", "list", "hash", "k", "empty", "\x00", "count", "exp")
		c.expect(int64(-1), "PTTL", "ttl")
		c.expect(int64(60000), "PTTL", "exp")
	}
	check()
	if err := db.Merge(); err != nil {
		t.Fatal(err)
	}
	stopServer(t, srv, db)
	srv, db, addr = startServer(t, dir)
	c = dial(t, addr)
	check()
}

func TestBatchMSet(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	c.expect(status("OK"), "SET", "a", "ttl", "PX", "500")
	r := batchReplies(t, srv, 2, []string{"MSET", "a", "1", "b", "2", "a", "3"}, []string{"MSET", "b", "4"})
	r.expectRead(status("OK"))
	r.expectRead(status("OK"))
	c.expect(strs("3", "4"), "MGET", "a", "b")
	c.expect(int64(-1), "PTTL", "a")
	r = batchReplies(t, srv, 2, []string{"MSET", "a", "wrong", "b"}, []string{"MSET", "b", "5"})
	r.expectRead(errReply("ERR wrong number of arguments for 'mset' command"))
	r.expectRead(status("OK"))
	c.expect(strs("3", "5"), "MGET", "a", "b")
	r = batchReplies(t, srv, 2, []string{"MSET", "a", "6", "b", "7"}, []string{"INCR", "a"}, []string{"MSETNX", "a", "8", "c", "9"})
	r.expectRead(status("OK"))
	r.expectRead(int64(7))
	r.expectRead(int64(0))
	c.expect([]any{"7", "7", nil}, "MGET", "a", "b", "c")
}

func TestBatchFallback(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	r := batchReplies(t, srv, 2, []string{"ZADD", "z", "1", "a"}, []string{"ZADD", "z", "bad", "b"}, []string{"ZADD", "z", "3", "c"})
	r.expectRead(int64(1))
	r.expectRead(errReply(errNotFloat))
	r.expectRead(int64(1))
	r = batchReplies(t, srv, 2, []string{"LPOP", "z"}, []string{"LPOP", "z"})
	r.expectRead(errReply(errWrongType))
	r.expectRead(errReply(errWrongType))
	r = batchReplies(t, srv, 2, []string{"ZPOPMIN", "z", "0"}, []string{"ZPOPMIN", "z", "1"})
	r.expectRead([]any{})
	r.expectRead(strs("a", "1"))
	r = batchReplies(t, srv, 2, []string{"LPUSH", "a", "0"}, []string{"LPUSH", "b", "1"}, []string{"RPUSH", "a", "2", "3"})
	r.expectRead(int64(1))
	r.expectRead(int64(1))
	r.expectRead(int64(3))
	r = batchReplies(t, srv, 2, []string{"LPOP", "a", "2"}, []string{"LPOP", "a"})
	r.expectRead(strs("0", "2"))
	r.expectRead("3")
	r = batchReplies(t, srv, 2, []string{"RPOP", "b"}, []string{"RPOP", "b"})
	r.expectRead("1")
	r.expectRead(nil)
	c.expect(strs("c", "3"), "ZRANGE", "z", "0", "-1", "WITHSCORES")
}

func TestBatchListpackConversion(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	for _, name := range []string{"SADD", "ZADD", "LPUSH"} {
		var args [][]string
		for i := range maxListpackLen + 8 {
			m := strconv.Itoa(i)
			cmd := []string{name, name, m}
			if name == "ZADD" {
				cmd = append(cmd, m)
			}
			args = append(args, cmd)
		}
		r := batchReplies(t, srv, 2, args...)
		for i := range args {
			if name == "LPUSH" {
				r.expectRead(int64(i + 1))
			} else {
				r.expectRead(int64(1))
			}
		}
	}
	c.expect(int64(maxListpackLen+8), "SCARD", "SADD")
	c.expect(int64(maxListpackLen+8), "ZCARD", "ZADD")
	c.expect(int64(maxListpackLen+8), "LLEN", "LPUSH")
}
