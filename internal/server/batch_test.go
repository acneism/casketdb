package server

import (
	"bufio"
	"bytes"
	"strconv"
	"strings"
	"testing"
	"time"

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
	s.runBatch(&client{w: w}, batch)
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	return &testConn{t: t, r: bufio.NewReader(&buf)}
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
