package resp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
)

func toStrings(args [][]byte) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = string(a)
	}
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestReadCommand(t *testing.T) {
	tests := []struct {
		in   string
		want []string
	}{
		{"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", []string{"GET", "k"}},
		{"*1\r\n$0\r\n\r\n", []string{""}},
		{"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\na\r\nb\r\n", []string{"SET", "k", "a\r\nb"}},
		{"PING\r\n", []string{"PING"}},
		{"set  a   b\n", []string{"set", "a", "b"}},
	}
	for _, tt := range tests {
		args, err := NewReader(strings.NewReader(tt.in), 1<<20).ReadCommand()
		if err != nil {
			t.Fatalf("%q: %v", tt.in, err)
		}
		if got := toStrings(args); !equal(got, tt.want) {
			t.Fatalf("%q: got %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestPipelinedCommands(t *testing.T) {
	r := NewReader(strings.NewReader("*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\nPING\r\n"), 1<<20)
	for _, want := range [][]string{{"PING"}, {"ECHO", "hi"}, {"PING"}} {
		args, err := r.ReadCommand()
		if err != nil {
			t.Fatal(err)
		}
		if got := toStrings(args); !equal(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	if _, err := r.ReadCommand(); !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want EOF", err)
	}
}

func TestProtocolErrors(t *testing.T) {
	inputs := []string{
		"*1\r\n:5\r\n",
		"*1\r\n$3\r\nabcde\r\n",
		"*x\r\n",
		"*1\r\n$-5\r\n",
		"*1\r\n$2000000\r\n",
		"*9999999999\r\n",
		strings.Repeat("x", 70000) + "\r\n",
	}
	for _, in := range inputs {
		_, err := NewReader(strings.NewReader(in), 1<<20).ReadCommand()
		var pe *ProtocolError
		if !errors.As(err, &pe) {
			t.Errorf("%.20q: err = %v, want protocol error", in, err)
		}
	}
}

func TestLargeBulk(t *testing.T) {
	value := strings.Repeat("v", 200000)
	in := "*2\r\n$4\r\nECHO\r\n$200000\r\n" + value + "\r\n"
	args, err := NewReader(strings.NewReader(in), 1<<20).ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 2 || string(args[1]) != value {
		t.Fatal("large bulk string was not read correctly")
	}
}

func TestWriter(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.Simple("OK")
	w.Error("ERR bad\r\nthing")
	w.Integer(-42)
	w.Bulk([]byte("hi"))
	w.Null()
	w.Array(2)
	w.BulkString("a")
	w.Bulk(nil)
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "+OK\r\n-ERR bad  thing\r\n:-42\r\n$2\r\nhi\r\n$-1\r\n*2\r\n$1\r\na\r\n$0\r\n\r\n"
	if got := buf.String(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func FuzzReadCommand(f *testing.F) {
	seeds := []string{
		"*1\r\n$4\r\nPING\r\n",
		"PING\r\n",
		"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
		"*-1\r\n",
		"*1\r\n$5\r\nab",
		"$5\r\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data), 1<<16)
		plain := NewReader(bytes.NewReader(data), 1<<16)
		_, _ = r.br.Peek(min(len(data), readerBuffer))
		for range 64 {
			ready := r.Ready()
			buffered := r.Buffered()
			got, err := r.ReadCommand()
			want, other := plain.ReadCommand()
			if !slices.EqualFunc(got, want, bytes.Equal) || (err == nil) != (other == nil) || err != nil && err.Error() != other.Error() {
				t.Fatalf("buffered %q, %v; streaming %q, %v", got, err, want, other)
			}
			if ready && r.Buffered() > buffered {
				t.Fatal("ready command needed more input")
			}
			if err != nil {
				return
			}
		}
	})
}

func TestReadyOwnership(t *testing.T) {
	const cmd = "*3\n$3\r\nSET\r\n$0\r\n\r\n$4\na\r\nb\r\n"
	r := NewReader(strings.NewReader(strings.Repeat(cmd, 2000)), 16)
	_, _ = r.br.Peek(len(cmd))
	before := r.Buffered()
	for range 2 {
		if !r.Ready() || r.Buffered() != before {
			t.Fatal("Ready consumed a command")
		}
	}
	args, err := r.ReadCommand()
	if err != nil || !equal(toStrings(args), []string{"SET", "", "a\r\nb"}) {
		t.Fatalf("got %q, %v", args, err)
	}
	for _, a := range args {
		if len(a) != cap(a) || a == nil {
			t.Fatalf("invalid bulk slice: %#v, capacity %d", a, cap(a))
		}
	}
	for range 1999 {
		r.Ready()
		if _, err := r.ReadCommand(); err != nil {
			t.Fatal(err)
		}
	}
	if !equal(toStrings(args), []string{"SET", "", "a\r\nb"}) {
		t.Fatalf("earlier command changed: %q", args)
	}
}

func TestReadyLimits(t *testing.T) {
	for _, input := range []string{"*1\r\n$9\r\n123456789\r\n", "*11\r\n" + strings.Repeat("$0\r\n\r\n", 11), "*1\n$1\na!!"} {
		r := NewReader(strings.NewReader(input), 8)
		_, _ = r.br.Peek(len(input))
		if !r.Ready() {
			t.Fatalf("not ready: %q", input)
		}
		r.Unauthenticated = true
		_, err := r.ReadCommand()
		var pe *ProtocolError
		if !errors.As(err, &pe) {
			t.Fatalf("%q: expected protocol error, got %v", input, err)
		}
	}
}

func BenchmarkReadPipeline16(b *testing.B) {
	for name, cmd := range map[string]string{
		"lpop": "*2\r\n$4\r\nLPOP\r\n$3\r\nhot\r\n",
		"zadd": "*4\r\n$4\r\nZADD\r\n$3\r\nhot\r\n$6\r\n123456\r\n$4\r\ntest\r\n",
		"mset": "*21\r\n$4\r\nMSET\r\n" + strings.Repeat("$6\r\n123456\r\n$3\r\nabc\r\n", 10),
	} {
		b.Run(name, func(b *testing.B) {
			payload := []byte(strings.Repeat(cmd, 16))
			var input bytes.Reader
			r := NewReader(&input, 1<<20)
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			for b.Loop() {
				input.Reset(payload)
				for i := range 16 {
					if i != 0 && !r.Ready() {
						b.Fatal("incomplete command")
					}
					if args, err := r.ReadCommand(); err != nil || len(args) == 0 {
						b.Fatalf("read: %q, %v", args, err)
					}
				}
			}
		})
	}
}

func TestReadyChunkBoundaries(t *testing.T) {
	var frames [16]string
	for i := range frames {
		frames[i] = fmt.Sprintf("*3\r\n$3\r\nSET\r\n$9\r\nk:%07d\r\n$3\r\nabc\r\n", i)
	}
	for _, size := range []int{1, 4, 16} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			var chunks []io.Reader
			for group := range slices.Chunk(frames[:], size) {
				chunks = append(chunks, strings.NewReader(strings.Join(group, "")))
			}
			r := NewReader(io.MultiReader(chunks...), 1<<20)
			for i := range frames {
				args, err := r.ReadCommand()
				want := []string{"SET", fmt.Sprintf("k:%07d", i), "abc"}
				if err != nil || !slices.Equal(toStrings(args), want) {
					t.Fatalf("command %d: got %q, %v; want %q", i, args, err, want)
				}
				if got, more := r.Ready(), (i+1)%size != 0; got != more {
					t.Fatalf("after command %d: Ready = %t, want %t", i, got, more)
				}
			}
		})
	}
}

func TestReady(t *testing.T) {
	tests := []struct {
		in   string
		want bool
	}{
		{"", false},
		{"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", true},
		{"*2\r\n$3\r\nGET\r\n$1\r\nk\r", false},
		{"*2\r\n$3\r\nGET\r\n", false},
		{"*2\r\n$3\r\nGET\r\n$10\r\nabc", false},
		{"*2", false},
		{"PING\r\n", true},
		{"PIN", false},
		{"*1\r\n:5\r\n", true},
		{"*x\r\n", true},
		{"*0\r\n", true},
	}
	for _, tt := range tests {
		r := NewReader(strings.NewReader(tt.in), 1<<20)
		_, _ = r.br.Peek(len(tt.in))
		if got := r.Ready(); got != tt.want {
			t.Fatalf("Ready(%q) = %v, want %v", tt.in, got, tt.want)
		}
	}
}
