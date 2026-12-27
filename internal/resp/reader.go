package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
)

const (
	maxInline    = 64 << 10
	maxArgs      = 1 << 20
	smallBulk    = 64 << 10
	readerBuffer = 16 << 10
	slabSize     = 16 << 10
	slabMaxBulk  = 1 << 10
	guestArgs    = 10
	guestBulk    = 16 << 10
)

type ProtocolError struct {
	Msg string
}

func (e *ProtocolError) Error() string {
	return "Protocol error: " + e.Msg
}

type Reader struct {
	Unauthenticated bool

	br      *bufio.Reader
	maxBulk int
	slab    []byte
	ready   int
	bulks   [32]struct{ start, end int }
}

func NewReader(r io.Reader, maxBulk int) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, readerBuffer), maxBulk: maxBulk}
}

func (r *Reader) Buffered() int {
	return r.br.Buffered()
}

func (r *Reader) Watch() error {
	for {
		if _, err := r.br.Peek(r.br.Buffered() + 1); err != nil {
			return err
		}
	}
}

func (r *Reader) Ready() bool {
	if r.ready != 0 {
		return true
	}
	if r.br.Buffered() == 0 {
		return false
	}
	b, _ := r.br.Peek(r.br.Buffered())
	line, rest := cutLine(b)
	if line == nil {
		return false
	}
	if len(line) == 0 || line[0] != '*' {
		return true
	}
	n, ok := parseInt(line[1:])
	if !ok || n <= 0 || n > maxArgs {
		return true
	}
	for i := range n {
		line, rest = cutLine(rest)
		if line == nil {
			return false
		}
		if len(line) == 0 || line[0] != '$' {
			return true
		}
		size, ok := parseInt(line[1:])
		if !ok || size < 0 || size > r.maxBulk {
			return true
		}
		if size > len(rest)-2 {
			return false
		}
		if rest[size] != '\r' || rest[size+1] != '\n' {
			return true
		}
		if i < len(r.bulks) {
			start := len(b) - len(rest)
			r.bulks[i].start, r.bulks[i].end = start, start+size
		}
		rest = rest[size+2:]
	}
	if n <= len(r.bulks) {
		r.ready = n
	}
	return true
}

func cutLine(b []byte) (line, rest []byte) {
	i := bytes.IndexByte(b, '\n')
	if i < 0 {
		return nil, nil
	}
	return trimCR(b[:i]), b[i+1:]
}

func trimCR(line []byte) []byte {
	if n := len(line); n > 0 && line[n-1] == '\r' {
		return line[:n-1]
	}
	return line
}

func (r *Reader) readReady(n int) ([][]byte, error) {
	end := r.bulks[n-1].end + 2
	b, err := r.br.Peek(end)
	if err != nil {
		return nil, err
	}
	args := make([][]byte, n)
	for i, span := range r.bulks[:n] {
		size := span.end - span.start
		args[i] = r.alloc(max(1, size))[:size:size]
		copy(args[i], b[span.start:span.end])
	}
	_, err = r.br.Discard(end)
	return args, err
}

func (r *Reader) ReadCommand() ([][]byte, error) {
	if n := r.ready; n > 0 {
		r.ready = 0
		if !r.Unauthenticated {
			return r.readReady(n)
		}
	}
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, nil
	}
	if line[0] != '*' {
		return inline(line), nil
	}
	n, ok := parseInt(line[1:])
	if !ok || n > maxArgs {
		return nil, &ProtocolError{"invalid multibulk length"}
	}
	if r.Unauthenticated && n > guestArgs {
		return nil, &ProtocolError{"unauthenticated multibulk length"}
	}
	if n <= 0 {
		return nil, nil
	}
	args := make([][]byte, 0, min(n, 1024))
	for range n {
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		if len(line) == 0 || line[0] != '$' {
			got := "EOL"
			if len(line) > 0 {
				got = fmt.Sprintf("'%c'", line[0])
			}
			return nil, &ProtocolError{"expected '$', got " + got}
		}
		size, ok := parseInt(line[1:])
		if !ok || size < 0 || size > r.maxBulk {
			return nil, &ProtocolError{"invalid bulk length"}
		}
		if r.Unauthenticated && size > guestBulk {
			return nil, &ProtocolError{"unauthenticated bulk length"}
		}
		b, err := r.readBulk(size)
		if err != nil {
			return nil, err
		}
		args = append(args, b)
	}
	return args, nil
}

func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		buf := append([]byte(nil), line...)
		for errors.Is(err, bufio.ErrBufferFull) {
			if len(buf) > maxInline {
				return nil, &ProtocolError{"too big inline request"}
			}
			line, err = r.br.ReadSlice('\n')
			buf = append(buf, line...)
		}
		line = buf
	}
	if err != nil {
		return nil, err
	}
	if len(line) > maxInline {
		return nil, &ProtocolError{"too big inline request"}
	}
	return trimCR(line[:len(line)-1]), nil
}

func (r *Reader) readBulk(n int) ([]byte, error) {
	var b []byte
	if n <= smallBulk {
		b = r.alloc(n + 2)
		if _, err := io.ReadFull(r.br, b); err != nil {
			return nil, err
		}
	} else {
		var buf bytes.Buffer
		if _, err := io.CopyN(&buf, r.br, int64(n)+2); err != nil {
			return nil, err
		}
		b = buf.Bytes()
	}
	if b[n] != '\r' || b[n+1] != '\n' {
		return nil, &ProtocolError{"invalid bulk terminator"}
	}
	return b[:n:n], nil
}

func inline(line []byte) [][]byte {
	fields := bytes.Fields(line)
	args := make([][]byte, len(fields))
	for i, f := range fields {
		args[i] = append([]byte(nil), f...)
	}
	return args
}

func parseInt(b []byte) (int, bool) {
	neg := false
	if len(b) > 0 && b[0] == '-' {
		neg = true
		b = b[1:]
	}
	if len(b) == 0 || len(b) > 18 {
		return 0, false
	}
	var n int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	if n > math.MaxInt {
		return 0, false
	}
	if neg {
		n = -n
	}
	return int(n), true
}

func (r *Reader) alloc(n int) []byte {
	if n > slabMaxBulk {
		return make([]byte, n)
	}
	if len(r.slab) < n {
		r.slab = make([]byte, slabSize)
	}
	b := r.slab[:n:n]
	r.slab = r.slab[n:]
	return b
}
