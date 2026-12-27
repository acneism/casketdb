package bitcask

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
)

const (
	dataExt         = ".data"
	hintExt         = ".hint"
	lockName        = "LOCK"
	mergeDirName    = "merge"
	mergedMarker    = "MERGED"
	mirrorBlockSize = 64 << 10
)

type mirrorBlocks []*[mirrorBlockSize]byte

type dataFile struct {
	id      uint32
	f       *os.File
	size    int64
	written atomic.Int64
	readers []*os.File
	next    atomic.Uint32
	mm      []byte
	mem     atomic.Pointer[mirrorBlocks]
}

func fileName(id uint32, ext string) string {
	return fmt.Sprintf("%09d%s", id, ext)
}

func openDataFile(dir string, id uint32) (*dataFile, error) {
	path := filepath.Join(dir, fileName(id, dataExt))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, fileMode)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	readers, err := openReaders(path)
	if err != nil {
		f.Close()
		return nil, err
	}
	df := &dataFile{id: id, f: f, size: st.Size(), readers: readers}
	df.written.Store(df.size)
	return df, nil
}

func (df *dataFile) close() error {
	df.mem.Store(nil)
	var err error
	if df.mm != nil {
		err = munmap(df.mm)
		df.mm = nil
	}
	if cerr := df.f.Close(); err == nil {
		err = cerr
	}
	for _, r := range df.readers {
		r.Close()
	}
	return err
}

func (df *dataFile) reader() *os.File {
	if len(df.readers) == 0 {
		return df.f
	}
	return df.readers[df.next.Add(1)%uint32(len(df.readers))]
}

func (df *dataFile) read(offset int64, key []byte, valueSize uint32) ([]byte, Kind, error) {
	end := offset + recordSize(len(key), int(valueSize))
	buf, shared, err := df.recordBytes(offset, end)
	if err != nil {
		return nil, 0, err
	}
	h := decodeHeader(buf)
	if h.crc != crc32.Checksum(buf[4:], castagnoli) ||
		h.keyLen != uint32(len(key)) ||
		h.valueLen != valueSize ||
		!bytes.Equal(buf[headerSize:headerSize+len(key)], key) {
		return nil, 0, fmt.Errorf("%w: %s at offset %d", ErrCorrupt, fileName(df.id, dataExt), offset)
	}
	kind, value := splitStored(h.flags, buf[headerSize+len(key):])
	if shared {
		value = bytes.Clone(value)
	}
	return value, kind, nil
}

func parseID(name, ext string) (uint32, bool) {
	base, ok := strings.CutSuffix(name, ext)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(base, 10, 32)
	if err != nil || n == 0 {
		return 0, false
	}
	return uint32(n), true
}

func listIDs(dir, ext string) ([]uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		if id, ok := parseID(de.Name(), ext); ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func removeFiles(dir string, id uint32) error {
	for _, ext := range []string{dataExt, hintExt} {
		err := os.Remove(filepath.Join(dir, fileName(id, ext)))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (df *dataFile) recordBytes(off, end int64) (buf []byte, shared bool, err error) {
	if end <= int64(len(df.mm)) {
		return df.mm[off:end], true, nil
	}
	if end <= df.written.Load() {
		if p := df.mem.Load(); p != nil {
			buf, shared = p.read(off, end)
			return buf, shared, nil
		}
	}
	buf = make([]byte, end-off)
	return buf, false, readFull(df.reader(), buf, off)
}

func (blocks mirrorBlocks) read(off, end int64) ([]byte, bool) {
	first := blocks[off/mirrorBlockSize][off%mirrorBlockSize:]
	if n := end - off; n <= int64(len(first)) {
		return first[:n], true
	}
	buf := make([]byte, end-off)
	n := copy(buf, first)
	for i := off/mirrorBlockSize + 1; n < len(buf); i++ {
		n += copy(buf[n:], blocks[i][:])
	}
	return buf, false
}

func (df *dataFile) seal() {
	df.mem.Store(nil)
	if m, err := mmapFile(df.f, df.size); err == nil {
		df.mm = m
	}
}

func (df *dataFile) startMirror() error {
	blocks := make(mirrorBlocks, (df.size+mirrorBlockSize-1)/mirrorBlockSize)
	for i := range blocks {
		off := int64(i) * mirrorBlockSize
		blocks[i] = new([mirrorBlockSize]byte)
		if err := readFull(df.f, blocks[i][:min(df.size-off, mirrorBlockSize)], off); err != nil {
			return err
		}
	}
	df.mem.Store(&blocks)
	return nil
}

func (df *dataFile) mirror(b []byte, off int64) {
	p := df.mem.Load()
	if p == nil {
		return
	}
	if off != df.written.Load() {
		df.mem.Store(nil)
		return
	}
	blocks := *p
	for len(b) > 0 {
		i := off / mirrorBlockSize
		if i == int64(len(blocks)) {
			blocks = append(blocks, new([mirrorBlockSize]byte))
		}
		n := copy(blocks[i][off%mirrorBlockSize:], b)
		off += int64(n)
		b = b[n:]
	}
	if len(blocks) != len(*p) {
		df.mem.Store(new(blocks))
	}
}
