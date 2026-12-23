package files

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	chunkers "github.com/PlakarKorp/go-cdc-chunkers"
	_ "github.com/PlakarKorp/go-cdc-chunkers/chunkers/fastcdc"
)

// Content-defined chunks: cuts follow the bytes, so an edit moves only the
// cuts near it and the rest of the file keeps its chunks. On real source and
// dependency archives this size finds as much reuse as comparing the
// archives member by member. A chunk list is derived data: only whole files
// are named, kept or trusted, and every download still checks the whole
// digest.
const (
	minChunk = 64 << 10
	avgChunk = 256 << 10
	maxChunk = 1 << 20

	chunkRecord = sha256.Size + 4 // its SHA-256, then its length
	// The version names the cuts. Machines on another one would only find
	// less to reuse.
	chunkAlgorithm = "fastcdc-v1.0.0"
)

type chunk struct {
	sum  [sha256.Size]byte
	size int64
}

// cutChunks calls emit with each chunk's record, in order.
func cutChunks(r io.Reader, emit func([]byte) error) error {
	c, err := chunkers.NewChunker(chunkAlgorithm, r, &chunkers.ChunkerOpts{MinSize: minChunk, NormalSize: avgChunk, MaxSize: maxChunk})
	if err != nil {
		return err
	}
	for {
		data, err := c.Next() // the last chunk can arrive with io.EOF
		if err != nil && err != io.EOF {
			return err
		}
		if len(data) > 0 {
			sum := sha256.Sum256(data)
			if err := emit(binary.BigEndian.AppendUint32(sum[:], uint32(len(data)))); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}

// readChunk reads one record. Its error is io.EOF only at the end of the list.
func readChunk(r io.Reader) (chunk, error) {
	var b [chunkRecord]byte
	var c chunk
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return c, err
	}
	copy(c.sum[:], b[:])
	c.size = int64(binary.BigEndian.Uint32(b[sha256.Size:]))
	if c.size <= 0 || c.size > maxChunk {
		return c, ErrIntegrity
	}
	return c, nil
}

// listWindow is how much of a file one chunk list covers. The reader asks for
// the next one as it starts fetching this one, so the source cuts just ahead
// of what it sends and both reads share the page cache.
const listWindow = 64 << 20

var errWindow = errors.New("chunk list window is full")

// serveChunks lists the chunks of the next window of f, from the offset the
// reader names. Cuts depend only on nearby bytes, so any offset will do.
func serveChunks(w http.ResponseWriter, r *http.Request, f *os.File) {
	from, err := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
	if err != nil || from < 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "from must be a byte offset")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	flush := http.NewResponseController(w)
	listed := 0
	err = cutChunks(io.NewSectionReader(f, from, math.MaxInt64-from), func(record []byte) error {
		if _, err := w.Write(record); err != nil {
			return err
		}
		if listed += int(binary.BigEndian.Uint32(record[sha256.Size:])); listed >= listWindow {
			return errWindow
		}
		return flush.Flush() // a slow disk still shows progress
	})
	if err != nil && err != errWindow {
		panic(http.ErrAbortHandler) // a cut list must not end like a whole one
	}
}

// cutter cuts a download beside it as its bytes arrive, so the list costs no
// second read and no wait. It counts only once the whole file's digest does.
type cutter struct {
	in   chan []byte
	rest []byte
	n    int64
	done chan []byte // the list, or nil if the cut failed
}

func newCutter() *cutter {
	c := &cutter{in: make(chan []byte, 64), done: make(chan []byte, 1)}
	go func() {
		var list []byte
		if cutChunks(c, func(record []byte) error { list = append(list, record...); return nil }) != nil {
			list = nil
			for range c.in { // keep the download moving
			}
		}
		c.done <- list
	}()
	return c
}

func (c *cutter) add(b []byte) {
	c.in <- bytes.Clone(b)
	c.n += int64(len(b))
}

// Read feeds cutChunks.
func (c *cutter) Read(b []byte) (int, error) {
	for len(c.rest) == 0 {
		var ok bool
		if c.rest, ok = <-c.in; !ok {
			return 0, io.EOF
		}
	}
	n := copy(b, c.rest)
	c.rest = c.rest[n:]
	return n, nil
}

// finish ends the cut and returns the list of a file of size bytes, or nil
// if c missed any.
func (c *cutter) finish(size int64) []byte {
	close(c.in)
	if list := <-c.done; c.n == size {
		return list
	}
	return nil
}

// chunkIndex finds chunks in the files this machine downloaded and still
// caches. Each file's list is kept in chunks/SHA256 beside files/. Memory
// holds one chunk in sampleEvery and each file's lowest, enough to notice
// that a download resembles a file; only then is that file's list read.
type chunkIndex struct {
	root    string
	load    sync.Once
	mu      sync.Mutex
	samples map[[16]byte]string // half a chunk's SHA-256 to its file's SHA-256
}

const sampleEvery = 16

// chunkAt is a listed chunk and where the cache may hold it.
type chunkAt struct {
	chunk
	file string
	off  int64
}

func newChunkIndex(root string) *chunkIndex {
	return &chunkIndex{root: root, samples: map[[16]byte]string{}}
}

func (x *chunkIndex) list(sha string) string { return filepath.Join(x.root, "chunks", sha) }
func (x *chunkIndex) data(sha string) string { return filepath.Join(x.root, "files", sha) }

func sampled(list []byte) (keys [][16]byte) {
	var lowest [16]byte
	for i := 0; i+chunkRecord <= len(list); i += chunkRecord {
		key := [16]byte(list[i:])
		if key[15]%sampleEvery == 0 {
			keys = append(keys, key)
		}
		if i == 0 || bytes.Compare(key[:], lowest[:]) < 0 {
			lowest = key
		}
	}
	return append(keys, lowest)
}

// add keeps the list of a verified file the cache is about to hold.
func (x *chunkIndex) add(sha string, list []byte) {
	if len(list) > chunkRecord && writeAtomic(x.list(sha), list) == nil {
		x.sample(sha, list)
	}
}

func (x *chunkIndex) sample(sha string, list []byte) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, key := range sampled(list) {
		x.samples[key] = sha
	}
}

func (x *chunkIndex) remove(sha string) {
	list, _ := os.ReadFile(x.list(sha))
	os.Remove(x.list(sha))
	if len(list) == 0 {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, key := range sampled(list) {
		if x.samples[key] == sha {
			delete(x.samples, key)
		}
	}
}

// ready reads the lists on disk the first time, dropping those whose file
// has gone, and reports whether there is anything to reuse.
func (x *chunkIndex) ready() bool {
	x.load.Do(func() {
		entries, _ := os.ReadDir(filepath.Join(x.root, "chunks"))
		for _, e := range entries {
			if _, err := os.Stat(x.data(e.Name())); errors.Is(err, os.ErrNotExist) {
				x.remove(e.Name())
			} else if list, err := os.ReadFile(x.list(e.Name())); err == nil {
				x.sample(e.Name(), list)
			}
		}
	})
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.samples) > 0
}

// resembling is where one download has found its chunks: every chunk of each
// cached file that shares a sample with it.
type resembling struct {
	x  *chunkIndex
	at map[[16]byte]chunkAt
}

// locate fills in where the cache holds a window's chunks.
func (h *resembling) locate(window []chunkAt) {
	for _, c := range window {
		key := [16]byte(c.sum[:])
		if _, ok := h.at[key]; ok {
			continue
		}
		h.x.mu.Lock()
		file, ok := h.x.samples[key]
		h.x.mu.Unlock()
		if !ok {
			continue
		}
		list, _ := os.ReadFile(h.x.list(file))
		var off int64
		for ; len(list) >= chunkRecord; list = list[chunkRecord:] {
			h.at[[16]byte(list)] = chunkAt{file: file, off: off}
			off += int64(binary.BigEndian.Uint32(list[sha256.Size:]))
		}
	}
	for i := range window {
		at := h.at[[16]byte(window[i].sum[:])]
		window[i].file, window[i].off = at.file, at.off
	}
}

// holds reports whether the file c was found in is still cached.
func (x *chunkIndex) holds(c chunkAt) bool {
	if c.file == "" {
		return false
	}
	_, err := os.Stat(x.data(c.file))
	return err == nil
}

// read returns c's bytes from a cached file, or nil unless they still match.
func (x *chunkIndex) read(c chunkAt) []byte {
	f, err := os.Open(x.data(c.file))
	if err != nil {
		return nil // evicted
	}
	defer f.Close()
	b := make([]byte, c.size)
	if _, err := f.ReadAt(b, c.off); err != nil || sha256.Sum256(b) != c.sum {
		return nil
	}
	return b
}
