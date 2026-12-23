package files

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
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

// serveChunks streams f's chunk list as it is cut. The caller goes on to
// read only the ranges it lacks, so the extra read here replaces most of the
// read a whole download makes, and the page cache serves the rest.
func serveChunks(w http.ResponseWriter, f *os.File) {
	w.Header().Set("Content-Type", "application/octet-stream")
	flush := http.NewResponseController(w)
	if err := cutChunks(f, func(record []byte) error {
		if _, err := w.Write(record); err != nil {
			return err
		}
		return flush.Flush()
	}); err != nil {
		panic(http.ErrAbortHandler) // a cut list must not end like a whole one
	}
}

// chunkIndex finds chunks in the files this machine's cache already holds.
// Each cached file's list is kept in chunks/SHA256 beside files/.
type chunkIndex struct {
	root string
	load sync.Once
	mu   sync.Mutex
	at   map[[16]byte]chunkAt // by the first half of the chunk's SHA-256
}

type chunkAt struct {
	file string // the cached file's SHA-256
	off  int64
}

func newChunkIndex(root string) *chunkIndex {
	return &chunkIndex{root: root, at: map[[16]byte]chunkAt{}}
}

func (x *chunkIndex) list(sha string) string { return filepath.Join(x.root, "chunks", sha) }
func (x *chunkIndex) data(sha string) string { return filepath.Join(x.root, "files", sha) }

// add cuts the verified file at path, which the cache holds or is about to
// hold as sha. Without its list the file is only never reused in part.
func (x *chunkIndex) add(ctx context.Context, sha, path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || info.Size() <= minChunk {
		return
	}
	var list []byte
	if cutChunks(contextReader{ctx, f}, func(record []byte) error { list = append(list, record...); return nil }) != nil {
		return
	}
	if writeAtomic(x.list(sha), list) == nil {
		x.index(sha, list)
	}
}

func (x *chunkIndex) index(sha string, list []byte) {
	x.mu.Lock()
	defer x.mu.Unlock()
	var off int64
	for ; len(list) >= chunkRecord; list = list[chunkRecord:] {
		x.at[[16]byte(list)] = chunkAt{sha, off}
		off += int64(binary.BigEndian.Uint32(list[sha256.Size:]))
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
				x.index(e.Name(), list)
			}
		}
	})
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.at) > 0
}

func (x *chunkIndex) remove(sha string) { os.Remove(x.list(sha)) }

// read returns c's bytes from a cached file, or nil unless they still match.
func (x *chunkIndex) read(c chunk) []byte {
	key := [16]byte(c.sum[:])
	x.mu.Lock()
	at, ok := x.at[key]
	x.mu.Unlock()
	if !ok {
		return nil
	}
	b := make([]byte, c.size)
	f, err := os.Open(x.data(at.file))
	if err == nil {
		_, err = f.ReadAt(b, at.off)
		f.Close()
	}
	if err != nil || sha256.Sum256(b) != c.sum {
		x.mu.Lock()
		if x.at[key] == at {
			delete(x.at, key) // evicted or damaged
		}
		x.mu.Unlock()
		return nil
	}
	return b
}
