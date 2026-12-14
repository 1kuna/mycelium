package files

import (
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
)

// Content-defined chunks (FastCDC, normalized): a cut falls where a rolling
// hash of the last 64 bytes matches a mask, so an edit moves only the cuts
// near it and every other chunk keeps its digest. The average is about one
// chunk per MiB: small enough that a 5% change is a small set of chunks,
// large enough that a recipe is a few bytes per MiB and a range request
// carries real data. Normalization (a stricter mask below the average, a
// looser one above) keeps sizes close to it.
const (
	minChunk = 256 << 10
	avgChunk = 1 << 20
	maxChunk = 4 << 20

	maskSmall = uint64(1<<22-1) << (64 - 22) // 2 bits stricter than the average
	maskLarge = uint64(1<<18-1) << (64 - 18) // 2 bits looser

	recipePath   = "/api/files/recipes/"
	recipeRecord = sha256.Size + 4
)

// gear maps each byte to a fixed pseudo-random word, derived rather than
// listed: every machine must cut the same bytes in the same places.
var gear = func() (g [256]uint64) {
	for i := range g {
		sum := sha256.Sum256([]byte{byte(i)})
		g[i] = binary.BigEndian.Uint64(sum[:8])
	}
	return g
}()

type chunk struct {
	sum  [sha256.Size]byte
	size uint32
}

// recipe is a file's chunks in order.
type recipe []chunk

// chunker cuts the bytes written to it and calls emit for each chunk.
type chunker struct {
	fp   uint64
	n    int64
	h    hash.Hash
	emit func(chunk) error
}

func newChunker(emit func(chunk) error) *chunker { return &chunker{h: sha256.New(), emit: emit} }

func (c *chunker) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		end := c.boundary(p)
		if end < 0 {
			c.h.Write(p)
			break
		}
		c.h.Write(p[:end])
		if err := c.cut(); err != nil {
			return 0, err
		}
		p = p[end:]
	}
	return total, nil
}

// boundary is the length of p up to and including the next cut, or -1.
func (c *chunker) boundary(p []byte) int {
	for i, b := range p {
		c.n++
		if c.n <= minChunk {
			continue
		}
		c.fp = c.fp<<1 + gear[b]
		mask := maskSmall
		if c.n > avgChunk {
			mask = maskLarge
		}
		if c.fp&mask == 0 || c.n >= maxChunk {
			return i + 1
		}
	}
	return -1
}

func (c *chunker) cut() error {
	var ch chunk
	c.h.Sum(ch.sum[:0])
	ch.size = uint32(c.n)
	c.fp, c.n = 0, 0
	c.h.Reset()
	return c.emit(ch)
}

// state is the chunker's position, to resume cutting in a later request
// exactly where this one stopped.
func (c *chunker) state() ([]byte, error) {
	sum, err := c.h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return nil, err
	}
	b := binary.BigEndian.AppendUint64(nil, c.fp)
	b = binary.BigEndian.AppendUint64(b, uint64(c.n))
	return append(b, sum...), nil
}

// resumeChunker continues from a saved state; nil starts afresh.
func resumeChunker(state []byte, emit func(chunk) error) (*chunker, error) {
	c := newChunker(emit)
	if state == nil {
		return c, nil
	}
	if len(state) < 16 {
		return nil, errors.New("invalid chunker state")
	}
	c.fp, c.n = binary.BigEndian.Uint64(state), int64(binary.BigEndian.Uint64(state[8:]))
	return c, c.h.(encoding.BinaryUnmarshaler).UnmarshalBinary(state[16:])
}

// Close emits the last chunk.
func (c *chunker) Close() error {
	if c.n == 0 {
		return nil
	}
	return c.cut()
}

func (ch chunk) append(b []byte) []byte {
	b = append(b, ch.sum[:]...)
	return binary.BigEndian.AppendUint32(b, ch.size)
}

// parseRecipe reads a recipe that must describe exactly size bytes.
func parseRecipe(raw []byte, size int64) (recipe, bool) {
	if len(raw)%recipeRecord != 0 {
		return nil, false
	}
	out := make(recipe, 0, len(raw)/recipeRecord)
	var total int64
	for ; len(raw) > 0; raw = raw[recipeRecord:] {
		var ch chunk
		copy(ch.sum[:], raw)
		ch.size = binary.BigEndian.Uint32(raw[sha256.Size:])
		if ch.size == 0 || ch.size > maxChunk {
			return nil, false
		}
		total += int64(ch.size)
		out = append(out, ch)
	}
	return out, total == size
}

// chunked: only files larger than the largest chunk can share chunks with
// another file and still need fewer than all their bytes.
func chunked(size int64) bool { return size > maxChunk }

// serveRecipe answers with the recipe of the open file f, whose digest is
// sha: from cache when it was cut before, else cutting it now and streaming
// each record as it is found, so the reply keeps moving while a large file
// is read. Only the party that verifies the whole digest cuts a recipe, in
// that same read: a file that no longer matches ends the reply short, which
// no fetcher accepts, and nothing is cached.
func serveRecipe(w http.ResponseWriter, f *os.File, sha, cache string) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "private, immutable")
	if cached, err := os.Open(cache); err == nil {
		defer cached.Close()
		_, _ = io.Copy(w, cached)
		return
	}
	if err := os.MkdirAll(filepath.Dir(cache), 0o700); err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(cache), ".recipe-*")
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
		return
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	flush := http.NewResponseController(w)
	var rec []byte
	c := newChunker(func(ch chunk) error {
		rec = ch.append(rec[:0])
		if _, err := tmp.Write(rec); err != nil {
			return err
		}
		if _, err := w.Write(rec); err != nil {
			return err
		}
		return flush.Flush()
	})
	whole := sha256.New()
	if _, err := io.Copy(io.MultiWriter(whole, c), f); err != nil || c.Close() != nil || tmp.Close() != nil ||
		hex.EncodeToString(whole.Sum(nil)) != sha {
		panic(http.ErrAbortHandler) // a cut-short recipe must not look whole
	}
	_ = os.Rename(tmp.Name(), cache)
}

// chunkIndex is where this machine's cache already holds each chunk: from
// the recipes of its cached files, cut while they were verified.
type chunkIndex struct {
	root string // the cache root: files/SHA256 and recipes/SHA256

	mu    sync.Mutex
	built bool
	at    map[[sha256.Size]byte]chunkAt
}

type chunkAt struct {
	file string // digest of the cached file
	off  int64
	size uint32
}

func newChunkIndex(root string) *chunkIndex {
	return &chunkIndex{root: root, at: map[[sha256.Size]byte]chunkAt{}}
}

func (x *chunkIndex) recipeFile(sha string) string { return filepath.Join(x.root, "recipes", sha) }
func (x *chunkIndex) dataFile(sha string) string   { return filepath.Join(x.root, "files", sha) }

// add records a cached file's chunks.
func (x *chunkIndex) add(sha string, r recipe) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.addLocked(sha, r)
}

func (x *chunkIndex) addLocked(sha string, r recipe) {
	var off int64
	for _, ch := range r {
		x.at[ch.sum] = chunkAt{file: sha, off: off, size: ch.size}
		off += int64(ch.size)
	}
}

// has reports whether some cached file holds any of r's chunks, building
// the index from the recipes on disk the first time. Recipes whose file
// the sweep removed are removed with it.
func (x *chunkIndex) has(r recipe) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.built {
		x.built = true
		entries, _ := os.ReadDir(filepath.Join(x.root, "recipes"))
		for _, e := range entries {
			name := e.Name()
			if !validSHA(name) {
				continue
			}
			info, err := os.Stat(x.dataFile(name))
			raw, rerr := os.ReadFile(x.recipeFile(name))
			if err != nil || rerr != nil {
				os.Remove(x.recipeFile(name))
				continue
			}
			if rec, ok := parseRecipe(raw, info.Size()); ok {
				x.addLocked(name, rec)
			}
		}
	}
	for _, ch := range r {
		if _, ok := x.at[ch.sum]; ok {
			return true
		}
	}
	return false
}

// held reports whether the index names a cached copy of the chunk.
func (x *chunkIndex) held(ch chunk) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	at, ok := x.at[ch.sum]
	return ok && at.size == ch.size
}

// read returns the chunk's bytes from the cache when they still match.
func (x *chunkIndex) read(ch chunk) ([]byte, bool) {
	x.mu.Lock()
	at, ok := x.at[ch.sum]
	x.mu.Unlock()
	if !ok || at.size != ch.size {
		return nil, false
	}
	f, err := os.Open(x.dataFile(at.file))
	if err != nil {
		return nil, false
	}
	defer f.Close()
	b := make([]byte, ch.size)
	if _, err := f.ReadAt(b, at.off); err != nil || sha256.Sum256(b) != ch.sum {
		return nil, false
	}
	return b, true
}

// save keeps a verified file's recipe so later downloads can reuse its
// chunks once the file is in the cache.
func (x *chunkIndex) save(sha string, r recipe) error {
	raw := make([]byte, 0, len(r)*recipeRecord)
	for _, ch := range r {
		raw = ch.append(raw)
	}
	if err := os.MkdirAll(filepath.Join(x.root, "recipes"), 0o755); err != nil {
		return err
	}
	if err := writeAtomic(x.recipeFile(sha), raw); err != nil {
		return err
	}
	x.add(sha, r)
	return nil
}
