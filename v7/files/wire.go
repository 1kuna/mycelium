package files

import (
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Wire compression. A sender compresses a payload with zstd when a sample
// of it shrinks by at least a quarter: text, logs, JSON and sparse or
// integer arrays do; media, archives and model weights do not, and are
// sent as they are, so incompressible bytes cost one sample's encoding and
// nothing more. Below a quarter, the CPU on both ends outweighs what the
// wire saves on a fast LAN. Offsets, Range, sizes and digests always count
// the original bytes; only the body between the two ends is encoded.
const (
	encodingHeader = "X-Myce-Encoding"        // the body is zstd
	acceptHeader   = "X-Myce-Accept-Encoding" // the caller can read zstd
	encodingZstd   = "zstd"
	sampleBytes    = 128 << 10 // one zstd block
)

var sampler, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))

// compressible reports whether sample shrinks by at least a quarter.
func compressible(sample []byte) bool {
	if len(sample) == 0 {
		return false
	}
	return 4*len(sampler.EncodeAll(sample, nil)) <= 3*len(sample)
}

// sampleAt reads up to one sample from f at off.
func sampleAt(f io.ReaderAt, off, size int64) []byte {
	b := make([]byte, min(sampleBytes, max(size-off, 0)))
	n, _ := f.ReadAt(b, off)
	return b[:n]
}

// serveFile answers GET and HEAD for f. A GET from a caller that reads zstd
// gets the requested bytes compressed when they are worth it; everything
// else is http.ServeContent. n counts the bytes put on the wire.
func serveFile(w http.ResponseWriter, r *http.Request, f *os.File, size int64, n *atomic.Int64) {
	start, end, ok := singleRange(r.Header.Get("Range"), size)
	if r.Method != http.MethodGet || r.Header.Get(acceptHeader) != encodingZstd || !ok || !compressible(sampleAt(f, start, size)) {
		http.ServeContent(counted{w, n}, r, "", time.Time{}, f)
		return
	}
	w.Header().Set(encodingHeader, encodingZstd)
	w.Header().Set("Content-Type", "application/octet-stream")
	status := http.StatusOK
	if r.Header.Get("Range") != "" {
		w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end-1, 10)+"/"+strconv.FormatInt(size, 10))
		status = http.StatusPartialContent
	}
	w.WriteHeader(status)
	enc, err := zstd.NewWriter(counted{w, n}, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	if _, err := io.Copy(enc, io.NewSectionReader(f, start, end-start)); err != nil || enc.Close() != nil {
		panic(http.ErrAbortHandler) // a cut stream must not end like a whole one
	}
}

// singleRange reads an absent Range or one "bytes=A-" or "bytes=A-B" within
// size as [start, end).
func singleRange(h string, size int64) (int64, int64, bool) {
	if h == "" {
		return 0, size, size > 0
	}
	spec, ok := strings.CutPrefix(h, "bytes=")
	a, b, dash := strings.Cut(spec, "-")
	if !ok || !dash || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(a, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}
	end := size
	if b != "" {
		last, err := strconv.ParseInt(b, 10, 64)
		if err != nil || last < start {
			return 0, 0, false
		}
		end = min(last+1, size)
	}
	return start, end, true
}

// decoded is a reply's body in original bytes, and counts what crossed the
// wire into wire.
func decoded(res *http.Response, wire *atomic.Int64) (io.Reader, func(), error) {
	raw := countReader{res.Body, wire}
	if res.Header.Get(encodingHeader) != encodingZstd {
		return raw, func() {}, nil
	}
	dec, err := zstd.NewReader(raw, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, nil, err
	}
	return dec, dec.Close, nil
}

type countReader struct {
	r io.Reader
	n *atomic.Int64
}

func (c countReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.n.Add(int64(n))
	return n, err
}

// errOverlong: an encoded body expanded past the bytes it may carry.
var errOverlong = errors.New("encoded body is longer than declared")

// bounded reads exactly up to limit bytes from r and fails if r has more.
type bounded struct {
	r    io.Reader
	left int64
}

func (b *bounded) Read(p []byte) (int, error) {
	if b.left <= 0 {
		var one [1]byte
		if n, _ := b.r.Read(one[:]); n > 0 {
			return 0, errOverlong
		}
		return 0, io.EOF
	}
	n, err := b.r.Read(p[:min(int64(len(p)), b.left)])
	b.left -= int64(n)
	return n, err
}

type countWriter struct {
	w io.Writer
	n *atomic.Int64
}

func (c countWriter) Write(b []byte) (int, error) {
	n, err := c.w.Write(b)
	c.n.Add(int64(n))
	return n, err
}
