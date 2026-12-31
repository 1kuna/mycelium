package files

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// File bodies cross the wire as zstd when the reader asks for it. The
// fastest level passes blocks that don't shrink through as they are, faster
// than any link here, so nothing has to guess which files are worth it.
// Offsets, ranges, lengths and digests always count the original bytes, so
// this is not HTTP's Content-Encoding, whose ranges count encoded ones.
const (
	encodingHeader = "X-Myce-Encoding"
	acceptHeader   = "X-Myce-Accept-Encoding"
	encodingZstd   = "zstd"
)

func newEncoder(w io.Writer) (*zstd.Encoder, error) {
	return zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(maxChunk), zstd.WithEncoderCRC(false))
}

// serveFile answers GET and HEAD for f, counting body bytes sent into n.
func serveFile(w http.ResponseWriter, r *http.Request, f interface {
	io.ReadSeeker
	io.ReaderAt
}, size int64, n *atomic.Int64) {
	ranges := r.Header.Get("Range")
	// Blobs have a strong ETag and no modification time. A stale validator
	// calls for a full download, including on the compressed path.
	if tag := r.Header.Get("If-Range"); tag != "" && tag != w.Header().Get("ETag") {
		ranges = ""
	}
	want, ok := byteRanges(ranges, size)
	if r.Method != http.MethodGet || r.Header.Get(acceptHeader) != encodingZstd || !ok {
		http.ServeContent(counted{w, n}, r, "", time.Time{}, f)
		return
	}
	status := http.StatusOK
	if want[0] != (span{0, size}) {
		status = http.StatusPartialContent
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(encodingHeader, encodingZstd)
	w.WriteHeader(status)
	enc, err := newEncoder(counted{w, n})
	for _, s := range want {
		if err == nil {
			_, err = io.Copy(enc, io.NewSectionReader(f, s.start, s.end-s.start))
		}
	}
	if err != nil || enc.Close() != nil {
		panic(http.ErrAbortHandler) // a cut stream must not end like a whole one
	}
}

// span is the bytes [start, end) of a file.
type span struct{ start, end int64 }

// addGap appends [start, end), growing the last gap when they touch.
func addGap(gaps []span, start, end int64) []span {
	if k := len(gaps) - 1; k >= 0 && gaps[k].end == start {
		gaps[k].end = end
		return gaps
	}
	return append(gaps, span{start, end})
}

func rangeHeader(gaps []span) string {
	parts := make([]string, len(gaps))
	for i, g := range gaps {
		parts[i] = fmt.Sprintf("%d-%d", g.start, g.end-1)
	}
	return "bytes=" + strings.Join(parts, ",")
}

// byteRanges reads no Range, "bytes=A-", or ascending "bytes=A-B,C-D,...".
// Anything else is left to http.ServeContent.
func byteRanges(h string, size int64) (want []span, ok bool) {
	if h == "" {
		return []span{{0, size}}, true
	}
	at := int64(0)
	for part := range strings.SplitSeq(strings.TrimPrefix(h, "bytes="), ",") {
		first, last, _ := strings.Cut(part, "-")
		start, err := strconv.ParseInt(first, 10, 64)
		end := size
		if err == nil && last != "" {
			end, err = strconv.ParseInt(last, 10, 64)
			end = min(end+1, size)
		}
		if err != nil || start < at || start >= end {
			return nil, false
		}
		want, at = append(want, span{start, end}), end
	}
	return want, true
}

// compressed reads r as zstd. It encodes only as it is read, so an upload
// body that is never sent costs nothing and leaves nothing running.
type compressed struct {
	r    io.Reader
	enc  *zstd.Encoder
	out  bytes.Buffer
	in   []byte
	done bool
}

func newCompressed(r io.Reader) (*compressed, error) {
	c := &compressed{r: r, in: make([]byte, 128<<10)}
	var err error
	c.enc, err = newEncoder(&c.out)
	return c, err
}

func (c *compressed) Read(p []byte) (int, error) {
	for c.out.Len() == 0 {
		if c.done {
			return 0, io.EOF
		}
		n, err := c.r.Read(c.in)
		if _, werr := c.enc.Write(c.in[:n]); werr != nil {
			return 0, werr
		}
		if err == io.EOF {
			c.done, err = true, c.enc.Close()
		}
		if err != nil {
			return 0, err
		}
	}
	return c.out.Read(p)
}

// original reads body, encoded as header says, as the file's own bytes.
func original(body io.Reader, header http.Header) (io.Reader, func(), error) {
	switch header.Get(encodingHeader) {
	case "":
		return body, func() {}, nil
	case encodingZstd:
		dec, err := zstd.NewReader(body, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, nil, err
		}
		return dec, dec.Close, nil
	}
	return nil, nil, fmt.Errorf("unknown body encoding: %w", ErrIntegrity)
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
