package files

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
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
func serveFile(w http.ResponseWriter, r *http.Request, f *os.File, size int64, n *atomic.Int64) {
	start, end, ok := byteRange(r.Header.Get("Range"), size)
	if r.Method != http.MethodGet || r.Header.Get(acceptHeader) != encodingZstd || !ok {
		http.ServeContent(counted{w, n}, r, "", time.Time{}, f)
		return
	}
	status := http.StatusOK
	if end-start < size {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, size))
		status = http.StatusPartialContent
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(encodingHeader, encodingZstd)
	w.WriteHeader(status)
	enc, err := newEncoder(counted{w, n})
	if err == nil {
		_, err = io.Copy(enc, io.NewSectionReader(f, start, end-start))
	}
	if err != nil || enc.Close() != nil {
		panic(http.ErrAbortHandler) // a cut stream must not end like a whole one
	}
}

// byteRange reads no Range, "bytes=A-" or "bytes=A-B" as [start, end).
// Anything else is left to http.ServeContent.
func byteRange(h string, size int64) (start, end int64, ok bool) {
	if h == "" {
		return 0, size, true
	}
	first, last, _ := strings.Cut(strings.TrimPrefix(h, "bytes="), "-")
	start, err := strconv.ParseInt(first, 10, 64)
	end = size
	if err == nil && last != "" {
		end, err = strconv.ParseInt(last, 10, 64)
		end = min(end+1, size)
	}
	return start, end, err == nil && start >= 0 && start < end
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
