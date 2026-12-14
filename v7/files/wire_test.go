package files

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func logText(n int) []byte {
	var b bytes.Buffer
	for i := 0; b.Len() < n; i++ {
		fmt.Fprintf(&b, "2026-12-14T12:%02d:%02d step=%d loss=%.5f lr=3e-4 tokens=%d ok\n", i/60%60, i%60, i, 1/float64(i+1), i*4096)
	}
	return b.Bytes()[:n]
}

// Text moves compressed both ways, verified by the digest of its original
// bytes; the queue and the sender count the smaller wire bytes.
func TestTextMovesCompressed(t *testing.T) {
	q := newQueueSide(t)
	data := logText(8 << 20)
	ref := refOf(data)
	tr := q.t.(*transfer)
	if _, err := putBytes(t, q, data); err != nil {
		t.Fatal(err)
	}
	in := q.store.index.received.Load()
	if in*4 > ref.SizeBytes {
		t.Fatalf("upload put %d bytes on the wire for %d", in, ref.SizeBytes)
	}
	dest := filepath.Join(t.TempDir(), "log")
	if err := tr.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("wrong bytes")
	}
	out := q.store.index.served.Load()
	t.Logf("8 MiB of log text: %d bytes up, %d bytes down, %d saved", in, out, tr.moved.saved.Load())
	if out*4 > ref.SizeBytes || tr.moved.queue.Load() != out || tr.moved.saved.Load() != 2*ref.SizeBytes-in-out {
		t.Fatalf("download wire %d, counted %d, saved %d", out, tr.moved.queue.Load(), tr.moved.saved.Load())
	}
}

// Incompressible bytes go as they are after one sample: no encoded reply,
// wire bytes equal the file, and the sample costs little against moving it.
func TestIncompressibleMovesAsIs(t *testing.T) {
	q := newQueueSide(t)
	data := noise(9, 8<<20)
	ref := refOf(data)
	putBytes(t, q, data)
	if got := q.store.index.received.Load(); got != ref.SizeBytes {
		t.Fatalf("upload wire %d, want %d", got, ref.SizeBytes)
	}
	res := rawRequest(t, q, http.MethodGet, blobsPath+ref.SHA256, nil, map[string]string{acceptHeader: encodingZstd})
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.Header.Get(encodingHeader) != "" || res.ContentLength != ref.SizeBytes {
		t.Fatal("incompressible bytes were encoded")
	}
	start := time.Now()
	for range 100 {
		compressible(data[:sampleBytes])
	}
	t.Logf("one sample decision: %v", time.Since(start)/100)
}

// A compressed download cut off midway resumes from the original offset.
func TestCompressedDownloadResumes(t *testing.T) {
	q := newQueueSide(t)
	data := logText(4 << 20)
	ref := refOf(data)
	putBytes(t, q, data)
	cut := &cutEncoded{base: q.srv.Client().Transport}
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: cut})
	dest := filepath.Join(t.TempDir(), "log")
	if err := tr.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("resumed bytes differ")
	}
	if len(cut.ranges) != 1 || !strings.HasPrefix(cut.ranges[0], "bytes=") {
		t.Fatalf("ranges %v", cut.ranges)
	}
}

// A compressed upload body that expands past the declared size is refused
// and stores nothing.
func TestOverlongCompressedUploadIsRefused(t *testing.T) {
	q := newQueueSide(t)
	small := []byte("declared")
	ref := refOf(small)
	create(t, q, ref).Body.Close()
	enc, _ := zstd.NewWriter(nil)
	body := enc.EncodeAll(bytes.Repeat([]byte("x"), 1<<20), nil)
	res := rawRequest(t, q, http.MethodPatch, uploadsPath+ref.SHA256, body, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Offset": "0", "Content-Type": tusContent, encodingHeader: encodingZstd})
	if res.StatusCode != http.StatusRequestEntityTooLarge && res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", res.StatusCode)
	}
	if ok, _ := q.store.presentLocal(ref.SHA256, ref.SizeBytes); ok {
		t.Fatal("an overlong body was stored")
	}
}

// cutEncoded cuts the first encoded blob reply after a few wire bytes and
// records the ranges asked for after it.
type cutEncoded struct {
	base   http.RoundTripper
	cut    bool
	ranges []string
}

func (c *cutEncoded) RoundTrip(r *http.Request) (*http.Response, error) {
	if v := r.Header.Get("Range"); v != "" {
		c.ranges = append(c.ranges, v)
	}
	res, err := c.base.RoundTrip(r)
	if err == nil && !c.cut && res.Header.Get(encodingHeader) == encodingZstd {
		c.cut = true
		res.Body = &cutBody{ReadCloser: res.Body, left: 64 << 10}
	}
	return res, err
}
