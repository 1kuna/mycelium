package api

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func BenchmarkStatusCompression(b *testing.B) {
	for _, encoding := range []string{"gzip", "identity"} {
		b.Run(encoding, func(b *testing.B) {
			q := newFake()
			q.view = statusFixture()
			s := &server{q: q}
			r := httptest.NewRequest(http.MethodGet, "/api/status", nil)
			r.Header.Set("Accept-Encoding", encoding)
			b.ReportAllocs()
			for b.Loop() {
				w := httptest.NewRecorder()
				s.status(w, r)
				if w.Code != http.StatusOK {
					b.Fatalf("status %d", w.Code)
				}
			}
		})
	}
}

// brokenStatusWriter lets the gzip header through and then drops the client.
type brokenStatusWriter struct {
	*httptest.ResponseRecorder
	dropped bool
}

func (w *brokenStatusWriter) Write(p []byte) (int, error) {
	if w.Body.Len() > 0 {
		w.dropped = true
		return 0, io.ErrClosedPipe
	}
	return w.ResponseRecorder.Write(p)
}

func TestStatusCompressionAfterDroppedConnection(t *testing.T) {
	q := newFake()
	q.view = statusFixture()
	s := &server{q: q}
	r := httptest.NewRequest(http.MethodGet, "/api/status", nil)
	want := httptest.NewRecorder()
	s.status(want, r)
	r.Header.Set("Accept-Encoding", "gzip")

	broken := &brokenStatusWriter{ResponseRecorder: httptest.NewRecorder()}
	s.status(broken, r)
	if !broken.dropped {
		t.Fatal("expected a write after the gzip header")
	}
	got := httptest.NewRecorder()
	s.status(got, r)
	z, err := gzip.NewReader(got.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	data, err := io.ReadAll(z)
	if err != nil || !bytes.Equal(data, want.Body.Bytes()) {
		t.Fatalf("gzip response after disconnect: %s, %v", data, err)
	}

	// The pooled writer uses the same compression settings for a slow link.
	var original bytes.Buffer
	zout := gzip.NewWriter(&original)
	if _, err := zout.Write(want.Body.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := zout.Close(); err != nil {
		t.Fatal(err)
	}
	got = httptest.NewRecorder()
	s.status(got, r)
	if !bytes.Equal(got.Body.Bytes(), original.Bytes()) {
		t.Fatal("gzip response differs from a fresh default gzip writer")
	}
}
