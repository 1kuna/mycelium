package files

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPrivateDecisions(t *testing.T) {
	root := t.TempDir()
	ctx := t.Context()
	writer, err := OpenDecisions(root, 1)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("private receipt")
	sum, err := writer.Put(ctx, data)
	if err != nil || sum != sha256.Sum256(data) {
		t.Fatalf("stage decision: %v", err)
	}
	ref := refOf(data)
	clock := contract.NewFakeClock(time.Unix(1000, 0))
	q := newFakeQueue(clock)
	public, err := OpenStore(root, 1, OnStored(q.stored))
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	public.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, blobsPath+ref.SHA256, nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("private decision visible over HTTP: %d", response.Code)
	}
	// Even a public upload and sweep of identical bytes cannot remove
	// the private copy a lagging member still needs.
	if err := public.Put(ctx, bytes.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Hour)
	if err := Sweep(ctx, q, public, time.Hour, clock); err != nil {
		t.Fatal(err)
	}
	if found, err := public.Stat(ctx, ref); err != nil || found {
		t.Fatalf("public copy survived sweep: %v", err)
	}
	reader, err := OpenDecisions(root, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := reader.Read(sum); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("sweep lost private decision: %v", err)
	}
	writeFile(t, writer.store.blobPath(ref.SHA256), bytes.Repeat([]byte("x"), len(data)))
	if _, err := reader.Read(sum); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("accepted same-size decision corruption: %v", err)
	}
	if _, err := writer.Put(ctx, data); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.Read(sum); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("retry reused corrupt decision: %v", err)
	}
}
