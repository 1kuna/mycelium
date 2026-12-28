package dev

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func TestQueueFileStoreConfigurationSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	local := t.TempDir()
	db := filepath.Join(local, "queue.db")
	shared := t.TempDir()
	if err := os.WriteFile(filepath.Join(local, "file-store.json"), []byte(fmt.Sprintf(`{"root": %q, "nas_copy_bytes_per_second": 1000000}`, shared)), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := ReadFileStoreConfig(db)
	if err != nil {
		t.Fatal(err)
	}
	if c.NASCopyBytesPerSecond != 1000000 {
		t.Fatalf("loaded copy budget %d bytes/s", c.NASCopyBytesPerSecond)
	}
	const credential = "file-store-test"
	cfg := QueueConfig{
		DB: db, Clock: contract.NewFakeClock(time.Now()), FileStore: c,
		API: api.Options{Token: credential},
	}
	q, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	data := "staged input"
	ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
	if err := q.Blobs.Put(ctx, strings.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(local, "blobs")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the file store wrote beside the database: %v", err)
	}
	blob := filepath.Join(shared, "blobs", ref.SHA256[:2], ref.SHA256)
	if got, err := os.ReadFile(blob); err != nil || string(got) != data {
		t.Fatalf("configured store has %q, %v", got, err)
	}
	// A bare mountpoint must not prevent the database/control loop from
	// starting or turn a file-backed submission into an unknown digest.
	cfg.FileStore.Mount = filepath.Dir(shared)
	q, err = NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Queue.Tick(ctx); err != nil {
		t.Fatalf("queue tick during mount outage: %v", err)
	}
	_, err = q.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{
		Name: "job", Project: "test", Run: contract.RunSpec{Command: []string{"true"}},
		Files: contract.FileManifest{"input": ref},
	}})
	var e *contract.APIError
	if !errors.As(err, &e) || e.Status != http.StatusServiceUnavailable || e.Code != contract.CodeFileStoreUnavailable {
		t.Fatalf("outage must defer file-backed submit: %v", err)
	}

	// The cold-only copy is indexed but the share is unavailable.
	server := httptest.NewServer(q.Handler)
	defer server.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/files/blobs/"+ref.SHA256, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+credential)
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("cold-only GET during outage = %d", res.StatusCode)
	}

	for _, tc := range []struct{ name, data string }{
		{"restage indexed blob", data},
		{"publish unrelated blob", "new bytes during outage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := filepath.Join(t.TempDir(), "input")
			if err := os.WriteFile(source, []byte(tc.data), 0o600); err != nil {
				t.Fatal(err)
			}
			f, err := os.Open(source)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(tc.data))), SizeBytes: int64(len(tc.data))}
			uploadCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if got, err := files.NewTransfer(server.URL, credential, server.Client()).Put(uploadCtx, f); err != nil || got != ref {
				t.Fatalf("upload during outage: %v, %v", got, err)
			}
			hot := filepath.Join(local, "blobs", ref.SHA256[:2], ref.SHA256)
			if got, err := os.ReadFile(hot); err != nil || string(got) != tc.data {
				t.Fatalf("new hot upload has %q, %v", got, err)
			}
		})
	}
}

func TestQueueFileStoreRefusesNegativeNASCopyBudget(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file-store.json"), []byte(`{"nas_copy_bytes_per_second": -1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFileStoreConfig(filepath.Join(dir, "queue.db")); err == nil {
		t.Fatal("accepted a negative NAS copy budget")
	}
}

func TestLegacyPlannerSettingsIgnored(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: contract.NewFakeClock(time.Now()), Planner: "plan", Shadow: "plan"}
	n, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err := n.Queue.Tick(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(cfg.DB), "shadow.jsonl")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("shadow output: %v", err)
	}
}
