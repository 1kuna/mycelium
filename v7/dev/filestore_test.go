package dev

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestQueueFileStoreConfigurationSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	local := t.TempDir()
	db := filepath.Join(local, "queue.db")
	shared := t.TempDir()
	if err := os.WriteFile(filepath.Join(local, "file-store.json"), []byte(fmt.Sprintf(`{"root": %q}`, shared)), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := ReadFileStoreConfig(db)
	if err != nil {
		t.Fatal(err)
	}
	cfg := QueueConfig{DB: db, Clock: contract.NewFakeClock(time.Now()), FileStore: c}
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

	// A new upload still publishes durably beside the database. The old
	// mounted-primary implementation refused this during an outage.
	newData := "new bytes during outage"
	newRef := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(newData))), SizeBytes: int64(len(newData))}
	if err := q.Blobs.Put(ctx, strings.NewReader(newData), newRef); err != nil {
		t.Fatal(err)
	}
	hot := filepath.Join(local, "blobs", newRef.SHA256[:2], newRef.SHA256)
	if got, err := os.ReadFile(hot); err != nil || string(got) != newData {
		t.Fatalf("new hot upload has %q, %v", got, err)
	}
}
