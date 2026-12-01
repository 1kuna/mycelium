package myce

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStoredCheckpointDurabilityStalenessAndOutputAcceptance(t *testing.T) {
	t.Parallel()
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	c := Client{URL: server.URL, Token: "test"}
	s := spec("experiment")
	j, err := q.Submit(s)
	if err != nil {
		t.Fatal(err)
	}
	m := machine("a", "fake")
	m.Session = "a"
	reply, err := q.Checkin(Checkin{Machine: m, period: time.Second})
	if err != nil || reply.Job == nil {
		t.Fatal(err, reply)
	}
	r := Result{Machine: "a", Session: "a", Execution: Execution{ID: j.ID, Attempt: reply.Job.Attempt}}
	src := filepath.Join(t.TempDir(), "save.json")
	os.WriteFile(src, []byte(`{"myce_checkpoint":{"generation":7},"value":5}`), 0600)
	ref, _ := IdentifyFile(src)
	save := checkpointPublication{Result: r, Checkpoint: FileCheckpoint{7, FileManifest{"checkpoint.json": ref}}}
	if err = q.publishCheckpoint(context.Background(), save); err == nil {
		t.Fatal("accepted missing payload")
	}
	if err = c.UploadFile(context.Background(), src, ref); err != nil {
		t.Fatal(err)
	}
	q.files.syncDir = func(string) error { return errors.New("injected fsync failure") }
	if err = q.publishCheckpoint(context.Background(), save); err == nil {
		t.Fatal("accepted failed durability barrier")
	}
	if len(job(t, q, j.ID).FileCheckpoints) > 0 {
		t.Fatal("failed checkpoint published")
	}
	q.files.syncDir = syncWorkerDir
	if err = q.publishCheckpoint(context.Background(), save); err != nil {
		t.Fatal(err)
	}
	bad := save
	bad.Attempt++
	if err = q.publishCheckpoint(context.Background(), bad); !errors.Is(err, ErrStale) {
		t.Fatal("accepted stale publisher", err)
	}
	// Reconciliation ignores a worker's untransferred local generation.
	m.FreeMemoryGB = 0
	reply, err = q.Checkin(Checkin{Machine: m, Running: &Execution{ID: j.ID, Attempt: r.Attempt, Progress: 999}})
	if err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, j.ID); got.Progress != 7 {
		t.Fatal("local-only progress accepted", got.Progress)
	}
}
