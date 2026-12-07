package myce

import (
	"context"
	"encoding/json"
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
	j, err := submitRetained(q, s)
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
	q.files.SyncDir = func(string) error { return errors.New("injected fsync failure") }
	if err = q.publishCheckpoint(context.Background(), save); err == nil {
		t.Fatal("accepted failed durability barrier")
	}
	if len(job(t, q, j.ID).FileCheckpoints) > 0 {
		t.Fatal("failed checkpoint published")
	}
	q.files.SyncDir = nil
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

func TestTransferTelemetryAcrossQueueUpload(t *testing.T) {
	for _, writeFails := range []bool{false, true} {
		name := "recorded"
		if writeFails {
			name = "unwritable"
		}
		t.Run(name, func(t *testing.T) {
			q, _ := fixture(t)
			dir := t.TempDir()
			if writeFails {
				dir = filepath.Join(dir, "regular-file")
				if err := os.WriteFile(dir, nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			now := func() time.Time { return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC) }
			ledger := newTransferLedger(dir, now)
			q.transferLedger = ledger
			t.Cleanup(func() {
				select {
				case <-ledger.done:
				default:
					ledger.close()
					<-ledger.done
				}
			})
			server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
			defer server.Close()
			c := Client{URL: server.URL, Token: "test"}
			path := filepath.Join(t.TempDir(), "payload")
			payload := []byte("data transferred by the real queue file API")
			if err := os.WriteFile(path, payload, 0600); err != nil {
				t.Fatal(err)
			}
			ref, err := IdentifyFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.UploadJobInput(t.Context(), path, ref); err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(t.TempDir(), "download")
			if err := c.DownloadFile(t.Context(), ref, out); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(out); err != nil || string(got) != string(payload) {
				t.Fatalf("download = %q, %v", got, err)
			}
			if writeFails {
				return
			}
			ledger.close()
			<-ledger.done
			queueFile := filepath.Join(dir, now().Format(transferDay)+".jsonl")
			f, err := os.Open(queueFile)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			decoder := json.NewDecoder(f)
			for _, want := range []struct{ kind, direction string }{{"input", "in"}, {"blob", "out"}} {
				var record transferRecord
				if err := decoder.Decode(&record); err != nil {
					t.Fatal(err)
				}
				if record.Bytes != ref.SizeBytes || record.Kind != want.kind || record.Dir != want.direction || record.Via != "queue_store" || record.Digest != ref.SHA256 {
					t.Fatalf("transfer = %+v, want %s %s %d bytes", record, want.kind, want.direction, ref.SizeBytes)
				}
			}
		})
	}
}
