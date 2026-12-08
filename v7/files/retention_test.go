package files

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestRetentionRemovesOldUnreferencedAndKeepsLiveInputs(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Now())
	q := newFakeQueue(clock)
	side := newQueueSide(t, OnStored(q.stored))
	dir := t.TempDir()
	writeFile(t, dir+"/orphan", []byte("never submitted"))
	writeFile(t, dir+"/input", []byte("a live job's input"))
	orphan, err := side.t.Put(ctx, dir+"/orphan")
	if err != nil {
		t.Fatal(err)
	}
	input, err := side.t.Put(ctx, dir+"/input")
	if err != nil {
		t.Fatal(err)
	}
	if err := q.submit(ctx, side.store, input); err != nil {
		t.Fatal(err)
	}

	clock.Advance(71 * time.Hour)
	if err := Sweep(ctx, q, side.store, 72*time.Hour, clock); err != nil {
		t.Fatal(err)
	}
	if ok, _ := side.store.Stat(ctx, orphan); !ok {
		t.Fatal("removed inside retention")
	}

	clock.Advance(2 * time.Hour) // 73 hours
	if err := Sweep(ctx, q, side.store, 72*time.Hour, clock); err != nil {
		t.Fatal(err)
	}
	if ok, _ := side.store.Stat(ctx, orphan); ok {
		t.Fatal("a 73-hour-old unreferenced file stayed")
	}
	if ok, _ := side.store.Stat(ctx, input); !ok {
		t.Fatal("a live job's input went")
	}
	var api *contract.APIError
	if err := side.t.Get(ctx, orphan, dir+"/fetched"); !errors.As(err, &api) || api.Status != http.StatusGone || api.Code != contract.CodeResultExpired {
		t.Fatalf("expired fetch: %v", err)
	}
	if err := Sweep(ctx, q, side.store, 0, clock); err != nil {
		t.Fatal(err)
	}
}

func TestSubmitRacingCondemnationIsRefusedAsRetryable(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Now())
	q := newFakeQueue(clock)
	side := newQueueSide(t, OnStored(q.stored))
	path := t.TempDir() + "/input"
	writeFile(t, path, []byte("uploaded long before its submit"))
	ref, err := side.t.Put(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(73 * time.Hour)

	// The retention pass condemns the file; its bytes are not gone yet when
	// the submit arrives.
	condemned, _ := q.CondemnFiles(ctx, clock.Now().Add(-72*time.Hour))
	if len(condemned) != 1 {
		t.Fatalf("condemned %v", condemned)
	}
	var api *contract.APIError
	if err := q.submit(ctx, side.store, ref); !errors.As(err, &api) || !retryable(err) {
		t.Fatalf("racing submit: %v", err)
	}
	// Re-uploading while the condemned bytes still exist confirms them but
	// does not revive them: only fresh bytes re-enter the index.
	if _, err := side.t.Put(ctx, path); err != nil {
		t.Fatal(err)
	}
	if err := q.submit(ctx, side.store, ref); err == nil {
		t.Fatal("a condemned file was revived by a dedup")
	}
	for _, r := range condemned {
		if err := side.store.Remove(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	// The client's retry uploads the bytes again, and the submit fits.
	if _, err := side.t.Put(ctx, path); err != nil {
		t.Fatal(err)
	}
	if err := q.submit(ctx, side.store, ref); err != nil {
		t.Fatalf("submit after re-upload: %v", err)
	}
	if ok, _ := side.store.Stat(ctx, ref); !ok {
		t.Fatal("re-uploaded bytes are missing")
	}
}

func TestMirrorCopiesAcceptedCheckpointsToTheNAS(t *testing.T) {
	ctx := context.Background()
	side := newQueueSide(t)
	nas := t.TempDir()
	put := func(data string) contract.FileRef {
		ref := refOf([]byte(data))
		if err := side.store.Put(ctx, bytesReader(data), ref); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	m := NewMirror(side.store, nas)
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": put("one")}}}
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	job.ResumeFiles = &contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{"generation-2/state.bin": put("two")}}
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(nas, "checkpoints", "job-1")
	if got, _ := os.ReadFile(filepath.Join(root, "generation-2", "state.bin")); string(got) != "two" {
		t.Fatalf("mirrored %q", got)
	}
	if _, err := os.Stat(filepath.Join(root, "generation-1")); !os.IsNotExist(err) {
		t.Fatal("the older generation stayed on the NAS")
	}
	var cp contract.FileCheckpoint
	data, _ := os.ReadFile(filepath.Join(root, "checkpoint.json"))
	if json.Unmarshal(data, &cp) != nil || cp.Generation != 2 {
		t.Fatalf("checkpoint.json %s", data)
	}
	job.State, job.FilesExpired = contract.StateSucceeded, true
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("an expired job's mirror stayed")
	}
}
