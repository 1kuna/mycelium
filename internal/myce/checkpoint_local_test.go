package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func localCheckpointAssignment(t *testing.T, q *Queue) Job {
	t.Helper()
	s := spec("experiment")
	s.Advanced = &Advanced{CheckpointPolicy: "local_first"}
	m := machine("writer", "fake")
	m.Capabilities = append(m.Capabilities, localFirstProtocol)
	check(t, q, m, nil)
	queued := submit(t, q, s)
	j := check(t, q, m, nil).Job
	if j == nil || j.ID != queued.ID || !j.FileTransport || !j.Spec.localFirst() {
		t.Fatal("local checkpoint assignment missing", j)
	}
	j.Checkpoint = filepath.Join(t.TempDir(), "checkpoints")
	if err := os.MkdirAll(attemptCheckpoint(*j), 0700); err != nil {
		t.Fatal(err)
	}
	return *j
}
func localGeneration(t *testing.T, j Job, generation int64) FileCheckpoint {
	t.Helper()
	dir := attemptCheckpoint(j)
	data, _ := json.Marshal(map[string]any{"myce_checkpoint": map[string]any{"generation": generation}, "value": generation})
	name := "generation-" + strconv.FormatInt(generation, 10) + ".json"
	if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	marker, _ := json.Marshal(checkpointGeneration{Protocol: localFirstProtocol, Checkpoint: FileCheckpoint{Generation: generation, Files: FileManifest{name: ref}}})
	if err = os.WriteFile(filepath.Join(dir, generationMarker), marker, 0600); err != nil {
		t.Fatal(err)
	}
	stage, save, err := captureLegacyCheckpoint(t.Context(), dir, t.TempDir(), "local_first")
	if err != nil {
		t.Fatal(err)
	}
	os.RemoveAll(stage)
	return save
}
func localWorker(t *testing.T, q *Queue, j Job) Worker {
	return Worker{Client: deliveryClient(t, q), Machine: machine(j.Machine, "fake")}
}
func TestLocalFirstTornAndUnsupportedGenerations(t *testing.T) {
	q, _ := fixture(t)
	j := localCheckpointAssignment(t, q)
	w := localWorker(t, q, j)
	save := localGeneration(t, j, 1)
	if err := os.WriteFile(filepath.Join(attemptCheckpoint(j), "generation-1.json"), []byte("torn"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err == nil {
		t.Fatal("torn bytes committed")
	}
	if bestFileCheckpoint(job(t, q, j.ID)) != nil {
		t.Fatal("partial generation became portable")
	}
	localGeneration(t, j, 1)
	// Arbitrary in-progress files are outside the manifest and cannot enter it.
	os.WriteFile(filepath.Join(attemptCheckpoint(j), "mutable.bin"), []byte("half"), 0600)
	if _, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err != nil {
		t.Fatal(err)
	}
	if got := bestFileCheckpoint(job(t, q, j.ID)); len(got.Files) != 2 || got.Generation != save.Generation {
		t.Fatal(got)
	}
	os.Remove(filepath.Join(attemptCheckpoint(j), generationMarker))
	if _, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err == nil {
		t.Fatal("legacy/missing marker silently substituted")
	}
}

func TestLocalFirstLostCommitAckAndStaleAttempt(t *testing.T) {
	q, _ := fixture(t)
	j := localCheckpointAssignment(t, q)
	save := localGeneration(t, j, 1)
	var lost atomic.Bool
	handler := API{Queue: q, Token: "test"}.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/files/checkpoint" && !lost.Swap(true) {
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, r)
			if rr.Code != http.StatusOK {
				t.Errorf("commit failed: %s", rr.Body.String())
			}
			rw.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(rw, r)
	}))
	defer server.Close()
	w := Worker{Client: Client{URL: server.URL, Token: "test", Pause: func(ctx context.Context, _ time.Duration) error {
		return ctx.Err()
	}}, Machine: machine(j.Machine, "fake")}
	if generation, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err != nil || generation != save.Generation || !lost.Load() {
		t.Fatal("publication did not recover a lost acknowledgement", generation, err)
	}
	if bestFileCheckpoint(job(t, q, j.ID)) == nil {
		t.Fatal("commit not durable")
	}
	// A recreated worker reuses the immutable source after interrupted/lost ack.
	w2 := w
	if _, err := w2.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err != nil {
		t.Fatal(err)
	}
	if len(job(t, q, j.ID).CheckpointMirrors) != 1 {
		t.Fatal("replay duplicated custody")
	}
	if err := q.update(func() error {
		current := q.touchJob(j.ID)
		current.Attempt++
		current.Session = "new-session"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	err := q.publishCheckpoint(context.Background(), checkpointPublication{Result: result(&j, false), Checkpoint: save})
	if !errors.Is(err, ErrStale) {
		t.Fatal("stale attempt accepted", err)
	}
}

func TestLocalFirstPlannedStopAndLossResumeAccepted(t *testing.T) {
	for _, loss := range []bool{false, true} {
		t.Run(strconv.FormatBool(loss), func(t *testing.T) {
			q, clock := fixture(t)
			j := localCheckpointAssignment(t, q)
			w := localWorker(t, q, j)
			localGeneration(t, j, 1)
			if _, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err != nil {
				t.Fatal(err)
			}
			localGeneration(t, j, 2) // Local only: never rank this ahead of accepted bytes.
			clock.Advance(time.Minute)
			if err := q.update(func() error { q.requeue(q.touchJob(j.ID), "planned stop", loss); return nil }); err != nil {
				t.Fatal(err)
			}
			m := machine("next-worker", "fake")
			m.Capabilities = append(m.Capabilities, localFirstProtocol)
			next := check(t, q, m, nil).Job
			if next == nil || next.ResumeFiles == nil || next.ResumeFiles.Generation != 1 {
				t.Fatal("resume guessed unpublished progress", next)
			}
			if _, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); !stale(err) {
				t.Fatal("old attempt committed after replacement", err)
			}
		})
	}
}
