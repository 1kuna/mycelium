package myce

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// A job accepted before NAS output delivery was removed can hold its only
// result copy in the previous release's frozen spool (local-spool/1). This
// release recovers it from there, as the previous one did, and publishes it
// through the queue store instead of reporting the output missing.
func TestLegacyOutputOnlyInPreviousReleaseSpool(t *testing.T) {
	q, _ := fixture(t)
	s := spec("experiment")
	s.Resumable = false
	j := submit(t, q, s)
	if err := q.update(func() error {
		seed := q.touchJob(j.ID)
		seed.Spec.OutputDelivery = "async_nas"
		seed.Spec.Outputs = map[string]string{"out.txt": "nas-dir"}
		seed.Spec.Disk = &DiskNeeds{OutputBytes: 1024}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assigned := check(t, q, machine("spool-fixture", "fake"), nil).Job
	if assigned == nil {
		t.Fatal("legacy job not assigned")
	}
	root := t.TempDir()
	current := *assigned
	current.Spec.Run.Workdir = attemptStorageRoot(current, root) // No out.txt in the work copy.
	payload := []byte("fixture-result")
	folder := filepath.Join(attemptStorageRoot(current, root), ".myce-result-spool")
	if err := os.MkdirAll(filepath.Join(folder, "data"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "data", "out.txt"), payload, 0600); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(map[string]any{
		"id": current.ID, "attempt": current.Attempt, "machine": current.Machine, "session": current.Session,
		"policy": "local-spool/1", "files": FileManifest{"out.txt": {SHA256: digestBytes(payload), SizeBytes: int64(len(payload))}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "manifest.json"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer((API{Queue: q, Token: "fixture-token"}).Handler())
	defer server.Close()
	w := Worker{Client: Client{URL: server.URL, Token: "fixture-token"}}
	finished, err := w.finishFileResultContext(t.Context(), current, result(&current, true), root)
	if err != nil {
		t.Fatal(err)
	}
	if !finished.Success || len(finished.OutputRefs) != 1 || finished.OutputRefs["out.txt"].SHA256 != digestBytes(payload) {
		t.Fatalf("previous-release spool copy was not recovered: success=%t refs=%v error=%s", finished.Success, finished.OutputRefs, finished.Error)
	}
	if err := w.Client.Call(t.Context(), http.MethodPost, "/api/workers/complete", finished, nil); err != nil {
		t.Fatal(err)
	}
	if live := storedTestJob(t, q, assigned.ID); live.State != "succeeded" || live.OutputRefs["out.txt"].SHA256 != digestBytes(payload) {
		t.Fatalf("queue did not accept the recovered result: state=%s refs=%v", live.State, live.OutputRefs)
	}
}
