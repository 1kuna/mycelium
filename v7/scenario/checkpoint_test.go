package scenario

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestWorkerRefusesSameSizeDamagedCheckpoint(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	s, _ := l.counter("damaged-save", 6)
	s.WorkerData = contract.WorkerDataEphemeral
	// Leave the accepted save alone when the first process is told to move.
	s.Run.Command[3] = strings.Replace(helperJob, "\n    step += 1", "\n    if stop:\n        sys.exit(143)\n    step += 1", 1)
	j := l.submit(s)
	l.eventually("third save is accepted", l.saved(j.ID, 3))
	j = l.job(j.ID)
	if j.ResumeFiles.Generation != 3 || len(j.ResumeFiles.Files) != 1 {
		t.Fatalf("unexpected accepted save: %+v", j.ResumeFiles)
	}
	for _, ref := range j.ResumeFiles.Files {
		path := filepath.Join(l.root, "queue", "blobs", ref.SHA256[:2], ref.SHA256)
		original, err := os.ReadFile(path)
		if err != nil || string(original) != `{"step": 3}` {
			t.Fatalf("original checkpoint: %q, %v", original, err)
		}
		// Keep valid application data and the exact length. Only digest
		// verification can tell the changed checkpoint from a real one.
		corrupt := bytes.Replace(original, []byte("3"), []byte("9"), 1)
		if err := os.WriteFile(path+".changed", corrupt, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".changed", path); err != nil {
			t.Fatal(err)
		}
	}
	var state contract.HostState
	if err := l.c.Call(l.ctx, http.MethodPost, "/api/hosts/"+j.Machine+"/maintenance",
		contract.HostOff{Machine: j.Machine, Off: true, Stop: true, Reason: "service"}, &state); err != nil {
		t.Fatal(err)
	}
	l.finishes(j.ID)
	got := l.job(j.ID)
	if got.State != contract.StateFailed || got.Starts != 1 || got.Attempt != 2 || got.DiagnosticCode != "checkpoint_floor_missing" || len(got.OutputRefs) != 0 {
		t.Fatalf("damaged save: %s attempt %d, %d starts, diagnostic %q, outputs %v", got.State, got.Attempt, got.Starts, got.DiagnosticCode, got.OutputRefs)
	}
}
