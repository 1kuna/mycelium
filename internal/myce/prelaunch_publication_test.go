package myce

import (
	"path/filepath"
	"testing"
)

// #2685. Property: an attempt refused before launch has no checkpoint folder,
// and its result still publishes, whatever checkpoint layout the job has.
func TestPrelaunchRefusalPublishesWithoutCheckpointFolder(t *testing.T) {
	for _, layout := range []string{"", "implicit", "local_first"} {
		t.Run("layout "+layout, func(t *testing.T) {
			parent := t.TempDir()
			j := Job{ID: "refused", Attempt: 15, Machine: "worker", Session: "session", FileTransport: true,
				Checkpoint: filepath.Join(parent, "local-checkpoints", "refused"), LegacyCheckpointLayout: layout}
			j.Spec.Resumable, j.Spec.CheckpointPolicy = true, "local_files"
			j.Spec.Outputs = map[string]string{"result.txt": "results"}
			refusal := Result{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session, Interrupted: true,
				ExecutionCause: &RuntimeCause{Operation: "launch", Class: "resource_limit", Predicate: "memory_capacity", PrelaunchRefused: true}}
			w := Worker{Machine: Machine{ID: j.Machine}}
			finished, err := w.finishFileResultContext(t.Context(), j, refusal, parent)
			if err != nil {
				t.Fatalf("a prelaunch refusal could not publish: %v", err)
			}
			if finished.Success || !finished.Interrupted || finished.ExecutionCause == nil || !finished.ExecutionCause.PrelaunchRefused {
				t.Fatalf("publication changed the refusal: %+v", finished)
			}
		})
	}
}
