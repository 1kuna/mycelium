package dev

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/standby"
)

// A queue keeps its jobs when its owner turns its log on, and off again.
func TestStandbyOnAndOff(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}}
	var ids []string
	for _, on := range []bool{false, true, true, false} {
		if cfg.Standby = nil; on {
			cfg.Standby = &standby.Config{}
		}
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			if _, err := n.Queue.Job(t.Context(), id); err != nil {
				t.Errorf("job %s with the log %v: %v", id, on, err)
			}
		}
		job, err := n.Queue.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{Name: "standby", Project: "test", SubmissionKey: fmt.Sprint(len(ids)), Run: contract.RunSpec{Command: []string{"true"}}}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, job.ID)
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(standby.Dir(cfg.DB)); (err == nil) != on {
			t.Errorf("log folder with the log %v: %v", on, err)
		}
	}
}
