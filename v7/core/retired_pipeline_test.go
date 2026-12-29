package core

import (
	"encoding/json"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestRetiredPipelineDoesNotLaunchAfterReopen(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ordinary := e.submit(spec("ordinary"))

	// An old resident has an otherwise valid command. Its legacy metadata
	// must prevent that command from running as an ordinary job.
	const raw = `{
		"id": "resident", "state": "queued",
		"spec": {"project": "p", "run": {"command": ["resident"]}},
		"pipeline": {"pipeline": "batch", "stage": "infer", "launch": {"protocol": 1}}
	}`
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		return tx.Put(store.Jobs, "resident", json.RawMessage(raw), "p", 1, 0)
	})
	must(t, err)

	e.reopen()
	j := e.job("resident")
	if j.State != contract.StateFailed || j.DiagnosticCode != "pipeline_removed" || j.Reason != contract.PipelineRemoved {
		t.Fatalf("old resident was not retired: %s %s %q", j.State, j.DiagnosticCode, j.Reason)
	}
	if ref := e.start("m1", "s1"); ref.Job != ordinary.ID {
		t.Fatalf("started %s, expected ordinary job %s", ref.Job, ordinary.ID)
	}
}
