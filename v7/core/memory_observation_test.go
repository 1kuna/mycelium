package core

import (
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestReplayMemoryRecipeFromRetainedJob(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("work")
	s.Environment = contract.Environment{LockFile: "env.lock", Files: map[string][]byte{"env.lock": []byte("v1")}}
	j := &store.Job{ID: "finished", Spec: s, State: contract.StateSucceeded, Dependency: &contract.DependencyState{
		State: "ready", Files: contract.FileManifest{"input": ref(1)},
	}}
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(j); err != nil {
			return err
		}
		return tx.Observe(contract.Observation{
			Job: j.ID, Work: e.q.work(j), At: e.clock.Now(), Outcome: contract.OutcomeAccepted,
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 42, Clean: true}},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	e.reopen()
	key := e.lastObs().MemoryWork
	if key == "" || key != memoryWork(j) {
		t.Fatalf("replayed memory key %q, want %q", key, memoryWork(j))
	}
	j.Dependency.Files["input"] = ref(2)
	if memoryWork(j) == key {
		t.Fatal("changed dependency bytes reused the retained memory key")
	}
	j.Dependency.Files["input"] = ref(1)
	j.Spec.Environment.Files["env.lock"] = []byte("v2")
	if memoryWork(j) == key {
		t.Fatal("changed lock bytes reused the retained memory key")
	}
}
