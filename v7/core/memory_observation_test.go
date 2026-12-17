package core

import (
	"math"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestReplayMemoryRecipeFromRetainedJob(t *testing.T) {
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

// Keep the prior one-shot JSON encoding as an independent identity oracle.
func legacyMemoryRecipe(s contract.Spec) contract.WorkKey {
	run, execution := s.Run, s.Execution
	if execution != nil {
		run = contract.RunSpec{}
		exec := *execution
		exec.Main.MemoryGB = 0
		exec.Sidecars = memorySidecars(exec.Sidecars)
		execution = &exec
	}
	run.MemoryGB = 0
	run.Sidecars = memorySidecars(run.Sidecars)
	environment := s.Environment
	environment.Platforms = nil // the target already scopes memory evidence
	return recipeKey(struct {
		Project      string
		Run          contract.RunSpec
		Execution    *contract.ExecutionSpec
		Environment  contract.Environment
		Extension    string
		Checking     bool
		Args         []string
		Files        contract.FileManifest
		SharedInputs map[string]contract.SharedInput
		Models       map[string]contract.ModelSnapshot
		MemoryLimit  *float64
		Isolation    string
	}{s.Project, run, execution, environment, s.ExtensionDigest, len(s.ExtensionCheck) > 0,
		s.Args, s.Files, s.SharedInputs, s.ModelSnapshots, s.MemoryLimitGB, s.Isolation})
}

func TestSharedManifestRecipeIdentity(t *testing.T) {
	odd := "<script>&\u2028\u2029/\\ \" \n \x00 \xff"
	s := spec("work")
	s.Project = odd
	s.Run.Env = map[string]string{odd: odd}
	s.Run.Sidecars = []contract.Sidecar{{Name: odd, MemoryGB: 12}}
	s.SharedInputs = map[string]contract.SharedInput{odd: {Manifest: contract.FileManifest{odd: ref(1)}}}
	s.ModelSnapshots = map[string]contract.ModelSnapshot{odd: {Repo: odd, Files: []string{odd}}}
	s.Isolation = odd

	for _, files := range []contract.FileManifest{nil, {}, {"z": ref(1), odd: ref(2)}} {
		var cached recipeManifest
		for _, args := range [][]string{nil, {}, {odd}, {"--shard", "7"}, nil} {
			job := s
			job.Args, job.Files = args, files
			legacy := legacyMemoryRecipe(job)
			if got := cached.key(job); got != legacy {
				t.Errorf("cached recipe %q, want %q for files=%#v args=%#v", got, legacy, files, args)
			}
			if got := memoryRecipe(job); got != legacy {
				t.Errorf("standalone recipe %q, want %q", got, legacy)
			}
		}
	}

	job := s
	job.Execution = &contract.ExecutionSpec{Main: contract.ExecutionMember{Command: []string{odd}, MemoryGB: 5}}
	job.Files = pieceFiles(contract.FileManifest{odd: ref(1), piecePrefix + "part/" + odd: ref(2)}, "part")
	if job.Files[odd] != ref(2) || memoryRecipe(job) != legacyMemoryRecipe(job) {
		t.Fatal("overlaid execution changed recipe identity")
	}
	invalid := math.NaN()
	job.MemoryLimitGB = &invalid
	if memoryRecipe(job) != legacyMemoryRecipe(job) {
		t.Fatal("invalid input changed the legacy hash of a marshal failure")
	}
}
