package myce

import (
	"os"
	"path/filepath"
	"testing"
)

func binaryRecipe(t *testing.T, platform string) EnvironmentRecipe {
	t.Helper()
	p := filepath.Join(t.TempDir(), "gpu-task")
	if e := os.WriteFile(p, []byte("#!/bin/sh\necho environment-command\n"), 0700); e != nil {
		t.Fatal(e)
	}
	r, e := snapshotEnvironment(EnvironmentRecipe{Binary: p}, platform)
	if e != nil {
		t.Fatal(e)
	}
	return r
}

// The plan's verdict decides a dead end: a deterministic preparation failure
// on the only builder fails the job, while a host that can't prepare it at
// all leaves it waiting as can't run anywhere.
func TestEnvironmentDeadEndReadsThePlan(t *testing.T) {
	for _, builder := range []bool{true, false} {
		q, _ := fixture(t)
		j := submit(t, q, spec("experiment"))
		const recipe = "/fixture/recipe.lock"
		if err := q.update(func() error {
			stored := q.touchJob(j.ID)
			stored.Spec.Environment = Environment{LockFile: recipe}
			stored.EnvironmentRecipes = map[string]EnvironmentRecipe{"fake": {Key: recipe, LockFile: recipe}}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		m := machine("worker", "fake")
		m.EnvironmentBuilder = builder
		if builder {
			m.EnvironmentReports = []EnvironmentReport{{Key: recipe, State: "failed", FailureKind: "deterministic", Error: "lock stale"}}
		}
		check(t, q, m, nil)
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
		if got := job(t, q, j.ID); (got.State == "failed" && got.DiagnosticCode == deadEndWait) != builder {
			t.Errorf("builder=%t: state=%s code=%s reason=%q", builder, got.State, got.DiagnosticCode, got.Reason)
		}
	}
}
