package core

import (
	"fmt"
	"strings"
	"testing"

	"mycelium/v7/contract"
	buildenv "mycelium/v7/env"
	"mycelium/v7/store"
)

func TestNodeSetupFailureBudgetSurvivesRestart(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{"pnpm", "yarn"} {
		for _, optional := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/optional=%v", backend, optional), func(t *testing.T) {
				e := newEnv(t)
				e.cfg.Variants = buildenv.Variants
				e.reopen()
				inv := inventory
				inv.NodePackageLocks = true
				_, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Sample: contract.Sample{At: e.clock.Now()}})
				must(t, err)
				s := spec("node", "x.js")
				lock, body := "pnpm-lock.yaml", "lockfileVersion: '9.0'\n"
				if backend == "yarn" {
					lock, body = "yarn.lock", "# yarn lockfile v1\n"
				}
				s.Environment = contract.Environment{Backend: backend, LockFile: lock, Files: map[string][]byte{
					"package.json": []byte(`{"private":true}`), lock: []byte(body),
				}}
				if optional {
					s.OptionalNode = &contract.NodeFallback{Tools: []string{"node"}}
				}
				j := e.submit(s)
				fail := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
					DetailCode: contract.BuildDiagnosticInstaller, Reason: "installer failed"}
				for i := 1; i <= maxNodeSetupTries; i++ {
					func() {
						e.q.mu.Lock()
						defer e.q.mu.Unlock()
						must(t, e.q.tx(func(w *txn) error {
							row := w.job(j.ID)
							if i == 2 {
								r := e.q.variants[j.ID][0].Environment
								plan := e.q.plan
								defer func() { e.q.plan = plan }()
								e.q.plan.Builds = map[string][]*contract.Build{"m1": {{Recipe: r, Jobs: []string{j.ID}}}}
								e.q.settleBuild(w, "m1", &store.Preparation{Key: r.Key,
									Fault: &store.BuildFault{Cause: fail, Log: "install stderr\n"}})
							} else if !e.q.retryNodeSetup(w, row, "m1", "", []string{"linux/amd64/cpu/0"}, fail) {
								t.Fatal("Node setup failure did not use its retry budget")
							}
							if row.NodeSetupFailures != i {
								t.Fatalf("setup failures = %d, want %d", row.NodeSetupFailures, i)
							}
							return nil
						}))
					}()
					e.reopen()
				}
				logs, err := e.q.Logs(e.ctx, j.ID, 0)
				must(t, err)
				var lines string
				for _, row := range logs {
					lines += row.Text
				}
				if !strings.Contains(lines, "install stderr") {
					t.Fatalf("installer output missing from logs: %q", lines)
				}
				if !optional {
					if got := e.job(j.ID); got.State != contract.StateFailed || !strings.Contains(got.Reason, "after 3 tries") {
						t.Fatalf("named lock did not stop: %+v", got)
					}
					return
				}
				e.q.mu.Lock()
				defer e.q.mu.Unlock()
				row := e.q.jobs[j.ID]
				base := s.WithoutOptionalNode()
				if row.Spec.OptionalNode != nil || row.Spec.Environment.LockFile != "" ||
					row.MemoryRecipe != base.MemoryRecipe() || row.WorkRecipe != base.SiblingRecipe() ||
					e.q.variants[j.ID][0].Environment != nil || !strings.Contains(lines, "packages were not installed after 3 tries") {
					t.Fatalf("job did not retain its original recipe after reopening: %+v", row)
				}
			})
		}
	}
}
