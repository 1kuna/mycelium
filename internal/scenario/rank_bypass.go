package scenario

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// rankBypass holds the start-order cases from #2677 and the planner review
// that followed it (MY-70): paths outside the planner's offer order that let
// lower-ranked work take capacity a ready higher-ranked job needs. Each case
// also keeps the concurrency MY-70 promises: work that fits elsewhere, or
// ends before the higher-ranked job's turn, still starts.
func (suite suite) rankBypass(t *testing.T) {
	t.Run("a lower-ranked extension setup does not take a higher-ranked build turn", func(t *testing.T) {
		// The higher-ranked project already runs its limit elsewhere. Its
		// next job's environment still builds ahead on the card, and that
		// build takes the worker's one build turn before a lower-ranked
		// extension's card setup.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		const peer fleetRole = "rank-peer"
		peerMachine := rankBase(peer, "cpu", 64, CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 8})
		peerMachine.FreeMemoryGB, peerMachine.TotalMemoryGB = 64, 64
		f.workers[peer] = peerMachine
		f.check(peer)
		f.setProjects(map[string]map[string]float64{rankHigh: {"weight": 4, "max_concurrent": 1}, rankLow: {"weight": 1}})
		f.call("/api/extensions", map[string]any{"files": rankExtensionFiles("cuda")}, nil)
		first := f.rankJob(rankCPU(4)(rankHigh), "high-running")
		running := f.fill(peer)
		f.expectRunning(peer, running, first)

		builder := h.machine()
		builder.EnvironmentBuilder = true
		f.workers[h.role] = builder
		f.check(h.role)
		spec := h.unit(rankHigh)
		spec.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture-high==1.0.0\n")}}
		high := f.rankJob(spec, "high-ahead")
		f.advance(time.Second)
		low := f.rankJob(Spec{Name: "cold extension", Project: rankLow, Kind: "sample"}, "low-extension")
		reply := f.check(h.role)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != high.ID {
			t.Fatalf("expected the weight-4 build ahead, got %+v (high %s, low extension %s)", reply.EnvironmentPlan, high.ID, low.ID)
		}
	})
	t.Run("an extension setup still takes the build turn no higher-ranked demand wants", func(t *testing.T) {
		// Control for the case above: with no higher-ranked build waiting,
		// the setup keeps the turn.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		builder := h.machine()
		builder.EnvironmentBuilder = true
		f.workers[h.role] = builder
		f.check(h.role)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		f.call("/api/extensions", map[string]any{"files": rankExtensionFiles("cuda")}, nil)
		low := f.rankJob(Spec{Name: "cold extension", Project: rankLow, Kind: "sample"}, "low-extension")
		reply := f.check(h.role)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != low.ID {
			t.Fatalf("expected the extension setup, got %+v (low extension %s)", reply.EnvironmentPlan, low.ID)
		}
	})
	t.Run("a released multi-card reclaim does not outrank a higher-ranked single-card job", func(t *testing.T) {
		// A weight-2 job that needs both cards reclaims them from weight-1
		// work. A weight-4 single-card job arrives before the cards release;
		// once both have, the weight-4 job starts first.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		f.workers[h.role] = h.machine()
		f.check(h.role)
		f.setWeights(map[string]float64{"rank-holder": 1, "rank-group": 2, rankHigh: 4})
		resumable := func(project string) Spec {
			s := h.unit(project)
			s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			return s
		}
		holders := f.rankJobs(resumable, "rank-holder", "holder", 2)
		running := f.fill(h.role)
		f.expectRunning(h.role, running, holders...)
		group := f.rankJob(h.wide("rank-group"), "group")
		f.advance(150*time.Second + time.Second)
		reply := f.check(h.role, running...)
		for _, j := range running {
			if d := f.directive(reply, j); d == nil || !d.Stop {
				t.Fatalf("want a rank-reclaim stop on every card for the group, got %+v", reply.Attempts)
			}
		}
		high := f.rankJob(h.unit(rankHigh), "high")
		for _, j := range running {
			// Each holder saves and leaves; it is queued again.
			stopped := scenarioResult(j)
			stopped.Interrupted = true
			f.call("/api/workers/complete", stopped, nil)
			f.expect(j.ID, "queued", "")
		}
		running = f.fill(h.role)
		f.expectRunning(h.role, running, high)
		f.expect(group.ID, "queued", "")
		// The group's other card stays withheld from the weight-1 holders
		// it reclaimed; it starts once the weight-4 job finishes.
		f.finishAll(h.role, running)
		f.expectRunning(h.role, f.fill(h.role), group)
	})
}

// rankExtensionFiles is a minimal extension bundle for one platform whose
// card setup is still pending on every worker.
func rankExtensionFiles(platform string) map[string][]byte {
	return map[string][]byte{
		"extension.yaml": []byte(`name: sample
version: '1'
purpose: Test real commands with fake resources.
platforms: [` + platform + `]
kinds: [sample]
memory_gb: 1
host_memory_gb: 0.1
run: [sh, '{extension}/run.sh']
check: [sh, check.sh]
baselines:
  kind:sample:
    input: baseline/input
    output: baseline/output
    measure: exact
    native: fixture output, not hardware qualification
    variation: fixture output is exact
`),
		"check.sh":        []byte("cat \"$MYCE_CHECK_INPUT\" > \"$MYCE_CHECK_OUTPUT\"\n"),
		"run.sh":          []byte("cat input > output\n"),
		"baseline/input":  []byte("[1,2]\n"),
		"baseline/output": []byte("[1,2]\n"),
	}
}

// setProjects replaces the policy's project settings, keeping its tiers.
func (f *scenarioFleet) setProjects(projects map[string]map[string]float64) {
	f.t.Helper()
	var current struct {
		Revision uint64 `json:"revision"`
		Policy   struct {
			Version int             `json:"version"`
			Tiers   json.RawMessage `json:"tiers"`
		} `json:"policy"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		f.t.Fatal(err)
	}
	body := map[string]any{"expected_revision": current.Revision, "policy": map[string]any{
		"version": current.Policy.Version, "tiers": current.Policy.Tiers, "projects": projects,
	}}
	if err := f.client.Call(f.ctx, http.MethodPut, "/api/policy", body, nil); err != nil {
		f.t.Fatal(err)
	}
}
